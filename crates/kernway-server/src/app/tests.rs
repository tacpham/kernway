use super::*;

fn get(path: &str) -> Request {
    Request::new("GET", path)
}

#[test]
fn config_drives_the_address_and_registers_beans() {
    // A typed config bean (what #[configuration] generates by hand here).
    struct DbConfig {
        url: String,
    }
    impl FromConfig for DbConfig {
        fn from_config(config: &Config) -> Self {
            DbConfig {
                url: config.get_str("db.url").unwrap_or_default().to_string(),
            }
        }
    }

    let config = Config::builder()
        .parse("server.port = 7654\ndb.url = postgres://localhost/app")
        .build();
    let app = KernwayApp::builder()
        .config(config)
        .configure::<DbConfig>()
        .build();

    // No .bind() → the address came from server.port.
    assert_eq!(app.addr, "0.0.0.0:7654");
    // The Config itself is an injectable bean.
    assert_eq!(
        app.context.get::<Config>().unwrap().get_str("db.url"),
        Some("postgres://localhost/app")
    );
    // The typed config bean was built from the config and registered.
    assert_eq!(
        app.context.get::<DbConfig>().unwrap().url,
        "postgres://localhost/app"
    );
}

#[test]
fn an_explicit_bind_wins_over_config() {
    let config = Config::builder().parse("server.port = 1111").build();
    let app = KernwayApp::builder()
        .bind("127.0.0.1:2222")
        .config(config)
        .build();
    assert_eq!(
        app.addr, "127.0.0.1:2222",
        "explicit bind is not overridden by config"
    );
}

#[test]
fn unmatched_route_is_a_404_with_a_json_body() {
    let router = Router::new();
    let ctx = AppContext::new();
    let response = block_on(handle(get("/nope"), &router, &ctx, &[]));
    assert_eq!(response.status, StatusCode::NOT_FOUND);
    assert!(String::from_utf8_lossy(response.body_bytes()).contains("no route for GET /nope"));
}

#[test]
fn a_matched_route_runs_its_handler() {
    let mut router = Router::new();
    router.add(
        "GET",
        "/ping",
        sync_handler(|_req, _ctx| Response::new(StatusCode::OK).body(b"pong".to_vec())),
    );
    let response = block_on(handle(get("/ping"), &router, &AppContext::new(), &[]));
    assert_eq!(response.body_bytes(), b"pong");
}

#[test]
fn path_params_reach_the_handler() {
    let mut router = Router::new();
    router.add(
        "GET",
        "/users/{id}",
        sync_handler(|req: Request, _ctx: &RequestScope| {
            Response::new(StatusCode::OK).body(req.path_params["id"].clone().into_bytes())
        }),
    );
    let response = block_on(handle(get("/users/42"), &router, &AppContext::new(), &[]));
    assert_eq!(response.body_bytes(), b"42");
}

#[test]
fn a_panicking_handler_becomes_a_500() {
    let mut router = Router::new();
    router.add(
        "GET",
        "/boom",
        sync_handler(|_req, _ctx| -> Response { panic!("handler exploded") }),
    );
    let response = block_on(handle(get("/boom"), &router, &AppContext::new(), &[]));
    assert_eq!(response.status, StatusCode::INTERNAL_SERVER_ERROR);
}

#[test]
fn role_allowed_reads_the_role_from_the_scope() {
    // What #[require_role] compiles to. No context (no auth) → not allowed.
    let app = AppContext::new();
    let scope = RequestScope::new(&app);
    assert!(
        !role_allowed(&scope, "ADMIN"),
        "no SecurityContext → denied"
    );

    // An authenticated context with the role → allowed; another role → denied.
    scope.set(kernway_security::SecurityContext::authenticated(
        "u",
        ["ADMIN"],
    ));
    assert!(role_allowed(&scope, "ADMIN"));
    assert!(!role_allowed(&scope, "USER"));
}

#[test]
fn on_panic_customises_the_panic_response() {
    let mut router = Router::new();
    router.add(
        "GET",
        "/boom",
        sync_handler(|_req, _ctx| -> Response { panic!("kaboom") }),
    );
    // Register a custom panic handler the way `build()` does from `on_panic`.
    let mut context = AppContext::new();
    context
        .register_instance::<PanicHandler>(Arc::new(PanicHandler(Box::new(|message: &str| {
            Response::new(StatusCode::SERVICE_UNAVAILABLE)
                .body(format!("caught: {message}").into_bytes())
        }))))
        .unwrap();

    let response = block_on(handle(get("/boom"), &router, &context, &[]));
    assert_eq!(
        response.status,
        StatusCode::SERVICE_UNAVAILABLE,
        "custom status used"
    );
    assert!(
        String::from_utf8_lossy(response.body_bytes()).contains("caught: kaboom"),
        "custom body carries the panic message"
    );
}

#[test]
fn middleware_wraps_the_handler() {
    struct Tag;
    impl Middleware for Tag {
        fn name(&self) -> &'static str {
            "Tag"
        }
        fn handle<'a>(
            &'a self,
            req: Request,
            scope: &'a RequestScope,
            next: Next<'a>,
        ) -> BoxFuture<'a, Response> {
            Box::pin(async move {
                let mut resp = next.run(req, scope).await;
                resp.headers.insert("x-tag", "seen");
                resp
            })
        }
    }

    let mut router = Router::new();
    router.add(
        "GET",
        "/x",
        sync_handler(|_req, _ctx| Response::new(StatusCode::OK)),
    );
    let layers: Vec<Arc<dyn Middleware>> = vec![Arc::new(Tag)];
    let response = block_on(handle(get("/x"), &router, &AppContext::new(), &layers));
    assert_eq!(response.headers.get("x-tag").unwrap(), "seen");
}

/// Serve exactly one connection on an ephemeral port and return what the
/// client received — the real socket → parse → handle → encode path.
///
/// Keep-alive off: the client reads to EOF, so a persistent connection
/// would make every caller wait out the idle timeout.
fn round_trip(router: Router, raw_request: &'static str) -> String {
    round_trip_with(
        router,
        raw_request,
        KeepAliveConfig {
            enabled: false,
            ..Default::default()
        },
    )
}

fn round_trip_with(
    router: Router,
    raw_request: &'static str,
    keep_alive: KeepAliveConfig,
) -> String {
    use std::io::{Read, Write};

    let ex = rt_core::Executor::new().unwrap();
    let (mut listener, addr) = ex
        .block_on(async {
            let l = rt_net::AsyncTcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
            let a = l.local_addr().unwrap();
            (l, a)
        })
        .unwrap();

    let client = std::thread::spawn(move || {
        let mut sock = std::net::TcpStream::connect(addr).unwrap();
        sock.write_all(raw_request.as_bytes()).unwrap();
        let mut got = String::new();
        sock.read_to_string(&mut got).unwrap();
        got
    });

    let router = Arc::new(router);
    let context = Arc::new(AppContext::new());
    let middlewares: Arc<Vec<Arc<dyn Middleware>>> = Arc::new(Vec::new());
    ex.block_on(async move {
        let (stream, _) = listener.accept().await.unwrap();
        serve_connection(
            stream,
            router,
            context,
            middlewares,
            None,
            keep_alive,
            FILE_CHUNK,
            Arc::new(UploadConfig::default()),
            Shutdown::new(),
        )
        .await;
    })
    .unwrap();

    client.join().unwrap()
}

#[test]
fn serves_a_real_http_request_over_the_async_transport() {
    let mut router = Router::new();
    router.add(
        "GET",
        "/hello",
        sync_handler(|_req, _ctx| {
            Response::new(StatusCode::OK)
                .content_type("text/plain")
                .body(b"hi".to_vec())
        }),
    );

    let got = round_trip(router, "GET /hello HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(got.starts_with("HTTP/1.1 200 OK\r\n"), "got {got:?}");
    assert!(got.contains("content-length: 2\r\n"));
    assert!(got.ends_with("hi"));
}

/// A router with `GET`+`POST /items` and `DELETE /items/{id}`.
fn items_router() -> Router {
    let mut router = Router::new();
    for (method, pattern) in [
        ("GET", "/items"),
        ("POST", "/items"),
        ("DELETE", "/items/{id}"),
    ] {
        router.add(
            method,
            pattern,
            sync_handler(|_req, _ctx| Response::new(StatusCode::OK)),
        );
    }
    router
}

fn options(path: &str) -> Request {
    Request::new("OPTIONS", path)
}

#[test]
fn options_without_a_route_answers_204_with_allow() {
    let router = items_router();
    let response = block_on(handle(options("/items"), &router, &AppContext::new(), &[]));
    assert_eq!(response.status, StatusCode::NO_CONTENT);
    assert_eq!(response.headers.get("allow").unwrap(), "GET, POST, OPTIONS");
    assert!(response.body_bytes().is_empty());

    let response = block_on(handle(
        options("/items/7"),
        &router,
        &AppContext::new(),
        &[],
    ));
    assert_eq!(response.headers.get("allow").unwrap(), "DELETE, OPTIONS");
}

#[test]
fn options_on_an_unknown_path_is_still_404() {
    let response = block_on(handle(
        options("/nope"),
        &items_router(),
        &AppContext::new(),
        &[],
    ));
    assert_eq!(response.status, StatusCode::NOT_FOUND);
}

#[test]
fn options_star_lists_every_method_the_app_serves() {
    let response = block_on(handle(
        options("*"),
        &items_router(),
        &AppContext::new(),
        &[],
    ));
    assert_eq!(response.status, StatusCode::NO_CONTENT);
    let allow = response.headers.get("allow").unwrap();
    for m in ["GET", "POST", "DELETE", "OPTIONS"] {
        assert!(allow.contains(m), "{m} missing from {allow:?}");
    }

    // Even an app with no routes answers `OPTIONS *`.
    let response = block_on(handle(
        options("*"),
        &Router::new(),
        &AppContext::new(),
        &[],
    ));
    assert_eq!(response.status, StatusCode::NO_CONTENT);
    assert_eq!(response.headers.get("allow").unwrap(), "OPTIONS");
}

#[test]
fn an_explicit_options_route_wins_over_the_automatic_answer() {
    let mut router = items_router();
    router.add(
        "OPTIONS",
        "/items",
        sync_handler(|_req, _ctx| Response::new(StatusCode::OK).body(b"custom".to_vec())),
    );
    let response = block_on(handle(options("/items"), &router, &AppContext::new(), &[]));
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(response.body_bytes(), b"custom");
    assert!(response.headers.get("allow").is_none());

    // …and the automatic answer now lists OPTIONS once, in place.
    assert_eq!(router.allowed_methods("/items"), ["GET", "POST", "OPTIONS"]);
}

#[test]
fn options_round_trips_over_http() {
    let got = round_trip(items_router(), "OPTIONS /items HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(
        got.starts_with("HTTP/1.1 204 No Content\r\n"),
        "got {got:?}"
    );
    assert!(got.contains("allow: GET, POST, OPTIONS\r\n"), "got {got:?}");
    assert!(got.ends_with("\r\n\r\n"), "204 carries no body: {got:?}");
}

/// Status line of a raw response, e.g. `HTTP/1.1 204 No Content`.
fn status_line(raw: &str) -> &str {
    raw.lines().next().unwrap_or("")
}

#[test]
fn options_odd_paths_match_exactly_what_get_would() {
    // OPTIONS must agree with routing: wherever GET/POST would match, OPTIONS
    // answers 204; wherever they would 404, so does OPTIONS.
    let cases: [(&'static str, &str); 9] = [
        ("OPTIONS /items?x=1&y=2 HTTP/1.1\r\nHost: x\r\n\r\n", "204"), // query ignored
        ("OPTIONS /items/ HTTP/1.1\r\nHost: x\r\n\r\n", "204"),        // trailing slash
        ("OPTIONS //items HTTP/1.1\r\nHost: x\r\n\r\n", "204"),        // doubled slash
        ("OPTIONS /items/7 HTTP/1.1\r\nHost: x\r\n\r\n", "204"),       // param route
        ("OPTIONS /items/7/extra HTTP/1.1\r\nHost: x\r\n\r\n", "404"), // deeper than any route
        ("OPTIONS /ITEMS HTTP/1.1\r\nHost: x\r\n\r\n", "404"),         // paths are case-sensitive
        ("OPTIONS / HTTP/1.1\r\nHost: x\r\n\r\n", "404"),              // no root route
        ("OPTIONS /nope HTTP/1.1\r\nHost: x\r\n\r\n", "404"),          // unknown
        ("GET * HTTP/1.1\r\nHost: x\r\n\r\n", "404"),                  // `*` is OPTIONS-only
    ];
    for (raw, want) in cases {
        let got = round_trip(items_router(), raw);
        assert!(
            status_line(&got).contains(want),
            "{:?} → {:?}, want {want}",
            raw.lines().next().unwrap(),
            status_line(&got)
        );
    }
    // And the GET side of the same odd paths, for the comparison above.
    for (raw, want) in [
        ("GET /items/ HTTP/1.1\r\nHost: x\r\n\r\n", "200"),
        ("GET //items HTTP/1.1\r\nHost: x\r\n\r\n", "200"),
        ("GET /ITEMS HTTP/1.1\r\nHost: x\r\n\r\n", "404"),
    ] {
        let got = round_trip(items_router(), raw);
        assert!(status_line(&got).contains(want), "{raw:?} → {got:?}");
    }
}

fn cors_layers() -> Vec<Arc<dyn Middleware>> {
    vec![Arc::new(crate::Cors::new().allow_origin("https://app.example"))]
}

fn with_headers(mut req: Request, headers: &[(&str, &str)]) -> Request {
    for (k, v) in headers {
        req.headers.insert(k, v);
    }
    req
}

#[test]
fn a_cors_preflight_is_answered_by_cors_never_by_the_router() {
    let mut router = items_router();
    // An explicit OPTIONS route that would be obvious if it ever ran.
    router.add(
        "OPTIONS",
        "/items",
        sync_handler(|_req, _ctx| Response::new(StatusCode::OK).body(b"route".to_vec())),
    );
    let preflight = |path: &str| {
        with_headers(
            options(path),
            &[
                ("origin", "https://app.example"),
                ("access-control-request-method", "POST"),
            ],
        )
    };
    let layers = cors_layers();

    // Known path, even one with an explicit OPTIONS route: Cors answers.
    let r = block_on(handle(preflight("/items"), &router, &AppContext::new(), &layers));
    assert_eq!(r.status, StatusCode::NO_CONTENT);
    assert_eq!(
        r.headers.get("access-control-allow-origin").unwrap(),
        "https://app.example"
    );
    assert!(r.headers.get("access-control-allow-methods").is_some());
    assert!(r.body_bytes().is_empty(), "the OPTIONS route must not run");
    assert!(r.headers.get("allow").is_none(), "the router must not answer");

    // Path no route serves: still Cors' 204, not our 404 — a preflight
    // never reaches routing (the real request that follows will 404).
    let r = block_on(handle(preflight("/nope"), &router, &AppContext::new(), &layers));
    assert_eq!(r.status, StatusCode::NO_CONTENT);
    assert!(r.headers.get("allow").is_none());

    // Disallowed origin: Cors' bare 204 (no allow-origin) → the browser blocks.
    let r = block_on(handle(
        with_headers(
            options("/items"),
            &[
                ("origin", "https://evil.example"),
                ("access-control-request-method", "POST"),
            ],
        ),
        &router,
        &AppContext::new(),
        &layers,
    ));
    assert_eq!(r.status, StatusCode::NO_CONTENT);
    assert!(r.headers.get("access-control-allow-origin").is_none());
    assert!(r.headers.get("allow").is_none());
}

#[test]
fn a_plain_options_behind_cors_gets_the_router_answer_plus_cors_headers() {
    let layers = cors_layers();
    // No Access-Control-Request-Method → not a preflight → routed.
    let req = with_headers(options("/items"), &[("origin", "https://app.example")]);
    let r = block_on(handle(req, &items_router(), &AppContext::new(), &layers));
    assert_eq!(r.status, StatusCode::NO_CONTENT);
    assert_eq!(r.headers.get("allow").unwrap(), "GET, POST, OPTIONS");
    assert_eq!(
        r.headers.get("access-control-allow-origin").unwrap(),
        "https://app.example"
    );

    // …and an unknown path is still 404 through Cors.
    let req = with_headers(options("/nope"), &[("origin", "https://app.example")]);
    let r = block_on(handle(req, &items_router(), &AppContext::new(), &layers));
    assert_eq!(r.status, StatusCode::NOT_FOUND);
}

#[test]
fn serves_a_post_body_to_the_handler() {
    let mut router = Router::new();
    router.add(
        "POST",
        "/echo",
        sync_handler(|req: Request, _ctx: &RequestScope| {
            Response::new(StatusCode::OK).body(req.body.clone())
        }),
    );

    let got = round_trip(
        router,
        "POST /echo HTTP/1.1\r\ncontent-length: 5\r\n\r\nhello",
    );
    assert!(got.ends_with("hello"), "got {got:?}");
}

#[test]
fn a_malformed_request_gets_a_400_rather_than_a_dropped_connection() {
    let got = round_trip(Router::new(), "GARBAGE\r\n\r\n");
    assert!(
        got.starts_with("HTTP/1.1 400 Bad Request\r\n"),
        "got {got:?}"
    );
}

/// Serve one connection with owned request bytes and a custom upload config.
fn serve_upload(router: Router, request: Vec<u8>, upload: UploadConfig) -> String {
    use std::io::{Read, Write};
    let ex = rt_core::Executor::new().unwrap();
    let (mut listener, addr) = ex
        .block_on(async {
            let l = rt_net::AsyncTcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
            let a = l.local_addr().unwrap();
            (l, a)
        })
        .unwrap();
    let client = std::thread::spawn(move || {
        let mut sock = std::net::TcpStream::connect(addr).unwrap();
        sock.write_all(&request).unwrap();
        let mut got = Vec::new();
        sock.read_to_end(&mut got).unwrap();
        String::from_utf8_lossy(&got).into_owned()
    });
    let router = Arc::new(router);
    let context = Arc::new(AppContext::new());
    let middlewares: Arc<Vec<Arc<dyn Middleware>>> = Arc::new(Vec::new());
    ex.block_on(async move {
        let (stream, _) = listener.accept().await.unwrap();
        serve_connection(
            stream,
            router,
            context,
            middlewares,
            None,
            KeepAliveConfig::default(),
            FILE_CHUNK,
            Arc::new(upload),
            Shutdown::new(),
        )
        .await;
    })
    .unwrap();
    client.join().unwrap()
}

#[test]
fn a_large_body_spools_to_disk_not_memory() {
    // Threshold 1 KiB → a 100 KiB body streams to a temp file. The handler reports
    // what it saw: an empty in-memory body, and a spool file holding every byte.
    let mut router = Router::new();
    router.add(
        "POST",
        "/up",
        sync_handler(|req: Request, _ctx: &RequestScope| {
            let on_disk = req
                .body_spool
                .as_ref()
                .map(|s| (s.len, std::fs::read(&s.path).map(|v| v.len()).unwrap_or(0)));
            Response::new(StatusCode::OK)
                .body(format!("body={} spool={on_disk:?}", req.body.len()).into_bytes())
        }),
    );

    let payload = vec![b'm'; 100 * 1024];
    let mut request = format!(
        "POST /up HTTP/1.1\r\nHost: x\r\ncontent-length: {}\r\n\r\n",
        payload.len()
    )
    .into_bytes();
    request.extend_from_slice(&payload);

    let upload = UploadConfig {
        max_inmemory_body: 1024,
        ..UploadConfig::default()
    };
    let got = serve_upload(router, request, upload);
    assert!(
        got.ends_with(&format!(
            "body=0 spool=Some(({}, {}))",
            payload.len(),
            payload.len()
        )),
        "large body must be spooled whole to disk with an empty in-memory body: {got:?}"
    );
}

#[test]
fn a_small_body_stays_in_memory() {
    // Under the threshold → the existing fast path: in `req.body`, no spool.
    let mut router = Router::new();
    router.add(
        "POST",
        "/up",
        sync_handler(|req: Request, _ctx: &RequestScope| {
            Response::new(StatusCode::OK).body(
                format!("body={} spool={}", req.body.len(), req.body_spool.is_some())
                    .into_bytes(),
            )
        }),
    );
    let request = b"POST /up HTTP/1.1\r\nHost: x\r\ncontent-length: 5\r\n\r\nhello".to_vec();
    let upload = UploadConfig {
        max_inmemory_body: 1024,
        ..UploadConfig::default()
    };
    let got = serve_upload(router, request, upload);
    assert!(
        got.ends_with("body=5 spool=false"),
        "small body stays in memory: {got:?}"
    );
}

#[test]
fn an_upload_over_the_ceiling_is_refused_with_413() {
    let payload = vec![b'x'; 5000];
    let mut request = format!(
        "POST /up HTTP/1.1\r\nHost: x\r\ncontent-length: {}\r\n\r\n",
        payload.len()
    )
    .into_bytes();
    request.extend_from_slice(&payload);
    // Ceiling 1000 < 5000 → 413 before any body is spooled.
    let upload = UploadConfig {
        max_inmemory_body: 100,
        max_upload_size: 1000,
        ..UploadConfig::default()
    };
    let got = serve_upload(Router::new(), request, upload);
    assert!(
        got.starts_with("HTTP/1.1 413"),
        "over-limit upload must be refused: {got:?}"
    );
}

#[test]
fn upload_file_persist_moves_the_spooled_file() {
    let dir = std::env::temp_dir();
    let src = dir.join(format!("kernway-test-src-{}.tmp", std::process::id()));
    let dst = dir.join(format!("kernway-test-dst-{}.tmp", std::process::id()));
    std::fs::write(&src, b"song bytes").unwrap();

    let mut req = Request::new("POST", "/up");
    req.body_spool = Some(kernway_core::request::SpooledBody {
        path: src.clone(),
        len: 10,
    });
    let upload = crate::upload::UploadFile::from_request(&req).unwrap();
    assert_eq!(upload.len(), 10);

    let dst_move = dst.clone();
    rt_core::Executor::new()
        .unwrap()
        .block_on(async move { upload.persist(dst_move).await.unwrap() })
        .unwrap();

    assert_eq!(
        std::fs::read(&dst).unwrap(),
        b"song bytes",
        "content moved intact"
    );
    assert!(!src.exists(), "source temp file was moved away");
    std::fs::remove_file(&dst).ok();
}

#[test]
fn a_bad_address_is_reported_instead_of_panicking() {
    let err = KernwayApp::builder()
        .bind("not-an-address")
        .build()
        .run()
        .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
}

/// `.metrics(path)`: requests are counted by status class and timed, and the
/// path serves them (with the process metrics) in the Prometheus text format.
#[cfg(feature = "metrics")]
#[test]
fn metrics_counts_requests_and_serves_them() {
    let app = KernwayApp::builder()
        .metrics("/metrics")
        .get("/ok", |_req: Request, _s: &RequestScope| async { Response::new(StatusCode::OK) })
        .build();
    let run = |path: &str| block_on(handle(get(path), &app.router, &app.context, &app.middlewares));
    let count = |text: &str, class: &str| -> u64 {
        let key = format!("http_requests_total{{class=\"{class}\"}} ");
        text.lines().find_map(|l| l.strip_prefix(key.as_str())).map_or(0, |v| v.trim().parse().unwrap())
    };
    let before = String::from_utf8(run("/metrics").body_bytes().to_vec()).unwrap();
    assert_eq!(run("/ok").status, StatusCode::OK);
    assert_eq!(run("/ok").status, StatusCode::OK);
    assert_eq!(run("/missing").status.0, 404);
    let resp = run("/metrics");
    assert!(resp.headers.get("content-type").unwrap().starts_with("text/plain"));
    let text = String::from_utf8(resp.body_bytes().to_vec()).unwrap();
    // The global registry is process-wide: compare against the scrape before.
    assert!(count(&text, "2xx") >= count(&before, "2xx") + 2, "{text}");
    assert!(count(&text, "4xx") > count(&before, "4xx"), "{text}");
    assert!(text.contains("# TYPE http_request_duration_seconds histogram"), "{text}");
}
