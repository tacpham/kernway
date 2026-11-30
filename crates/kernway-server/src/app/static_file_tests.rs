use super::*;
use std::fs;

/// A fresh, empty temp directory unique to this test and process.
fn tmpdir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "kw-static-{}-{}-{}",
        tag,
        std::process::id(),
        line!()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn serves_a_file_with_an_etag_and_mime() {
    let root = tmpdir("serve");
    fs::write(root.join("a.txt"), b"hello").unwrap();

    match load_static(&root, root.join("a.txt"), None, None).expect("should serve") {
        StaticOutcome::File {
            path,
            len,
            etag,
            mime,
            encoding,
            ..
        } => {
            // The file is named, not read — verify by size and by reading it here.
            assert_eq!(len, 5);
            assert_eq!(std::fs::read(&path).unwrap(), b"hello");
            assert!(
                etag.starts_with('"') && etag.ends_with('"'),
                "etag quoted: {etag}"
            );
            assert_eq!(mime, "text/plain; charset=utf-8");
            assert_eq!(encoding, None, "identity file carries no Content-Encoding");
        }
        StaticOutcome::NotModified { .. } => panic!("expected a file, got 304"),
    }
    fs::remove_dir_all(&root).ok();
}

#[test]
fn a_matching_etag_yields_304_without_rereading() {
    let root = tmpdir("cond");
    fs::write(root.join("a.txt"), b"hello").unwrap();

    let etag = match load_static(&root, root.join("a.txt"), None, None).unwrap() {
        StaticOutcome::File { etag, .. } => etag,
        StaticOutcome::NotModified { .. } => unreachable!(),
    };
    match load_static(&root, root.join("a.txt"), Some(&etag), None).unwrap() {
        StaticOutcome::NotModified { etag: e, .. } => assert_eq!(e, etag),
        StaticOutcome::File { .. } => panic!("a current cache should get 304, not the body"),
    }
    fs::remove_dir_all(&root).ok();
}

#[test]
fn a_stale_etag_serves_the_body() {
    let root = tmpdir("stale");
    fs::write(root.join("a.txt"), b"hello").unwrap();
    assert!(matches!(
        load_static(&root, root.join("a.txt"), Some("\"stale-0\""), None).unwrap(),
        StaticOutcome::File { .. }
    ));
    fs::remove_dir_all(&root).ok();
}

#[test]
fn a_missing_file_is_a_miss() {
    let root = tmpdir("missing");
    assert!(load_static(&root, root.join("nope.txt"), None, None).is_none());
    fs::remove_dir_all(&root).ok();
}

#[cfg(unix)]
#[test]
fn a_symlink_escaping_the_root_is_rejected() {
    // The lexical check in `resolve` cannot see this: the path is a plain
    // name under the root, but the file it names links outside. Only the
    // canonicalize-and-recheck in `load_static` catches it.
    let root = tmpdir("symlink");
    let outside = tmpdir("symlink-out");
    fs::write(outside.join("secret.txt"), b"secret").unwrap();
    std::os::unix::fs::symlink(outside.join("secret.txt"), root.join("leak.txt")).unwrap();

    assert!(
        load_static(&root, root.join("leak.txt"), None, None).is_none(),
        "a symlink pointing outside the root must not be served, even though its target exists"
    );

    fs::remove_dir_all(&root).ok();
    fs::remove_dir_all(&outside).ok();
}

// --- precompressed variants -------------------------------------------

/// The `.br` is preferred over `.gz`, its bytes are what gets served, the
/// Content-Type stays the original, and the ETag is the variant's own.
#[test]
fn a_brotli_variant_is_preferred_and_served_with_the_original_type() {
    let root = tmpdir("precomp-br");
    fs::write(root.join("app.js"), b"the original javascript source").unwrap();
    fs::write(root.join("app.js.gz"), b"GZIPPED").unwrap();
    fs::write(root.join("app.js.br"), b"BROTLI").unwrap();

    match load_static(&root, root.join("app.js"), None, Some("br, gzip")).unwrap() {
        StaticOutcome::File {
            path,
            len,
            mime,
            encoding,
            vary_encoding,
            etag,
        } => {
            assert_eq!(
                std::fs::read(&path).unwrap(),
                b"BROTLI",
                "the .br bytes are served"
            );
            assert_eq!(len, 6);
            assert_eq!(
                mime, "text/javascript; charset=utf-8",
                "type is the original's"
            );
            assert_eq!(encoding, Some("br"));
            assert!(vary_encoding);
            // ETag is the variant's (len 6), not the identity's (len 30).
            assert!(
                etag.starts_with("\"6-"),
                "etag from the served file: {etag}"
            );
        }
        StaticOutcome::NotModified { .. } => panic!("expected the file"),
    }
    fs::remove_dir_all(&root).ok();
}

/// Only gzip on offer, or only gzip accepted → the `.gz` is served.
#[test]
fn gzip_is_served_when_brotli_is_absent_or_unaccepted() {
    let root = tmpdir("precomp-gz");
    fs::write(root.join("app.css"), b"body{}").unwrap();
    fs::write(root.join("app.css.gz"), b"GZ").unwrap();
    fs::write(root.join("app.css.br"), b"BR").unwrap();

    // Client refuses brotli.
    match load_static(&root, root.join("app.css"), None, Some("br;q=0, gzip")).unwrap() {
        StaticOutcome::File { encoding, path, .. } => {
            assert_eq!(encoding, Some("gzip"));
            assert_eq!(std::fs::read(&path).unwrap(), b"GZ");
        }
        StaticOutcome::NotModified { .. } => panic!("expected the file"),
    }
    fs::remove_dir_all(&root).ok();
}

/// No variant on disk → the identity file, but still `Vary: Accept-Encoding`
/// so a cache does not later feed a `.br` to a client that cannot decode it.
#[test]
fn identity_is_served_when_no_variant_exists_but_still_varies() {
    let root = tmpdir("precomp-none");
    fs::write(root.join("app.js"), b"source").unwrap();

    match load_static(&root, root.join("app.js"), None, Some("br, gzip")).unwrap() {
        StaticOutcome::File {
            encoding,
            vary_encoding,
            len,
            ..
        } => {
            assert_eq!(encoding, None, "no variant → identity");
            assert_eq!(len, 6);
            assert!(
                vary_encoding,
                "a negotiated resource varies even on the fallback"
            );
        }
        StaticOutcome::NotModified { .. } => panic!("expected the file"),
    }
    fs::remove_dir_all(&root).ok();
}

/// A binary type is never probed for a variant — no `.stat`, no `Vary` — even
/// if a stray `.gz` sits next to it.
#[test]
fn already_compressed_media_is_not_negotiated() {
    let root = tmpdir("precomp-bin");
    fs::write(root.join("logo.png"), b"\x89PNG....").unwrap();
    fs::write(root.join("logo.png.gz"), b"NOPE").unwrap();

    match load_static(&root, root.join("logo.png"), None, Some("gzip")).unwrap() {
        StaticOutcome::File {
            encoding,
            vary_encoding,
            path,
            ..
        } => {
            assert_eq!(encoding, None, "png is already compressed — serve it as-is");
            assert!(!vary_encoding);
            assert_eq!(std::fs::read(&path).unwrap(), b"\x89PNG....");
        }
        StaticOutcome::NotModified { .. } => panic!("expected the file"),
    }
    fs::remove_dir_all(&root).ok();
}

/// A negotiated root with a client that sent no `Accept-Encoding` (passed as
/// `Some("")`) still serves identity *and* marks `Vary` — so the same URL
/// answers with a consistent `Vary` whether or not the header was present.
#[test]
fn an_empty_accept_encoding_still_varies_on_a_negotiated_root() {
    let root = tmpdir("precomp-empty");
    fs::write(root.join("app.js"), b"source").unwrap();
    fs::write(root.join("app.js.br"), b"BR").unwrap();

    match load_static(&root, root.join("app.js"), None, Some("")).unwrap() {
        StaticOutcome::File {
            encoding,
            vary_encoding,
            ..
        } => {
            assert_eq!(encoding, None, "no encoding accepted → identity");
            assert!(
                vary_encoding,
                "still Vary, so a cache keys on Accept-Encoding"
            );
        }
        StaticOutcome::NotModified { .. } => panic!("expected the file"),
    }
    fs::remove_dir_all(&root).ok();
}

/// Precompression off (`accept_encoding = None`) → the old behaviour exactly,
/// no probing regardless of what sits on disk.
#[test]
fn variants_are_ignored_when_precompression_is_off() {
    let root = tmpdir("precomp-off");
    fs::write(root.join("app.js"), b"source").unwrap();
    fs::write(root.join("app.js.br"), b"BROTLI").unwrap();

    match load_static(&root, root.join("app.js"), None, None).unwrap() {
        StaticOutcome::File {
            encoding,
            vary_encoding,
            path,
            ..
        } => {
            assert_eq!(encoding, None);
            assert!(!vary_encoding);
            assert_eq!(
                std::fs::read(&path).unwrap(),
                b"source",
                "identity, not the .br"
            );
        }
        StaticOutcome::NotModified { .. } => panic!("expected the file"),
    }
    fs::remove_dir_all(&root).ok();
}

// --- the real thing: static files over an actual socket ----------------

/// Serve one connection with a static root over a real TCP socket, and
/// return exactly what the client received. This exercises the whole path a
/// deployed server runs — accept, parse, resolve, stat, read, encode, write
/// — not just `load_static` in isolation. Keep-alive off, so the client
/// reads to EOF.
fn serve_static(root: std::path::PathBuf, request: String) -> String {
    serve_static_with(root, Router::new(), request)
}

#[test]
fn options_on_a_static_file_lists_get_and_head() {
    let root = tmpdir("options-static");
    fs::write(root.join("a.txt"), b"hello").unwrap();

    let got = serve_static(root.clone(), "OPTIONS /a.txt HTTP/1.1\r\nHost: x\r\n\r\n".into());
    assert!(got.starts_with("HTTP/1.1 204 No Content\r\n"), "got {got:?}");
    assert!(got.contains("allow: GET, HEAD, OPTIONS\r\n"), "got {got:?}");
    assert!(got.ends_with("\r\n\r\n"), "no body: {got:?}");

    // A missing file is still 404.
    let got = serve_static(root.clone(), "OPTIONS /missing.txt HTTP/1.1\r\nHost: x\r\n\r\n".into());
    assert!(got.starts_with("HTTP/1.1 404"), "got {got:?}");

    // A traversal attempt is a miss, never a 204.
    let got = serve_static(root.clone(), "OPTIONS /../etc/passwd HTTP/1.1\r\nHost: x\r\n\r\n".into());
    assert!(got.starts_with("HTTP/1.1 404"), "got {got:?}");

    fs::remove_dir_all(&root).ok();
}

#[test]
fn options_on_a_static_file_that_also_has_a_route_unions_both() {
    let root = tmpdir("options-static-route");
    fs::write(root.join("form.html"), b"<form>").unwrap();
    let mut router = Router::new();
    router.add(
        "POST",
        "/form.html",
        sync_handler(|_req, _ctx| Response::new(StatusCode::OK)),
    );

    let got = serve_static_with(
        root.clone(),
        router,
        "OPTIONS /form.html HTTP/1.1\r\nHost: x\r\n\r\n".into(),
    );
    assert!(got.starts_with("HTTP/1.1 204 No Content\r\n"), "got {got:?}");
    assert!(got.contains("allow: POST, GET, HEAD, OPTIONS\r\n"), "got {got:?}");

    fs::remove_dir_all(&root).ok();
}

fn serve_static_with(root: std::path::PathBuf, router: Router, request: String) -> String {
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
        sock.write_all(request.as_bytes()).unwrap();
        let mut got = String::new();
        sock.read_to_string(&mut got).unwrap();
        got
    });

    let router = Arc::new(router);
    let context = Arc::new(AppContext::new());
    let middlewares: Arc<Vec<Arc<dyn Middleware>>> = Arc::new(Vec::new());
    let static_files = Some(Arc::new(StaticFiles::new(root)));
    let keep_alive = KeepAliveConfig {
        enabled: false,
        ..Default::default()
    };
    ex.block_on(async move {
        let (stream, _) = listener.accept().await.unwrap();
        serve_connection(
            stream,
            router,
            context,
            middlewares,
            static_files,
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

/// The `etag:` value from a raw response, quotes included.
fn etag_of(response: &str) -> String {
    response
        .lines()
        .find(|l| l.to_ascii_lowercase().starts_with("etag:"))
        .and_then(|l| l.split_once(':').map(|(_, v)| v))
        .map(|v| v.trim().to_string())
        .expect("response has an etag")
}

#[test]
fn serves_a_real_file_over_http() {
    let root = tmpdir("http-serve");
    fs::write(root.join("index.html"), b"<h1>hi</h1>").unwrap();

    let got = serve_static(
        root.clone(),
        "GET / HTTP/1.1\r\nHost: x\r\n\r\n".to_string(),
    );
    assert!(got.starts_with("HTTP/1.1 200 OK\r\n"), "got {got:?}");
    assert!(got.contains("content-type: text/html"), "got {got:?}");
    assert!(got.to_ascii_lowercase().contains("etag:"), "got {got:?}");
    assert!(
        got.contains("x-content-type-options: nosniff"),
        "got {got:?}"
    );
    assert!(got.ends_with("<h1>hi</h1>"), "got {got:?}");

    fs::remove_dir_all(&root).ok();
}

#[test]
fn streams_a_large_file_in_chunks_over_http() {
    // Larger than FILE_CHUNK (256 KiB), so the streaming loop runs several
    // read-a-chunk/write-a-chunk iterations — the path a real download takes,
    // and the reason Body::File exists (never the whole file in memory).
    let root = tmpdir("large");
    let content = "x".repeat(700_000); // ~2.7 chunks at the 256 KiB default
    fs::write(root.join("big.txt"), &content).unwrap();

    let got = serve_static(
        root.clone(),
        "GET /big.txt HTTP/1.1\r\nHost: x\r\n\r\n".to_string(),
    );
    assert!(got.starts_with("HTTP/1.1 200 OK\r\n"), "got head");
    assert!(
        got.contains("content-length: 700000"),
        "content-length must be the file size"
    );
    assert!(
        got.ends_with(&content),
        "the whole file must arrive intact across chunk boundaries (got {} body bytes)",
        got.len() - got.find("\r\n\r\n").map_or(0, |i| i + 4)
    );

    fs::remove_dir_all(&root).ok();
}

#[test]
fn head_returns_the_length_without_a_body_over_http() {
    let root = tmpdir("head");
    fs::write(root.join("a.txt"), b"hello").unwrap();

    let got = serve_static(
        root.clone(),
        "HEAD /a.txt HTTP/1.1\r\nHost: x\r\n\r\n".to_string(),
    );
    assert!(got.starts_with("HTTP/1.1 200 OK\r\n"), "got {got:?}");
    assert!(
        got.contains("content-length: 5"),
        "HEAD must send the length: {got:?}"
    );
    assert!(
        got.contains("accept-ranges: bytes"),
        "and advertise ranges: {got:?}"
    );
    // Head only — the response ends at the blank line, no "hello".
    assert!(got.ends_with("\r\n\r\n"), "HEAD must send no body: {got:?}");

    fs::remove_dir_all(&root).ok();
}

#[test]
fn a_byte_range_returns_206_over_http() {
    let root = tmpdir("range");
    fs::write(root.join("f.txt"), b"0123456789abcdef").unwrap(); // 16 bytes

    let got = serve_static(
        root.clone(),
        "GET /f.txt HTTP/1.1\r\nHost: x\r\nRange: bytes=4-7\r\n\r\n".to_string(),
    );
    assert!(
        got.starts_with("HTTP/1.1 206 Partial Content\r\n"),
        "got {got:?}"
    );
    assert!(got.contains("content-range: bytes 4-7/16"), "got {got:?}");
    assert!(got.contains("content-length: 4"), "got {got:?}");
    assert!(
        got.ends_with("4567"),
        "the 4 bytes [4,8) must be sent: {got:?}"
    );

    fs::remove_dir_all(&root).ok();
}

#[test]
fn an_unsatisfiable_range_returns_416_over_http() {
    let root = tmpdir("range416");
    fs::write(root.join("f.txt"), b"short").unwrap(); // 5 bytes

    let got = serve_static(
        root.clone(),
        "GET /f.txt HTTP/1.1\r\nHost: x\r\nRange: bytes=100-200\r\n\r\n".to_string(),
    );
    assert!(
        got.starts_with("HTTP/1.1 416 Range Not Satisfiable\r\n"),
        "got {got:?}"
    );
    assert!(
        got.contains("content-range: bytes */5"),
        "must state the real length: {got:?}"
    );

    fs::remove_dir_all(&root).ok();
}

#[test]
fn parse_range_cases() {
    use super::{parse_range, RangeSpec};
    let len = 100;
    assert!(matches!(
        parse_range("bytes=0-9", len),
        RangeSpec::Satisfiable { start: 0, end: 10 }
    ));
    assert!(matches!(
        parse_range("bytes=90-", len),
        RangeSpec::Satisfiable {
            start: 90,
            end: 100
        }
    ));
    assert!(matches!(
        parse_range("bytes=-10", len),
        RangeSpec::Satisfiable {
            start: 90,
            end: 100
        }
    ));
    // end past the resource is clamped to the last byte.
    assert!(matches!(
        parse_range("bytes=50-999", len),
        RangeSpec::Satisfiable {
            start: 50,
            end: 100
        }
    ));
    // start past the end → unsatisfiable.
    assert!(matches!(
        parse_range("bytes=100-200", len),
        RangeSpec::Unsatisfiable
    ));
    // bad syntax / multi-range / wrong unit → serve full.
    assert!(matches!(parse_range("bytes=abc", len), RangeSpec::Full));
    assert!(matches!(
        parse_range("bytes=0-9,20-29", len),
        RangeSpec::Full
    ));
    assert!(matches!(parse_range("items=0-9", len), RangeSpec::Full));
}

#[test]
fn a_conditional_request_gets_304_over_http() {
    let root = tmpdir("http-304");
    fs::write(root.join("index.html"), b"the page").unwrap();

    let first = serve_static(
        root.clone(),
        "GET / HTTP/1.1\r\nHost: x\r\n\r\n".to_string(),
    );
    let etag = etag_of(&first);

    let second = serve_static(
        root.clone(),
        format!("GET / HTTP/1.1\r\nHost: x\r\nIf-None-Match: {etag}\r\n\r\n"),
    );
    assert!(
        second.starts_with("HTTP/1.1 304 Not Modified\r\n"),
        "got {second:?}"
    );
    // 304 carries no body — the client's cached copy is current.
    assert!(
        !second.ends_with("the page"),
        "304 must not send the body: {second:?}"
    );

    fs::remove_dir_all(&root).ok();
}

#[test]
fn a_traversal_attempt_over_http_is_a_404() {
    let root = tmpdir("http-traversal");
    fs::write(root.join("index.html"), b"x").unwrap();

    // Raw, un-normalised path on the wire — the server, not a client library,
    // must reject it.
    let got = serve_static(
        root.clone(),
        "GET /%2e%2e/%2e%2e/etc/passwd HTTP/1.1\r\nHost: x\r\n\r\n".to_string(),
    );
    assert!(got.starts_with("HTTP/1.1 404"), "got {got:?}");

    fs::remove_dir_all(&root).ok();
}
