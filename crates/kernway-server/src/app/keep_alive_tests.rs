use super::*;
use kernway_core::request::HttpVersion;
use std::io::{Read, Write};
use std::time::Instant;

fn ping_router() -> Router {
    let mut router = Router::new();
    router.add(
        "GET",
        "/n",
        sync_handler(|_req, _ctx| Response::new(StatusCode::OK).body(b"ok".to_vec())),
    );
    // Protocol switch: greet, then echo everything (bytes pipelined after the
    // request first, then whatever the client sends) until it closes.
    router.add(
        "GET",
        "/upgrade",
        sync_handler(|_req, _ctx| {
            let mut response = Response::new(StatusCode::SWITCHING_PROTOCOLS);
            response.headers.insert("upgrade", "echo");
            response.upgrade(|mut up: Upgraded| {
                Box::pin(async move {
                    let _ = up.writer.write_all(b"hi:").await;
                    if !up.buffered.is_empty() {
                        let _ = up.writer.write_all(&up.buffered).await;
                    }
                    let mut buf = [0u8; 64];
                    while let Ok(n) = up.reader.read(&mut buf).await {
                        if n == 0 || up.writer.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                    }
                    up.writer.shutdown();
                })
            })
        }),
    );
    // Reports how many free read buffers the shard's pool holds once the
    // upgrade task runs (see `upgrade_returns_the_http_read_buffers`).
    router.add(
        "GET",
        "/upgrade-pool",
        sync_handler(|_req, _ctx| {
            Response::new(StatusCode::SWITCHING_PROTOCOLS).upgrade(|mut up: Upgraded| {
                Box::pin(async move {
                    let free = crate::bufpool::free_count();
                    let _ = up.writer.write_all(format!("pool={free}").as_bytes()).await;
                    up.writer.shutdown();
                })
            })
        }),
    );
    router.add(
        "GET",
        "/chunked",
        sync_handler(|_req, _ctx| {
            Response::new(StatusCode::OK)
                .chunked(Box::new(VecChunks(vec![b"AB".to_vec(), b"CDE".to_vec()])))
        }),
    );
    router
}

/// `101` then the raw socket: no content-length, `connection: upgrade`, bytes
/// sent right behind the request (pipelined) reach the upgrade task, and the
/// task can read and write freely afterwards.
#[test]
fn upgrade_hands_the_socket_to_the_upgrade_task() {
    let got = with_server(KeepAliveConfig::default(), |mut sock| {
        sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        sock.write_all(b"GET /upgrade HTTP/1.1\r\nHost: x\r\n\r\nEARLY").unwrap();
        let mut got = Vec::new();
        let mut buf = [0u8; 256];
        // Head + "hi:" + "EARLY" (may arrive in pieces).
        while !String::from_utf8_lossy(&got).contains("EARLY") {
            let n = sock.read(&mut buf).unwrap();
            assert!(n > 0, "closed early: {:?}", String::from_utf8_lossy(&got));
            got.extend_from_slice(&buf[..n]);
        }
        sock.write_all(b"later").unwrap();
        while !String::from_utf8_lossy(&got).ends_with("later") {
            let n = sock.read(&mut buf).unwrap();
            assert!(n > 0);
            got.extend_from_slice(&buf[..n]);
        }
        sock.shutdown(std::net::Shutdown::Write).unwrap();
        String::from_utf8(got).unwrap()
    });
    let (head, rest) = got.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("HTTP/1.1 101 Switching Protocols"), "{head:?}");
    assert!(head.contains("connection: upgrade"), "{head:?}");
    assert!(head.contains("upgrade: echo"), "{head:?}");
    assert!(!head.contains("content-length"), "{head:?}");
    assert_eq!(rest, "hi:EARLYlater");
}

/// An upgraded connection (a WebSocket) can live for hours: the HTTP
/// request's two pooled read buffers (2 x `READ_CHUNK`) must go back to the
/// shard's pool at the hand-over, not stay pinned for the connection's
/// lifetime — measured by `benchmarks/ws-load`, that was ~16 KiB of every
/// idle WebSocket's ~21 KiB.
#[test]
fn upgrade_returns_the_http_read_buffers() {
    let got = with_server(KeepAliveConfig::default(), |mut sock| {
        sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        sock.write_all(b"GET /upgrade-pool HTTP/1.1\r\nHost: x\r\n\r\n")
            .unwrap();
        let mut got = Vec::new();
        sock.read_to_end(&mut got).unwrap();
        String::from_utf8(got).unwrap()
    });
    let (_, body) = got.split_once("\r\n\r\n").unwrap();
    assert_eq!(
        body, "pool=2",
        "the upgrade task still holds the HTTP buffers"
    );
}

/// A BodyStream that drains a fixed list of chunks, for the chunked test.
struct VecChunks(Vec<Vec<u8>>);
impl kernway_core::response::BodyStream for VecChunks {
    fn next(&mut self) -> kernway_core::layer::BoxFuture<'_, std::io::Result<Option<Vec<u8>>>> {
        Box::pin(async move {
            Ok(if self.0.is_empty() {
                None
            } else {
                Some(self.0.remove(0))
            })
        })
    }
}

#[test]
fn chunked_body_is_transfer_encoded_on_the_wire() {
    use std::io::{Read, Write};
    let got = with_server(
        KeepAliveConfig { enabled: false, ..Default::default() },
        |mut sock| {
            sock.write_all(b"GET /chunked HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
            let mut s = String::new();
            sock.read_to_string(&mut s).unwrap();
            s
        },
    );
    let lower = got.to_lowercase();
    assert!(lower.contains("transfer-encoding: chunked"), "{got:?}");
    assert!(!lower.contains("content-length"), "{got:?}");
    // Each chunk framed `<hex-len>\r\n<data>\r\n`, terminated by `0\r\n\r\n`.
    assert!(got.contains("2\r\nAB\r\n"), "{got:?}");
    assert!(got.contains("3\r\nCDE\r\n"), "{got:?}");
    assert!(got.ends_with("0\r\n\r\n"), "{got:?}");
}

/// Serve one connection with `keep_alive`, driving it from a client closure.
fn with_server<T: Send + 'static>(
    keep_alive: KeepAliveConfig,
    client: impl FnOnce(std::net::TcpStream) -> T + Send + 'static,
) -> T {
    with_server_shutdown(keep_alive, Shutdown::new(), |sock, _shutdown| client(sock))
}

/// As above, but the client closure also gets the shutdown handle — so a
/// test can stop the server from the client's side, mid-connection, the way
/// a real signal arrives while a connection is open.
fn with_server_shutdown<T: Send + 'static>(
    keep_alive: KeepAliveConfig,
    shutdown: Shutdown,
    client: impl FnOnce(std::net::TcpStream, Shutdown) -> T + Send + 'static,
) -> T {
    let ex = rt_core::Executor::new().unwrap();
    let (mut listener, addr) = ex
        .block_on(async {
            let l = rt_net::AsyncTcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
            let a = l.local_addr().unwrap();
            (l, a)
        })
        .unwrap();

    let for_client = shutdown.clone();
    let handle = std::thread::spawn(move || {
        client(std::net::TcpStream::connect(addr).unwrap(), for_client)
    });

    let router = Arc::new(ping_router());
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
            shutdown,
        )
        .await;
    })
    .unwrap();
    // An upgraded connection continues in a task of its own: drive it to the end.
    ex.run().unwrap();

    handle.join().unwrap()
}

/// Read one response off `sock`, using content-length to know where it ends
/// — the same framing a real client relies on to reuse the connection.
fn read_one(sock: &mut std::net::TcpStream) -> String {
    let mut got = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        let n = sock.read(&mut byte).unwrap();
        assert_ne!(
            n,
            0,
            "connection closed mid-response: {:?}",
            String::from_utf8_lossy(&got)
        );
        got.push(byte[0]);
        if let Some(head_end) = got.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&got[..head_end]).to_lowercase();
            let len: usize = head
                .split("content-length:")
                .nth(1)
                .and_then(|rest| rest.split("\r\n").next())
                .and_then(|v| v.trim().parse().ok())
                .unwrap_or(0);
            if got.len() == head_end + 4 + len {
                return String::from_utf8(got).unwrap();
            }
        }
    }
}

#[test]
fn three_requests_are_served_on_one_connection() {
    let responses = with_server(KeepAliveConfig::default(), |mut sock| {
        let mut out = Vec::new();
        for _ in 0..3 {
            sock.write_all(b"GET /n HTTP/1.1\r\nHost: x\r\n\r\n")
                .unwrap();
            out.push(read_one(&mut sock));
        }
        // Tell the server we are done so it does not sit out the idle timeout.
        sock.write_all(b"GET /n HTTP/1.1\r\nHost: x\r\nconnection: close\r\n\r\n")
            .unwrap();
        out.push(read_one(&mut sock));
        out
    });

    for response in &responses[..3] {
        assert!(
            response.contains("connection: keep-alive"),
            "got {response:?}"
        );
        assert!(response.ends_with("ok"));
    }
    assert!(
        responses[3].contains("connection: close"),
        "got {:?}",
        responses[3]
    );
}

#[test]
fn pipelined_requests_in_one_packet_are_both_answered() {
    // Both requests arrive in a single read; the leftover bytes of the
    // first read must survive into the next loop iteration.
    let responses = with_server(KeepAliveConfig::default(), |mut sock| {
        sock.write_all(
            b"GET /n HTTP/1.1\r\nHost: x\r\n\r\nGET /n HTTP/1.1\r\nHost: x\r\nconnection: close\r\n\r\n",
        )
        .unwrap();
        (read_one(&mut sock), read_one(&mut sock))
    });
    assert!(responses.0.ends_with("ok"));
    assert!(responses.1.ends_with("ok"));
    assert!(responses.1.contains("connection: close"));
}

#[test]
fn an_http10_client_gets_a_closed_connection_by_default() {
    let response = with_server(KeepAliveConfig::default(), |mut sock| {
        sock.write_all(b"GET /n HTTP/1.0\r\nHost: x\r\n\r\n")
            .unwrap();
        let mut got = String::new();
        sock.read_to_string(&mut got).unwrap(); // returns only on EOF
        got
    });
    assert!(response.contains("connection: close"), "got {response:?}");
}

#[test]
fn an_idle_connection_is_closed_after_the_timeout() {
    // Without this bound a client could hold a task and an fd indefinitely
    // by connecting and saying nothing.
    let started = Instant::now();
    let keep_alive = KeepAliveConfig {
        idle_timeout: Duration::from_millis(150),
        ..Default::default()
    };
    let response = with_server(keep_alive, |mut sock| {
        sock.write_all(b"GET /n HTTP/1.1\r\nHost: x\r\n\r\n")
            .unwrap();
        let mut got = String::new();
        sock.read_to_string(&mut got).unwrap(); // blocks until the server gives up
        got
    });
    assert!(response.contains("connection: keep-alive"));
    let waited = started.elapsed();
    assert!(
        waited >= Duration::from_millis(150),
        "closed too early: {waited:?}"
    );
    assert!(
        waited < Duration::from_secs(3),
        "idle timeout did not fire: {waited:?}"
    );
}

#[test]
fn max_requests_closes_the_connection_even_if_the_client_wants_more() {
    let keep_alive = KeepAliveConfig {
        max_requests: 2,
        ..Default::default()
    };
    let responses = with_server(keep_alive, |mut sock| {
        let mut out = Vec::new();
        for _ in 0..2 {
            sock.write_all(b"GET /n HTTP/1.1\r\nHost: x\r\n\r\n")
                .unwrap();
            out.push(read_one(&mut sock));
        }
        out
    });
    assert!(responses[0].contains("connection: keep-alive"));
    assert!(
        responses[1].contains("connection: close"),
        "the cap must be announced, not just enforced silently: {:?}",
        responses[1]
    );
}

#[test]
fn keep_alive_can_be_turned_off_entirely() {
    let config = KeepAliveConfig {
        enabled: false,
        ..Default::default()
    };
    let response = with_server(config, |mut sock| {
        sock.write_all(b"GET /n HTTP/1.1\r\nHost: x\r\n\r\n")
            .unwrap();
        let mut got = String::new();
        sock.read_to_string(&mut got).unwrap();
        got
    });
    assert!(response.contains("connection: close"), "got {response:?}");
}

#[test]
fn an_idle_kept_alive_connection_closes_as_soon_as_shutdown_is_signalled() {
    // The common shape at shutdown: a browser holding a connection open with
    // nothing to send. Waiting out its idle timeout would spend the whole
    // drain budget on a client that has no work in flight at all.
    let keep_alive = KeepAliveConfig {
        idle_timeout: Duration::from_secs(30),
        ..Default::default()
    };
    let (response, waited) =
        with_server_shutdown(keep_alive, Shutdown::new(), |mut sock, shutdown| {
            sock.write_all(b"GET /n HTTP/1.1\r\nHost: x\r\n\r\n")
                .unwrap();
            let first = read_one(&mut sock);
            let started = Instant::now();
            shutdown.trigger();
            let mut rest = String::new();
            sock.read_to_string(&mut rest).unwrap(); // returns on EOF
            (first, started.elapsed())
        });

    assert!(response.contains("connection: keep-alive"));
    assert!(
        waited < Duration::from_secs(5),
        "the connection sat out its 30s idle timeout instead of closing: {waited:?}"
    );
}

#[test]
fn a_request_arriving_during_shutdown_is_answered_and_the_connection_closed() {
    // Answering and announcing `close` is what keeps a rolling restart from
    // producing stray errors: the client is told not to reuse this socket
    // instead of discovering it the hard way on its next request.
    let shutdown = Shutdown::new();
    shutdown.trigger();
    let response = with_server_shutdown(KeepAliveConfig::default(), shutdown, |mut sock, _| {
        sock.write_all(b"GET /n HTTP/1.1\r\nHost: x\r\n\r\n")
            .unwrap();
        let mut got = String::new();
        sock.read_to_string(&mut got).unwrap();
        got
    });
    assert!(response.contains("HTTP/1.1 200 OK"), "got {response:?}");
    assert!(
        response.ends_with("ok"),
        "the request was dropped: {response:?}"
    );
    assert!(response.contains("connection: close"), "got {response:?}");
}

#[test]
fn a_half_sent_request_is_still_finished_after_the_signal() {
    // Shutdown must not cut a request that is mid-flight on the wire —
    // that is precisely the in-flight work the drain exists to protect.
    let shutdown = Shutdown::new();
    let response = with_server_shutdown(
        KeepAliveConfig::default(),
        shutdown,
        |mut sock, shutdown| {
            sock.write_all(b"GET /n HTTP/1.1\r\nHo").unwrap();
            sock.flush().unwrap();
            std::thread::sleep(Duration::from_millis(30)); // the server is now mid-request
            shutdown.trigger();
            sock.write_all(b"st: x\r\n\r\n").unwrap();
            let mut got = String::new();
            sock.read_to_string(&mut got).unwrap();
            got
        },
    );
    assert!(
        response.ends_with("ok"),
        "the half-read request was abandoned: {response:?}"
    );
}

#[test]
fn the_parser_reports_the_version_the_client_sent() {
    let req = kernway_http::parse_bytes(b"GET / HTTP/1.0\r\n\r\n").unwrap();
    match req {
        kernway_http::Parsed::Complete { request, .. } => {
            assert_eq!(request.version, HttpVersion::Http10)
        }
        kernway_http::Parsed::Incomplete => panic!("expected a complete request"),
    }
}
