//! HTTP/2 end to end (KEP-0019): a real server, and a small client built
//! from `kernway-h2`'s own frames and HPACK, speaking h2c with prior knowledge.

#![cfg(feature = "http2")]

use kernway_core::request::Request;
use kernway_core::response::Response;
use kernway_h2::frame::{self, flag, kind, Head, PREFACE};
use kernway_h2::hpack;
use kernway_server::{AppBuilder, KernwayApp, RequestScope, StatusCode};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

/// Run the app `make` builds on a free port, and return the port.
///
/// A port found free can be taken by another test's socket before the
/// server binds it; the server then fails with `AddrInUse`, and this tries
/// another port.
fn serve(make: fn(AppBuilder) -> AppBuilder) -> u16 {
    for _ in 0..10 {
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let app = make(KernwayApp::builder().bind(&format!("127.0.0.1:{port}")).workers(1)).build();
            let _ = tx.send(app.run_until_shutdown());
        });
        for _ in 0..200 {
            if let Ok(ended) = rx.try_recv() {
                eprintln!("port {port}: the server ended at start ({ended:?}); trying another");
                break;
            }
            if TcpStream::connect(("127.0.0.1", port)).is_ok() {
                // A bind that lost the race fails at once; give it the time to.
                std::thread::sleep(Duration::from_millis(50));
                if rx.try_recv().is_ok() {
                    break;
                }
                return port;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }
    panic!("the server did not start");
}

fn start() -> u16 {
    serve(|b| {
        b.get("/hello", |req: Request, _s: &RequestScope| {
                let text = format!(
                    "hello {} {} q={} host={}",
                    req.version,
                    req.path,
                    req.query.get("q").unwrap_or("-"),
                    req.header("host").unwrap_or("-")
                );
                async move { Response::new(StatusCode::OK).content_type("text/plain").body(text.into_bytes()) }
            })
            .get("/slow", |_req: Request, _s: &RequestScope| async {
                rt_core::sleep(Duration::from_millis(200)).await;
                Response::new(StatusCode::OK).body(b"slow".to_vec())
            })
            .get("/big", |_req: Request, _s: &RequestScope| async {
                Response::new(StatusCode::OK).body(vec![b'z'; 3 << 20])
            })
            .post("/echo", |req: Request, _s: &RequestScope| {
                let body = req.body.clone();
                let spooled = req.body_spool.as_ref().map(|s| (s.len, std::fs::read(&s.path).map(|b| b.iter().map(|&x| u64::from(x)).sum::<u64>())));
                async move {
                    match spooled {
                        Some((n, Ok(sum))) => Response::new(StatusCode::OK).body(format!("spooled {n} sum {sum}").into_bytes()),
                        Some((n, Err(e))) => Response::new(StatusCode::INTERNAL_SERVER_ERROR).body(format!("spooled {n}: {e}").into_bytes()),
                        None => Response::new(StatusCode::OK).body(body),
                    }
                }
            })
    })
}

/// What came back on one stream.
#[derive(Debug, Default)]
struct Answer {
    fields: Vec<(String, String)>,
    body: Vec<u8>,
    reset: Option<u32>,
    done: bool,
}

impl Answer {
    fn status(&self) -> &str {
        self.fields.iter().find(|(n, _)| n == ":status").map_or("", |(_, v)| v)
    }
}

struct Client {
    sock: TcpStream,
    enc: hpack::Encoder,
    dec: hpack::Decoder,
    buf: Vec<u8>,
    answers: HashMap<u32, Answer>,
    goaway: Option<(u32, u32)>,
    /// What the server lets us send: on the connection, per stream, and
    /// what a new stream starts with.
    conn_window: i64,
    windows: HashMap<u32, i64>,
    initial_window: i64,
    settings_seen: bool,
}

impl Client {
    fn connect(port: u16) -> Self {
        let mut sock = TcpStream::connect(("127.0.0.1", port)).unwrap();
        sock.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        let mut hello = PREFACE.to_vec();
        // A big window, so large answers need no WINDOW_UPDATE from us.
        frame::write_settings(&mut hello, &[(frame::setting::INITIAL_WINDOW_SIZE, (1 << 31) - 1)]);
        frame::write_window_update(&mut hello, 0, (1 << 31) - 1 - 65_535);
        sock.write_all(&hello).unwrap();
        Self {
            sock,
            enc: hpack::Encoder::new(),
            dec: hpack::Decoder::new(4096),
            buf: Vec::new(),
            answers: HashMap::new(),
            goaway: None,
            conn_window: 65_535,
            windows: HashMap::new(),
            initial_window: 65_535,
            settings_seen: false,
        }
    }

    fn request(&mut self, stream: u32, method: &str, path: &str, extra: &[(&str, &str)], body: Option<&[u8]>) {
        let mut fields: Vec<(&[u8], &[u8])> =
            vec![(b":method", method.as_bytes()), (b":scheme", b"http"), (b":path", path.as_bytes()), (b":authority", b"example.test")];
        fields.extend(extra.iter().map(|(n, v)| (n.as_bytes(), v.as_bytes())));
        let mut block = Vec::new();
        self.enc.encode(fields, &mut block);
        let mut out = Vec::new();
        frame::write_headers(&mut out, stream, &block, body.is_none(), 16_384);
        self.sock.write_all(&out).unwrap();
        let Some(mut body) = body else { return };
        // The server's settings say how much a stream may send.
        self.run(|c| c.settings_seen);
        self.windows.entry(stream).or_insert(self.initial_window);
        if body.is_empty() {
            out.clear();
            frame::write_data(&mut out, stream, &[], true);
            self.sock.write_all(&out).unwrap();
        }
        while !body.is_empty() {
            let window = self.conn_window.min(self.windows[&stream]);
            if window <= 0 {
                // Wait for a WINDOW_UPDATE.
                let (before_c, before_s) = (self.conn_window, self.windows[&stream]);
                self.run(|c| c.conn_window != before_c || c.windows[&stream] != before_s || c.answers.get(&stream).is_some_and(|a| a.done));
                if self.answers.get(&stream).is_some_and(|a| a.done) {
                    return;
                }
                continue;
            }
            let n = body.len().min(16_384).min(window as usize);
            out.clear();
            frame::write_data(&mut out, stream, &body[..n], n == body.len());
            self.sock.write_all(&out).unwrap();
            body = &body[n..];
            self.conn_window -= n as i64;
            *self.windows.get_mut(&stream).unwrap() -= n as i64;
        }
    }

    fn reset(&mut self, stream: u32) {
        let mut out = Vec::new();
        frame::write_rst(&mut out, stream, kernway_h2::Reason::Cancel);
        self.sock.write_all(&out).unwrap();
    }

    /// Read frames until `until` holds (or the connection ends).
    fn run(&mut self, until: impl Fn(&Self) -> bool) {
        let mut chunk = [0u8; 65_536];
        while !until(self) {
            while let Some(()) = self.frame() {}
            if until(self) {
                break;
            }
            match self.sock.read(&mut chunk) {
                Ok(0) | Err(_) => return,
                Ok(n) => self.buf.extend_from_slice(&chunk[..n]),
            }
        }
    }

    fn frame(&mut self) -> Option<()> {
        if self.buf.len() < 9 {
            return None;
        }
        let head = Head::parse(self.buf[..9].try_into().unwrap());
        let end = 9 + head.len as usize;
        if self.buf.len() < end {
            return None;
        }
        let payload: Vec<u8> = self.buf[9..end].to_vec();
        self.buf.drain(..end);
        let answer = self.answers.entry(head.stream).or_default();
        match head.kind {
            kind::HEADERS => {
                let dec = &mut self.dec;
                dec.decode(&payload, 1 << 20, |f| {
                    answer.fields.push((String::from_utf8(f.name).unwrap(), String::from_utf8(f.value).unwrap()));
                })
                .unwrap();
                answer.done |= head.has(flag::END_STREAM);
            }
            kind::DATA => {
                answer.body.extend_from_slice(&payload);
                answer.done |= head.has(flag::END_STREAM);
            }
            kind::RST_STREAM => {
                answer.reset = Some(u32::from_be_bytes(payload[..4].try_into().unwrap()));
                answer.done = true;
            }
            kind::GOAWAY => {
                self.goaway = Some((
                    u32::from_be_bytes(payload[..4].try_into().unwrap()),
                    u32::from_be_bytes(payload[4..8].try_into().unwrap()),
                ));
            }
            kind::WINDOW_UPDATE => {
                let n = i64::from(u32::from_be_bytes(payload[..4].try_into().unwrap()));
                if head.stream == 0 {
                    self.conn_window += n;
                } else if let Some(w) = self.windows.get_mut(&head.stream) {
                    *w += n;
                }
            }
            kind::SETTINGS if !head.has(flag::ACK) => {
                for entry in payload.chunks(6) {
                    if u16::from_be_bytes([entry[0], entry[1]]) == frame::setting::INITIAL_WINDOW_SIZE {
                        self.initial_window = i64::from(u32::from_be_bytes(entry[2..6].try_into().unwrap()));
                    }
                }
                self.settings_seen = true;
                let mut ack = Vec::new();
                frame::write_settings_ack(&mut ack);
                self.sock.write_all(&ack).unwrap();
            }
            _ => {}
        }
        Some(())
    }

    fn answer(&mut self, stream: u32) -> Answer {
        self.run(|c| c.answers.get(&stream).is_some_and(|a| a.done));
        self.answers.remove(&stream).unwrap_or_default()
    }
}

#[test]
fn a_request_over_h2c_reaches_the_same_handler() {
    let port = start();
    let mut c = Client::connect(port);
    c.request(1, "GET", "/hello?q=42", &[], None);
    let a = c.answer(1);
    assert_eq!(a.status(), "200");
    assert_eq!(String::from_utf8_lossy(&a.body), "hello HTTP/2.0 /hello q=42 host=example.test");
    assert!(a.fields.iter().any(|(n, v)| n == "content-length" && v == "44"), "{:?}", a.fields);
    assert!(!a.fields.iter().any(|(n, _)| n == "connection"), "no HTTP/1 connection field: {:?}", a.fields);
}

#[test]
fn many_streams_share_one_connection_and_a_slow_one_holds_up_nobody() {
    let port = start();
    let mut c = Client::connect(port);
    c.request(1, "GET", "/slow", &[], None);
    for i in 0..20u32 {
        c.request(3 + 2 * i, "GET", &format!("/hello?q={i}"), &[], None);
    }
    // Every quick one is answered before the slow one.
    c.run(|c| (0..20u32).all(|i| c.answers.get(&(3 + 2 * i)).is_some_and(|a| a.done)));
    assert!(!c.answers.get(&1).is_some_and(|a| a.done), "the slow stream finished first");
    for i in 0..20u32 {
        let a = c.answers.remove(&(3 + 2 * i)).unwrap();
        assert!(String::from_utf8_lossy(&a.body).ends_with(&format!("q={i} host=example.test")));
    }
    assert_eq!(c.answer(1).body, b"slow");
}

#[test]
fn bodies_up_and_down() {
    let port = start();
    let mut c = Client::connect(port);
    c.request(1, "POST", "/echo", &[("content-length", "5")], Some(b"hello"));
    assert_eq!(c.answer(1).body, b"hello");
    // Larger than the in-memory limit (1 MiB by default): spooled to disk.
    let big: Vec<u8> = (0..3_000_000u32).map(|i| (i % 251) as u8).collect();
    let sum: u64 = big.iter().map(|&b| u64::from(b)).sum();
    c.request(3, "POST", "/echo", &[], Some(&big));
    let a = c.answer(3);
    assert_eq!(String::from_utf8_lossy(&a.body), format!("spooled 3000000 sum {sum}"));
    // A large answer crosses many DATA frames under flow control.
    c.request(5, "GET", "/big", &[], None);
    let a = c.answer(5);
    assert_eq!(a.body.len(), 3 << 20);
}

#[test]
fn a_body_longer_than_declared_is_refused() {
    let port = start();
    let mut c = Client::connect(port);
    c.request(1, "POST", "/echo", &[("content-length", "3")], Some(b"hello"));
    let a = c.answer(1);
    assert_eq!(a.reset, Some(kernway_h2::Reason::ProtocolError.code()));
    // The connection carries on.
    c.request(3, "GET", "/hello", &[], None);
    assert_eq!(c.answer(3).status(), "200");
}

#[test]
fn a_cancelled_stream_leaves_the_connection_working() {
    let port = start();
    let mut c = Client::connect(port);
    c.request(1, "GET", "/slow", &[], None);
    c.reset(1);
    c.request(3, "GET", "/hello", &[], None);
    assert_eq!(c.answer(3).status(), "200");
    std::thread::sleep(Duration::from_millis(300));
    c.request(5, "GET", "/hello", &[], None);
    assert_eq!(c.answer(5).status(), "200");
    assert!(!c.answers.get(&1).is_some_and(|a| a.status() == "200"), "a reset stream is not answered");
}

#[test]
fn http1_still_works_on_the_same_port() {
    let port = start();
    let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s.write_all(b"GET /hello HTTP/1.1\r\nHost: one\r\nConnection: close\r\n\r\n").unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).unwrap();
    assert!(out.starts_with("HTTP/1.1 200"), "{out}");
    assert!(out.ends_with("hello HTTP/1.1 /hello q=- host=one"), "{out}");
}

#[test]
fn garbage_after_the_preface_gets_a_goaway() {
    let port = start();
    let mut c = Client::connect(port);
    // A DATA frame on stream 0 is a connection error.
    let mut bad = Vec::new();
    frame::write_data(&mut bad, 0, b"x", false);
    c.sock.write_all(&bad).unwrap();
    c.run(|c| c.goaway.is_some());
    assert_eq!(c.goaway.map(|(_, code)| code), Some(kernway_h2::Reason::ProtocolError.code()));
}

/// A client we did not write: curl (nghttp2), where it has HTTP/2. Skipped
/// where it does not.
#[test]
fn curl_speaks_h2c_to_it() {
    let Ok(version) = std::process::Command::new("curl").arg("-V").output() else { return };
    if !String::from_utf8_lossy(&version.stdout).contains("HTTP2") {
        eprintln!("curl without HTTP/2: skipped");
        return;
    }
    let port = start();
    let out = std::process::Command::new("curl")
        .args(["-sS", "--http2-prior-knowledge", "-w", "\n%{http_version} %{http_code}"])
        .arg(format!("http://127.0.0.1:{port}/hello?q=curl"))
        .arg(format!("http://127.0.0.1:{port}/hello?q=again"))
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "{text} {}", String::from_utf8_lossy(&out.stderr));
    assert!(text.contains("hello HTTP/2.0 /hello q=curl host=127.0.0.1"), "{text}");
    assert!(text.contains("hello HTTP/2.0 /hello q=again"), "{text}");
    assert_eq!(text.matches("2 200").count(), 2, "{text}");
    // A body up, through curl's own flow control.
    let big = std::env::temp_dir().join(format!("kernway-h2-curl-{port}"));
    std::fs::write(&big, vec![7u8; 2_500_000]).unwrap();
    let out = std::process::Command::new("curl")
        .args(["-sS", "--http2-prior-knowledge", "--data-binary"])
        .arg(format!("@{}", big.display()))
        .arg(format!("http://127.0.0.1:{port}/echo"))
        .output()
        .unwrap();
    let _ = std::fs::remove_file(&big);
    assert_eq!(String::from_utf8_lossy(&out.stdout), format!("spooled 2500000 sum {}", 7 * 2_500_000), "{}", String::from_utf8_lossy(&out.stderr));
}

/// Serve on `KW_H2SPEC_PORT` for a while, for running `h2spec` against by
/// hand: `KW_H2SPEC_PORT=8099 cargo test --features http2 --test http2 -- --ignored hold`.
#[test]
#[ignore]
fn hold_a_server_for_h2spec() {
    let port: u16 = std::env::var("KW_H2SPEC_PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(8099);
    std::thread::spawn(move || {
        KernwayApp::builder()
            .bind(&format!("0.0.0.0:{port}"))
            .workers(1)
            .get("/", |_req: Request, _s: &RequestScope| async { Response::new(StatusCode::OK).body(b"ok".to_vec()) })
            .post("/", |_req: Request, _s: &RequestScope| async { Response::new(StatusCode::OK).body(b"ok".to_vec()) })
            .build()
            .run_until_shutdown()
            .unwrap();
    });
    std::thread::sleep(Duration::from_secs(u64::from(std::env::var("KW_H2SPEC_SECS").ok().and_then(|s| s.parse().ok()).unwrap_or(120u32))));
}

/// Several connections, each keeping a hundred streams in flight until it
/// has asked two thousand times: every answer arrives, right, on its stream.
#[test]
fn many_connections_with_many_streams_in_flight() {
    let port = start();
    let threads: Vec<_> = (0..6)
        .map(|t| {
            std::thread::spawn(move || {
                let mut c = Client::connect(port);
                let (total, window) = (2000u32, 100u32);
                let mut next = 0u32;
                let mut answered = 0u32;
                let mut in_flight = std::collections::HashSet::new();
                while answered < total {
                    while next < total && (in_flight.len() as u32) < window {
                        let id = 1 + 2 * next;
                        c.request(id, "GET", &format!("/hello?q={t}-{next}"), &[], None);
                        in_flight.insert(id);
                        next += 1;
                    }
                    c.run(|c| in_flight.iter().any(|id| c.answers.get(id).is_some_and(|a| a.done)));
                    let done: Vec<u32> = in_flight.iter().copied().filter(|id| c.answers.get(id).is_some_and(|a| a.done)).collect();
                    assert!(!done.is_empty(), "connection {t} stalled with {} in flight", in_flight.len());
                    for id in done {
                        in_flight.remove(&id);
                        let a = c.answers.remove(&id).unwrap();
                        let n = (id - 1) / 2;
                        assert_eq!(a.status(), "200", "stream {id}");
                        assert!(String::from_utf8_lossy(&a.body).contains(&format!("q={t}-{n} ")), "stream {id}: {:?}", String::from_utf8_lossy(&a.body));
                        answered += 1;
                    }
                }
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
}

/// A header block that never ends (CONTINUATION held open, a byte at a
/// time) is bounded by `head_timeout`, as an HTTP/1.1 head is.
#[test]
fn a_header_block_left_open_is_cut_off_at_the_head_timeout() {
    let port = serve(|b| {
        b.limits(kernway_server::ServerLimits { head_timeout: Duration::from_millis(600), ..Default::default() })
            .get("/", |_req: Request, _s: &RequestScope| async { Response::new(StatusCode::OK).body(b"ok".to_vec()) })
    });
    let mut c = Client::connect(port);
    let mut block = Vec::new();
    c.enc.encode([(&b":method"[..], &b"GET"[..]), (b":scheme", b"http"), (b":path", b"/")], &mut block);
    // HEADERS without END_HEADERS, then a trickle of CONTINUATIONs.
    let mut out = Vec::new();
    frame::write_head(&mut out, block.len(), kind::HEADERS, flag::END_STREAM, 1);
    out.extend_from_slice(&block);
    c.sock.write_all(&out).unwrap();
    let started = std::time::Instant::now();
    let mut closed = false;
    while started.elapsed() < Duration::from_secs(5) {
        let mut cont = Vec::new();
        frame::write_head(&mut cont, 1, kind::CONTINUATION, 0, 1);
        cont.push(0x82); // ":method: GET" again, indexed: a byte of real block
        if c.sock.write_all(&cont).is_err() {
            closed = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(closed, "the connection was still open after {:?}", started.elapsed());
    assert!(started.elapsed() < Duration::from_secs(3), "cut off late: {:?}", started.elapsed());
}

/// The limits HTTP/1.1 has hold for a stream too: a body trickled below
/// `body_min_rate` gets 408, a handler past `request_timeout` gets 503, and
/// the connection serves on.
#[test]
fn slow_bodies_and_stuck_handlers_are_bounded_per_stream() {
    let port = serve(|b| {
        b.limits(kernway_server::ServerLimits {
            body_min_rate: 1000,
            body_rate_grace: Duration::from_millis(300),
            request_timeout: Some(Duration::from_millis(300)),
            ..Default::default()
        })
        .post("/echo", |req: Request, _s: &RequestScope| {
            let n = req.body.len();
            async move { Response::new(StatusCode::OK).body(format!("{n}").into_bytes()) }
        })
        .get("/hang", |_req: Request, _s: &RequestScope| async { std::future::pending::<Response>().await })
        .get("/hello", |_req: Request, _s: &RequestScope| async { Response::new(StatusCode::OK).body(b"hi".to_vec()) })
    });
    let mut c = Client::connect(port);
    // Ten bytes every 50 ms: 200 B/s, a fifth of the floor.
    let mut block = Vec::new();
    c.enc.encode([(&b":method"[..], &b"POST"[..]), (b":scheme", b"http"), (b":path", b"/echo")], &mut block);
    let mut out = Vec::new();
    frame::write_headers(&mut out, 1, &block, false, 16_384);
    c.sock.write_all(&out).unwrap();
    let mut trickle = c.sock.try_clone().unwrap();
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stopped = stop.clone();
    let sender = std::thread::spawn(move || {
        for _ in 0..100 {
            if stopped.load(std::sync::atomic::Ordering::Relaxed) {
                return;
            }
            let mut data = Vec::new();
            frame::write_data(&mut data, 1, &[b'x'; 10], false);
            if trickle.write_all(&data).is_err() {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    });
    let started = std::time::Instant::now();
    let a = c.answer(1);
    assert_eq!(a.status(), "408", "{a:?}");
    assert!(started.elapsed() < Duration::from_secs(3), "took {:?}", started.elapsed());
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    sender.join().unwrap();
    // A handler that never returns.
    let started = std::time::Instant::now();
    c.request(3, "GET", "/hang", &[], None);
    assert_eq!(c.answer(3).status(), "503");
    assert!(started.elapsed() < Duration::from_secs(3));
    // And the connection is still good.
    c.request(5, "GET", "/hello", &[], None);
    assert_eq!(c.answer(5).body, b"hi");
}
