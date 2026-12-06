//! HTTPS end to end: real TLS clients against the server, certificates minted
//! per run. Keep-alive, a spooled upload and a file download through the
//! encryption, a WebSocket-style upgrade over TLS, configuration from
//! `server.tls.*`, the handshake deadline, and a plaintext client refused.
#![cfg(feature = "tls")]

use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::{Duration, Instant};

use kernway_config::Config;
use kernway_core::request::Request;
use kernway_core::response::{Response, Upgraded};
use kernway_server::{AppBuilder, KernwayApp, RequestScope, ServerLimits, StatusCode};
use kernway_tls::rustls::{ClientConnection, StreamOwned};
use kernway_tls::{client_config, CertCheck};

struct Certs {
    ca_pem: Vec<u8>,
    cert_pem: Vec<u8>,
    key_pem: Vec<u8>,
}

fn certs() -> Certs {
    use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};
    let mut p = CertificateParams::new(Vec::<String>::new()).unwrap();
    p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca_key = KeyPair::generate().unwrap();
    let ca = p.self_signed(&ca_key).unwrap();
    let leaf_key = KeyPair::generate().unwrap();
    let leaf = CertificateParams::new(vec!["localhost".to_string()]).unwrap().signed_by(&leaf_key, &ca, &ca_key).unwrap();
    Certs { ca_pem: ca.pem().into_bytes(), cert_pem: leaf.pem().into_bytes(), key_pem: leaf_key.serialize_pem().into_bytes() }
}

/// The certificate and key written where the server can read them.
fn write_pems(c: &Certs, tag: &str) -> (std::path::PathBuf, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!("kw-tls-{tag}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let (cert, key) = (dir.join("cert.pem"), dir.join("key.pem"));
    std::fs::write(&cert, &c.cert_pem).unwrap();
    std::fs::write(&key, &c.key_pem).unwrap();
    (cert, key)
}

fn app(port: u16) -> AppBuilder {
    KernwayApp::builder()
        .bind(&format!("127.0.0.1:{port}"))
        .workers(2)
        .max_inmemory_body(4096)
        .get("/hello", |_r: Request, _s: &RequestScope| async { Response::new(StatusCode::OK).body(b"Hello, TLS!".to_vec()) })
        .post("/upload", |r: Request, _s: &RequestScope| async move {
            // Spooled to disk: hash what arrived so corruption shows.
            let bytes = match r.body_spool.as_ref() {
                Some(s) => std::fs::read(&s.path).unwrap(),
                None => r.body.to_vec(),
            };
            Response::new(StatusCode::OK).body(format!("{} {}", bytes.len(), checksum(&bytes)).into_bytes())
        })
        .get("/file", |_r: Request, _s: &RequestScope| async move {
            let path = std::env::temp_dir().join(format!("kw-tls-file-{}", std::process::id()));
            Response::new(StatusCode::OK).file(&path, std::fs::metadata(&path).unwrap().len())
        })
        .get("/echo", |_r: Request, _s: &RequestScope| async {
            Response::new(StatusCode::SWITCHING_PROTOCOLS).upgrade(|mut up: Upgraded| {
                Box::pin(async move {
                    let mut buf = vec![0u8; 4096];
                    let mut pending = std::mem::take(&mut up.buffered);
                    loop {
                        if !pending.is_empty() {
                            if up.writer.write_all(&pending.to_ascii_uppercase()).await.is_err() {
                                return;
                            }
                            pending.clear();
                        }
                        match up.reader.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => pending.extend_from_slice(&buf[..n]),
                        }
                    }
                    up.writer.shutdown();
                })
            })
        })
}

fn checksum(b: &[u8]) -> u64 {
    b.iter().fold(0xcbf2_9ce4_8422_2325u64, |h, &x| (h ^ u64::from(x)).wrapping_mul(0x100_0000_01b3))
}

fn pattern(len: usize) -> Vec<u8> {
    (0..len as u32).map(|i| (i.wrapping_mul(7) % 253) as u8).collect()
}

/// Run `builder`, let `client` talk to it on `port`, stop it.
fn with_server(port: u16, builder: AppBuilder, client: impl FnOnce()) {
    let app = builder.build();
    let stop = app.shutdown_handle();
    let server = std::thread::spawn(move || app.run_until_shutdown());
    for _ in 0..200 {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    client();
    stop.trigger();
    server.join().unwrap().unwrap();
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

type Tls = StreamOwned<ClientConnection, TcpStream>;

fn dial(port: u16, ca_pem: &[u8]) -> Tls {
    let tcp = TcpStream::connect(("127.0.0.1", port)).unwrap();
    tcp.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let mut config = (*client_config(Some(ca_pem), CertCheck::Full).unwrap()).clone();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    let conn = ClientConnection::new(Arc::new(config), "localhost".try_into().unwrap()).unwrap();
    StreamOwned::new(conn, tcp)
}

/// One response: status line, and the body by its Content-Length.
fn response(tls: &mut Tls) -> (String, Vec<u8>) {
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        tls.read_exact(&mut byte).unwrap();
        head.push(byte[0]);
    }
    let head = String::from_utf8(head).unwrap();
    let len: usize = head
        .lines()
        .find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length:").map(|v| v.trim().parse().unwrap()))
        .unwrap_or(0);
    let mut body = vec![0u8; len];
    tls.read_exact(&mut body).unwrap();
    (head.lines().next().unwrap().to_string(), body)
}

#[test]
fn requests_keep_alive_uploads_and_downloads_pass_through_tls_intact() {
    let c = certs();
    let (cert, key) = write_pems(&c, "e2e");
    let file = pattern(3 << 20);
    std::fs::write(std::env::temp_dir().join(format!("kw-tls-file-{}", std::process::id())), &file).unwrap();
    let port = free_port();
    // Kernel TLS (KEP-0020): where this kernel can take the session, it
    // moves at the file and carries the rest; elsewhere rustls.
    let kernel = Config::builder().parse("server.tls.kernel = true").build();
    with_server(port, app(port).config(kernel).tls_files(&cert, &key), || {
        let mut tls = dial(port, &c.ca_pem);
        // Two requests on one session.
        for _ in 0..2 {
            tls.write_all(b"GET /hello HTTP/1.1\r\nHost: localhost\r\n\r\n").unwrap();
            let (status, body) = response(&mut tls);
            assert_eq!(status, "HTTP/1.1 200 OK");
            assert_eq!(body, b"Hello, TLS!");
        }
        assert_eq!(tls.conn.alpn_protocol(), Some(&b"http/1.1"[..]));
        // An upload past the in-memory limit: spooled through the buffered path.
        let up = pattern(2 << 20);
        tls.write_all(format!("POST /upload HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n", up.len()).as_bytes()).unwrap();
        tls.write_all(&up).unwrap();
        let (status, body) = response(&mut tls);
        assert_eq!(status, "HTTP/1.1 200 OK");
        assert_eq!(String::from_utf8(body).unwrap(), format!("{} {}", up.len(), checksum(&up)));
        // A file: by sendfile where the kernel carries the session
        // (KEP-0020), through user space otherwise; every byte arrives.
        tls.write_all(b"GET /file HTTP/1.1\r\nHost: localhost\r\n\r\n").unwrap();
        let (status, body) = response(&mut tls);
        assert_eq!(status, "HTTP/1.1 200 OK");
        assert!(body == file, "the download arrived corrupted ({} bytes)", body.len());
        // The connection goes on after the file — on the kernel's session
        // where it moved — and serves the file again.
        tls.write_all(b"GET /hello HTTP/1.1\r\nHost: localhost\r\n\r\n").unwrap();
        assert_eq!(response(&mut tls).1, b"Hello, TLS!");
        tls.write_all(b"GET /file HTTP/1.1\r\nHost: localhost\r\n\r\n").unwrap();
        let (status, body) = response(&mut tls);
        assert_eq!(status, "HTTP/1.1 200 OK");
        assert!(body == file, "the second download arrived corrupted ({} bytes)", body.len());
    });
    // Where CI loaded the kernel's tls module, the session above went to it.
    #[cfg(target_os = "linux")]
    if std::env::var_os("KW_EXPECT_KTLS").is_some() {
        assert!(kernway_tls::ktls::sessions_moved() > 0, "no session moved to the kernel");
    }
}

#[test]
fn an_upgraded_connection_keeps_speaking_tls() {
    let c = certs();
    let (cert, key) = write_pems(&c, "upgrade");
    let port = free_port();
    with_server(port, app(port).tls_files(&cert, &key), || {
        let mut tls = dial(port, &c.ca_pem);
        tls.write_all(b"GET /echo HTTP/1.1\r\nHost: localhost\r\nConnection: upgrade\r\nUpgrade: echo\r\n\r\n").unwrap();
        let (status, _) = response(&mut tls);
        assert!(status.starts_with("HTTP/1.1 101"), "{status}");
        for word in ["first", "second"] {
            tls.write_all(word.as_bytes()).unwrap();
            let mut got = vec![0u8; word.len()];
            tls.read_exact(&mut got).unwrap();
            assert_eq!(got, word.to_ascii_uppercase().as_bytes());
        }
    });
}

#[test]
fn configuration_turns_tls_on_and_unusable_files_stop_the_start() {
    let c = certs();
    let (cert, key) = write_pems(&c, "config");
    let port = free_port();
    let config = Config::builder().parse(&format!("server.tls.cert = {}\nserver.tls.key = {}", cert.display(), key.display())).build();
    with_server(port, app(port).config(config), || {
        let mut tls = dial(port, &c.ca_pem);
        tls.write_all(b"GET /hello HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").unwrap();
        assert_eq!(response(&mut tls).1, b"Hello, TLS!");
    });
    // A missing key file: the server refuses to start, naming it.
    let missing = cert.with_file_name("nope.pem");
    let err = app(free_port()).tls_files(&cert, &missing).build().run_until_shutdown().unwrap_err();
    assert!(err.to_string().contains("nope.pem"), "{err}");
    // A key that is not the certificate's.
    let other = certs();
    let (_, wrong_key) = write_pems(&other, "wrong");
    let err = app(free_port()).tls_files(&cert, &wrong_key).build().run_until_shutdown().unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{err}");
}

#[test]
fn a_silent_client_is_let_go_at_the_head_timeout_and_plaintext_is_refused() {
    let c = certs();
    let (cert, key) = write_pems(&c, "silent");
    let port = free_port();
    let limits = ServerLimits { head_timeout: Duration::from_millis(400), ..ServerLimits::default() };
    with_server(port, app(port).limits(limits).tls_files(&cert, &key), || {
        // Connected, never says hello.
        let mut silent = TcpStream::connect(("127.0.0.1", port)).unwrap();
        silent.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let started = Instant::now();
        let mut buf = [0u8; 16];
        let n = silent.read(&mut buf).unwrap_or(0);
        assert_eq!(n, 0, "closed without a word");
        assert!(started.elapsed() < Duration::from_secs(3), "took {:?}", started.elapsed());
        // Plain HTTP to the TLS port: no HTTP answer, the connection ends.
        let mut plain = TcpStream::connect(("127.0.0.1", port)).unwrap();
        plain.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        plain.write_all(b"GET /hello HTTP/1.1\r\nHost: localhost\r\n\r\n").unwrap();
        let mut got = Vec::new();
        let _ = plain.read_to_end(&mut got);
        assert!(!String::from_utf8_lossy(&got).contains("Hello"), "{got:?}");
        // And a real client is still served.
        let mut tls = dial(port, &c.ca_pem);
        tls.write_all(b"GET /hello HTTP/1.1\r\nHost: localhost\r\n\r\n").unwrap();
        assert_eq!(response(&mut tls).1, b"Hello, TLS!");
    });
}

/// A client offering `h2` by ALPN gets HTTP/2 over the TLS connection
/// (KEP-0019); one offering only `http/1.1` gets that, as above.
#[cfg(feature = "http2")]
#[test]
fn alpn_h2_speaks_http2_over_tls() {
    use kernway_h2::frame::{self, flag, kind, Head, PREFACE};
    let c = certs();
    let (cert, key) = write_pems(&c, "h2");
    let port = free_port();
    with_server(port, app(port).tls_files(&cert, &key), || {
        let tcp = TcpStream::connect(("127.0.0.1", port)).unwrap();
        tcp.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        let mut config = (*client_config(Some(&c.ca_pem), CertCheck::Full).unwrap()).clone();
        config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        let conn = ClientConnection::new(Arc::new(config), "localhost".try_into().unwrap()).unwrap();
        let mut tls = StreamOwned::new(conn, tcp);
        let mut out = PREFACE.to_vec();
        frame::write_settings(&mut out, &[]);
        let mut block = Vec::new();
        kernway_h2::hpack::Encoder::new().encode(
            [(&b":method"[..], &b"GET"[..]), (b":scheme", b"https"), (b":path", b"/hello"), (b":authority", b"localhost")],
            &mut block,
        );
        frame::write_headers(&mut out, 1, &block, true, 16_384);
        tls.write_all(&out).unwrap();
        tls.flush().unwrap();
        assert_eq!(tls.conn.alpn_protocol(), Some(&b"h2"[..]), "the server chose h2");
        let mut dec = kernway_h2::hpack::Decoder::new(4096);
        let (mut status, mut body) = (String::new(), Vec::new());
        loop {
            let mut h = [0u8; 9];
            tls.read_exact(&mut h).unwrap();
            let head = Head::parse(&h);
            let mut payload = vec![0u8; head.len as usize];
            tls.read_exact(&mut payload).unwrap();
            if head.stream != 1 {
                continue;
            }
            match head.kind {
                kind::HEADERS => dec
                    .decode(&payload, 1 << 16, |f| {
                        if f.name == b":status" {
                            status = String::from_utf8(f.value).unwrap();
                        }
                    })
                    .unwrap(),
                kind::DATA => body.extend_from_slice(&payload),
                _ => {}
            }
            if head.has(flag::END_STREAM) {
                break;
            }
        }
        assert_eq!((status.as_str(), body.as_slice()), ("200", &b"Hello, TLS!"[..]));
    });
}
