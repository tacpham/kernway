//! `Expect: 100-continue` (RFC 9110 §10.1.1), seen from a real socket.
//!
//! curl and most HTTP SDKs send `Expect: 100-continue` before a large upload
//! and hold the body back until the server answers. A server that never says
//! `100 Continue` costs every such upload a client-side timeout (curl: 1 s) —
//! or hangs a client that waits for good. These tests play that client byte by
//! byte: the head goes first, and the body only after the interim response.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::{Duration, Instant};

use kernway_core::request::Request;
use kernway_core::response::Response;
use kernway_server::{KernwayApp, RequestScope, StatusCode};

const CEILING: u64 = 1024 * 1024;

fn start() -> u16 {
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    std::thread::spawn(move || {
        KernwayApp::builder()
            .bind(&format!("127.0.0.1:{port}"))
            .workers(1)
            .max_inmemory_body(16 * 1024)
            .max_upload_size(CEILING)
            .post("/echo", |req: Request, _s: &RequestScope| {
                let n = req.body_spool.as_ref().map_or(req.body.len() as u64, |s| s.len);
                async move { Response::new(StatusCode::OK).body(format!("got {n}").into_bytes()) }
            })
            .build()
            .run_until_shutdown()
            .unwrap();
    });
    for _ in 0..200 {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            return port;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("the server did not start");
}

fn connect(port: u16) -> TcpStream {
    let s = TcpStream::connect(("127.0.0.1", port)).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    s
}

/// Read until `needle` appears (or the peer closes / the timeout passes).
fn read_until(s: &mut TcpStream, needle: &str) -> String {
    let mut out = Vec::new();
    let mut b = [0u8; 4096];
    while !String::from_utf8_lossy(&out).contains(needle) {
        match s.read(&mut b) {
            Ok(0) | Err(_) => break,
            Ok(n) => out.extend_from_slice(&b[..n]),
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// What arrives within `wait` without sending anything more.
fn read_for(s: &mut TcpStream, wait: Duration) -> String {
    s.set_read_timeout(Some(wait)).unwrap();
    let mut b = [0u8; 4096];
    let got = match s.read(&mut b) {
        Ok(n) => String::from_utf8_lossy(&b[..n]).into_owned(),
        Err(_) => String::new(),
    };
    s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    got
}

#[test]
fn the_body_is_invited_and_then_served_small_and_spooled() {
    let port = start();
    for size in [100usize, 200 * 1024] {
        let mut s = connect(port);
        let started = Instant::now();
        write!(s, "POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: {size}\r\nExpect: 100-continue\r\n\r\n").unwrap();
        let interim = read_until(&mut s, "\r\n\r\n");
        assert_eq!(interim, "HTTP/1.1 100 Continue\r\n\r\n", "size {size}: the invitation, alone");
        assert!(started.elapsed() < Duration::from_millis(500), "invited at once, not after a client timeout");
        s.write_all(&vec![b'x'; size]).unwrap();
        let resp = read_until(&mut s, &format!("got {size}"));
        assert!(resp.starts_with("HTTP/1.1 200"), "size {size}: {resp}");
        assert!(resp.ends_with(&format!("got {size}")), "size {size}: {resp}");
    }
}

#[test]
fn a_chunked_body_is_invited_too() {
    let port = start();
    let mut s = connect(port);
    s.write_all(b"POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\nExpect: 100-continue\r\n\r\n").unwrap();
    assert_eq!(read_until(&mut s, "\r\n\r\n"), "HTTP/1.1 100 Continue\r\n\r\n");
    s.write_all(b"5\r\nhello\r\n0\r\n\r\n").unwrap();
    let resp = read_until(&mut s, "got 5");
    assert!(resp.starts_with("HTTP/1.1 200") && resp.ends_with("got 5"), "{resp}");
}

#[test]
fn an_upload_over_the_ceiling_is_refused_without_an_invitation() {
    let port = start();
    let mut s = connect(port);
    write!(s, "POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\nExpect: 100-continue\r\n\r\n", CEILING + 1).unwrap();
    let resp = read_until(&mut s, "\r\n\r\n");
    assert!(resp.starts_with("HTTP/1.1 413"), "413 instead of 100, so no body is sent: {resp}");
    assert!(!resp.contains("100 Continue"), "{resp}");
}

#[test]
fn an_unknown_expectation_is_417_and_case_does_not_matter() {
    let port = start();
    let mut s = connect(port);
    s.write_all(b"POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 3\r\nExpect: teapot\r\n\r\nabc").unwrap();
    assert!(read_until(&mut s, "\r\n\r\n").starts_with("HTTP/1.1 417"));

    let mut s = connect(port);
    s.write_all(b"POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 3\r\nExpect: 100-Continue\r\n\r\n").unwrap();
    assert_eq!(read_until(&mut s, "\r\n\r\n"), "HTTP/1.1 100 Continue\r\n\r\n");
}

#[test]
fn no_invitation_when_it_would_be_wrong_or_useless() {
    let port = start();

    // HTTP/1.0 cannot understand a 1xx: the server ignores its Expect.
    let mut s = connect(port);
    s.write_all(b"POST /echo HTTP/1.0\r\nContent-Length: 3\r\nExpect: 100-continue\r\n\r\n").unwrap();
    assert_eq!(read_for(&mut s, Duration::from_millis(300)), "", "nothing until the body comes");
    s.write_all(b"abc").unwrap();
    let resp = read_until(&mut s, "got 3");
    assert!(resp.starts_with("HTTP/1.0 200") || resp.starts_with("HTTP/1.1 200"), "{resp}");
    assert!(!resp.contains("100 Continue"), "{resp}");

    // The body is already on its way with the head: answer it, no interim.
    let mut s = connect(port);
    s.write_all(b"POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 3\r\nExpect: 100-continue\r\n\r\nabc").unwrap();
    let resp = read_until(&mut s, "got 3");
    assert!(resp.starts_with("HTTP/1.1 200") && !resp.contains("100 Continue"), "{resp}");

    // No body at all: nothing to invite.
    let mut s = connect(port);
    s.write_all(b"POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\nExpect: 100-continue\r\n\r\n").unwrap();
    let resp = read_until(&mut s, "got 0");
    assert!(resp.starts_with("HTTP/1.1 200") && !resp.contains("100 Continue"), "{resp}");
}
