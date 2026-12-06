//! Large uploads over real sockets: a raw body spooled to one file, and a
//! `multipart/form-data` body split into parts as it arrives — every byte
//! where it belongs, whatever the client's write sizes, and no temp file left
//! behind when the request ends or breaks off.

use kernway_core::request::Request;
use kernway_core::response::Response;
use kernway_server::multipart::Multipart;
use kernway_server::{KernwayApp, RequestScope, StatusCode};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Bytes that look like a form boundary in many near-miss ways.
fn tricky(len: usize, seed: u8) -> Vec<u8> {
    let near = b"\r\n--BOUND\r\n--BOUNDAR\r\r\n--";
    (0..len)
        .map(|i| if (i / 7) % 13 == 0 { near[i % near.len()] } else { (i as u8).wrapping_mul(31).wrapping_add(seed) })
        .collect()
}

/// FNV-1a, to compare contents without echoing megabytes back.
fn digest(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |h, &b| (h ^ u64::from(b)).wrapping_mul(0x100_0000_01b3))
}

fn start(dir: PathBuf) -> u16 {
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    std::thread::spawn(move || {
        KernwayApp::builder()
            .bind(&format!("127.0.0.1:{port}"))
            .workers(1)
            .max_inmemory_body(1024)
            .file_chunk_size(8 * 1024)
            .upload_temp_dir(dir)
            .post("/up", |req: Request, _s: &RequestScope| {
                let reply = match &req.body_spool {
                    Some(s) => format!("spooled {} {}", s.len, digest(&std::fs::read(&s.path).unwrap())),
                    None => format!("memory {} {}", req.body.len(), digest(&req.body)),
                };
                async move { Response::new(StatusCode::OK).body(reply.into_bytes()) }
            })
            .post("/form", |req: Request, _s: &RequestScope| async move {
                let split = if req.form.is_present() { "split;" } else { "whole;" };
                let mut form = match Multipart::from_request(&req) {
                    Ok(form) => form,
                    Err(e) => return Response::new(StatusCode::BAD_REQUEST).body(e.to_string().into_bytes()),
                };
                let mut out = split.to_string();
                while let Some(part) = form.next().await.unwrap() {
                    let name = part.name().to_string();
                    if part.is_file() {
                        let file = part.file().await.unwrap();
                        let bytes = std::fs::read(file.path()).unwrap();
                        out += &format!("{name}:file:{}:{};", bytes.len(), digest(&bytes));
                    } else {
                        out += &format!("{name}:{};", part.text().unwrap());
                    }
                }
                Response::new(StatusCode::OK).body(out.into_bytes())
            })
            .get("/", |_req: Request, _s: &RequestScope| async { Response::new(StatusCode::OK).body(b"home".to_vec()) })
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

/// Write `raw` in pieces of `piece` bytes, then read until the server closes.
fn exchange(port: u16, raw: &[u8], piece: usize) -> String {
    let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    for p in raw.chunks(piece) {
        s.write_all(p).unwrap();
    }
    let mut out = Vec::new();
    let _ = s.read_to_end(&mut out);
    String::from_utf8_lossy(&out).into_owned()
}

fn spool_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("kw-upstream-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// No upload's own file is left: on Linux the server may keep a few files of
/// finished uploads for reuse (`kernway-pool-*`, owner-only, counted against
/// the spool budget, removed when it stops) — at most 16 of them.
fn holds_no_upload(dir: &Path) -> bool {
    for _ in 0..150 {
        let names: Vec<String> = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).collect();
        let pooled = names.iter().filter(|n| cfg!(target_os = "linux") && n.starts_with("kernway-pool-")).count();
        if pooled == names.len() && pooled <= 16 {
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    false
}

fn becomes_empty(dir: &Path) -> bool {
    for _ in 0..150 {
        if std::fs::read_dir(dir).unwrap().next().is_none() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    false
}

fn form(parts: &[(&str, Option<&str>, &[u8])]) -> Vec<u8> {
    let mut body = b"ignored preamble\r\n".to_vec();
    for (name, filename, data) in parts {
        body.extend_from_slice(b"--BOUNDARY\r\nContent-Disposition: form-data; name=\"");
        body.extend_from_slice(name.as_bytes());
        body.push(b'"');
        if let Some(f) = filename {
            body.extend_from_slice(format!("; filename=\"{f}\"\r\nContent-Type: application/octet-stream").as_bytes());
        }
        body.extend_from_slice(b"\r\n\r\n");
        body.extend_from_slice(data);
        body.extend_from_slice(b"\r\n");
    }
    body.extend_from_slice(b"--BOUNDARY--\r\nepilogue");
    body
}

fn request(path: &str, content_type: &str, body: &[u8], close: bool) -> Vec<u8> {
    let mut raw = format!(
        "POST {path} HTTP/1.1\r\nHost: x\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n{}\r\n",
        body.len(),
        if close { "Connection: close\r\n" } else { "" }
    )
    .into_bytes();
    raw.extend_from_slice(body);
    raw
}

#[test]
fn a_raw_upload_arrives_intact_at_every_size_and_write_pattern() {
    let dir = spool_dir("raw");
    let port = start(dir.clone());
    let chunk = 8 * 1024;
    // 3.5 MB spans several 1 MiB splice pipes on Linux.
    for len in [1025, chunk - 1, chunk, chunk + 1, 3 * chunk + 5, 300_000, 3_500_000] {
        let body = tricky(len, 3);
        for piece in [1 << 20, 1000, 8191] {
            let resp = exchange(port, &request("/up", "application/octet-stream", &body, true), piece);
            assert!(resp.ends_with(&format!("spooled {len} {}", digest(&body))), "len {len} piece {piece}: {resp}");
        }
    }
    assert!(holds_no_upload(&dir));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_large_form_is_split_on_arrival_and_the_next_request_still_served() {
    let dir = spool_dir("form");
    let port = start(dir.clone());
    let big = tricky(700_000, 1);
    let small = tricky(3000, 2);
    let body = form(&[("title", None, b"hello"), ("a", Some("a.bin"), &big), ("b", Some("b.bin"), &small), ("empty", Some("e"), b"")]);
    let expected = format!(
        "split;title:hello;a:file:{}:{};b:file:{}:{};empty:file:0:{};",
        big.len(),
        digest(&big),
        small.len(),
        digest(&small),
        digest(b"")
    );
    for piece in [1 << 20, 4096, 777] {
        let mut raw = request("/form", "multipart/form-data; boundary=BOUNDARY", &body, false);
        raw.extend_from_slice(b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
        let resp = exchange(port, &raw, piece);
        assert!(resp.contains(&expected), "piece {piece}: {resp}");
        assert!(resp.ends_with("home"), "the pipelined request after the form: {resp}");
    }
    assert!(becomes_empty(&dir), "{:?}", std::fs::read_dir(&dir).unwrap().collect::<Vec<_>>());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_broken_or_abandoned_form_leaves_no_temp_file() {
    let dir = spool_dir("broken");
    let port = start(dir.clone());
    // Ends inside a file part: refused, and the part's file removed.
    let mut body = form(&[("a", Some("a.bin"), &tricky(50_000, 4))]);
    body.truncate(40_000);
    let resp = exchange(port, &request("/form", "multipart/form-data; boundary=BOUNDARY", &body, true), 1 << 20);
    assert!(resp.starts_with("HTTP/1.1 400"), "{resp}");
    assert!(becomes_empty(&dir));
    // The client hangs up half-way through a file part.
    let body = form(&[("a", Some("a.bin"), &tricky(200_000, 5))]);
    let raw = request("/form", "multipart/form-data; boundary=BOUNDARY", &body, true);
    let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
    s.write_all(&raw[..100_000]).unwrap();
    std::thread::sleep(Duration::from_millis(150));
    drop(s);
    assert!(becomes_empty(&dir), "{:?}", std::fs::read_dir(&dir).unwrap().collect::<Vec<_>>());
    let _ = std::fs::remove_dir_all(&dir);
}
