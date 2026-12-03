//! Concurrent HTTP/1.1 keep-alive load generator for the framework comparison.
//!
//! Usage:
//!   load <host:port> <download|upload|multipart|json|plaintext> <concurrency> <secs> [payload_mib]
//!
//! Each worker holds one keep-alive connection and issues requests back-to-back for
//! the duration, so this measures a framework's steady-state throughput under N
//! concurrent connections — the regime where thread-per-core either pays off or does
//! not. Reports requests/s, MB/s (body bytes for download, sent bytes for upload),
//! and the latency of every request: p50 / p99 / p999 / max.
//!
//! The latency is closed-loop (a worker sends its next request only after the
//! previous reply), so a stall delays the requests that would have queued behind
//! it rather than counting against them: the tail is a lower bound — comparable
//! between servers, not an absolute SLO figure.

use std::io::{BufReader, Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const MIB: usize = 1024 * 1024;

/// A connection, plain or TLS (`TLS=1`).
trait Rw: Read + Write + Send {}
impl<T: Read + Write + Send> Rw for T {}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 5 {
        eprintln!("usage: load <host:port> <download|upload|multipart|json|plaintext> <concurrency> <secs> [payload_mib]");
        std::process::exit(2);
    }
    let addr = args[1].clone();
    let mode = args[2].clone();
    let concurrency: usize = args[3].parse().expect("concurrency");
    let secs: u64 = args[4].parse().expect("secs");
    let payload_mib: usize = args.get(5).and_then(|s| s.parse().ok()).unwrap_or(8);

    // Build the request bytes once, shared across workers.
    let request: Arc<Vec<u8>> = Arc::new(build_request(&mode, payload_mib));
    // For upload/multipart the "transferred" bytes are what we send; for download,
    // what we receive (filled in per response).
    let sent_per_req = if mode == "download" { 0 } else { request.len() as u64 };

    let stop = Arc::new(AtomicBool::new(false));
    let total_reqs = Arc::new(AtomicU64::new(0));
    let total_bytes = Arc::new(AtomicU64::new(0));
    let errors = Arc::new(AtomicU64::new(0));
    let reconnects = Arc::new(AtomicU64::new(0));
    let latencies: Arc<std::sync::Mutex<Vec<u64>>> = Arc::default();
    // Requests each connection completed: a fair server gives every connection
    // about the same share; a skew means some connections were starved.
    let per_conn: Arc<std::sync::Mutex<Vec<u64>>> = Arc::default();

    // TLS=1: speak HTTPS (no certificate check — the bench's own self-signed one).
    let tls = (std::env::var("TLS").as_deref() == Ok("1")).then(|| kernway_tls::client_config(None, kernway_tls::CertCheck::None).expect("tls config"));

    let start = Instant::now();
    let mut handles = Vec::new();
    for _ in 0..concurrency {
        let addr = addr.clone();
        let request = Arc::clone(&request);
        let stop = Arc::clone(&stop);
        let total_reqs = Arc::clone(&total_reqs);
        let total_bytes = Arc::clone(&total_bytes);
        let errors = Arc::clone(&errors);
        let latencies = Arc::clone(&latencies);
        let reconnects = Arc::clone(&reconnects);
        let per_conn = Arc::clone(&per_conn);
        let download = mode == "download";
        let tls = tls.clone();
        handles.push(std::thread::spawn(move || {
            let connect = || -> Option<BufReader<Box<dyn Rw>>> {
                let stream = TcpStream::connect(&addr).ok()?;
                stream.set_nodelay(true).ok();
                let conn: Box<dyn Rw> = match &tls {
                    Some(config) => {
                        let tls = rustls::ClientConnection::new(config.clone(), "localhost".try_into().ok()?).ok()?;
                        Box::new(rustls::StreamOwned::new(tls, stream))
                    }
                    None => Box::new(stream),
                };
                Some(BufReader::with_capacity(64 * 1024, conn))
            };
            let Some(mut reader) = connect() else {
                errors.fetch_add(1, Ordering::Relaxed);
                return;
            };
            let mut reqs = 0u64;
            let mut bytes = 0u64;
            let mut lat: Vec<u64> = Vec::with_capacity(1 << 20);
            while !stop.load(Ordering::Relaxed) {
                let sent_at = Instant::now();
                if reader.get_mut().write_all(&request).and_then(|()| reader.get_mut().flush()).is_err() {
                    errors.fetch_add(1, Ordering::Relaxed);
                    break;
                }
                match read_response(&mut reader) {
                    Ok((body_len, close)) => {
                        lat.push(sent_at.elapsed().as_nanos() as u64);
                        reqs += 1;
                        bytes += if download { body_len as u64 } else { sent_per_req };
                        if close {
                            // The server capped this connection (Kernway and nginx
                            // close after 1000 requests by default): open another, as
                            // a real client does. Counted in throughput, not latency.
                            reconnects.fetch_add(1, Ordering::Relaxed);
                            let Some(next) = connect() else {
                                errors.fetch_add(1, Ordering::Relaxed);
                                break;
                            };
                            reader = next;
                        }
                    }
                    Err(_) => {
                        errors.fetch_add(1, Ordering::Relaxed);
                        break;
                    }
                }
            }
            per_conn.lock().unwrap().push(reqs);
            total_reqs.fetch_add(reqs, Ordering::Relaxed);
            total_bytes.fetch_add(bytes, Ordering::Relaxed);
            latencies.lock().unwrap().extend_from_slice(&lat);
        }));
    }

    std::thread::sleep(Duration::from_secs(secs));
    stop.store(true, Ordering::Relaxed);
    for h in handles {
        h.join().ok();
    }
    let elapsed = start.elapsed().as_secs_f64();

    let reqs = total_reqs.load(Ordering::Relaxed);
    let bytes = total_bytes.load(Ordering::Relaxed);
    let errs = errors.load(Ordering::Relaxed);
    let rps = reqs as f64 / elapsed;
    let mbps = (bytes as f64 / MIB as f64) / elapsed;
    let mut lat = std::mem::take(&mut *latencies.lock().unwrap());
    lat.sort_unstable();
    let pct = |p: f64| -> f64 {
        if lat.is_empty() {
            return 0.0;
        }
        let i = ((lat.len() as f64 * p).ceil() as usize).clamp(1, lat.len()) - 1;
        lat[i] as f64 / 1000.0 // µs
    };
    let (p50, p99, p999) = (pct(0.50), pct(0.99), pct(0.999));
    let max = lat.last().map_or(0.0, |&n| n as f64 / 1000.0);
    let mut shares = std::mem::take(&mut *per_conn.lock().unwrap());
    shares.sort_unstable();
    let share = |p: f64| shares.get(((shares.len().saturating_sub(1)) as f64 * p) as usize).copied().unwrap_or(0);
    let (conn_min, conn_med, conn_max) = (share(0.0), share(0.5), share(1.0));
    if std::env::var_os("LOAD_SHARES").is_some() {
        eprintln!("shares: {shares:?}");
    }

    // One machine-readable line the orchestration parses.
    println!(
        "RESULT mode={mode} conc={concurrency} secs={secs} payload_mib={payload_mib} reqs={reqs} rps={rps:.0} mbps={mbps:.1} errors={errs} reconnects={} p50_us={p50:.0} p99_us={p99:.0} p999_us={p999:.0} max_us={max:.0} conn_reqs={conn_min}/{conn_med}/{conn_max}",
        reconnects.load(Ordering::Relaxed)
    );
}

/// Build the full request bytes for a mode (payload baked in for upload/multipart).
fn build_request(mode: &str, payload_mib: usize) -> Vec<u8> {
    match mode {
        "download" => b"GET /download HTTP/1.1\r\nHost: x\r\n\r\n".to_vec(),
        "upload" => {
            let payload = vec![b'x'; payload_mib * MIB];
            let mut r = format!(
                "POST /upload HTTP/1.1\r\nHost: x\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\n\r\n",
                payload.len()
            )
            .into_bytes();
            r.extend_from_slice(&payload);
            r
        }
        "multipart" => {
            let boundary = "----kwbench";
            let file = vec![b'x'; payload_mib * MIB];
            let mut body = Vec::new();
            body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
            body.extend_from_slice(
                b"Content-Disposition: form-data; name=\"file\"; filename=\"blob.bin\"\r\n",
            );
            body.extend_from_slice(b"Content-Type: application/octet-stream\r\n\r\n");
            body.extend_from_slice(&file);
            body.extend_from_slice(b"\r\n");
            body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
            let mut r = format!(
                "POST /multipart HTTP/1.1\r\nHost: x\r\nContent-Type: multipart/form-data; boundary={boundary}\r\nContent-Length: {}\r\n\r\n",
                body.len()
            )
            .into_bytes();
            r.extend_from_slice(&body);
            r
        }
        "json" => {
            let body = br#"{"id":4217,"customer":"Ada Lovelace","email":"ada@example.com","items":[{"sku":"KB-101","qty":2,"price":19.5},{"sku":"KB-204","qty":1,"price":120.0},{"sku":"KB-318","qty":5,"price":3.25}],"express":true}"#;
            let mut r = format!(
                "POST /json HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
                body.len()
            )
            .into_bytes();
            r.extend_from_slice(body);
            r
        }
        "plaintext" => b"GET /plaintext HTTP/1.1\r\nHost: x\r\n\r\n".to_vec(),
        other => {
            eprintln!("unknown mode: {other}");
            std::process::exit(2);
        }
    }
}

/// Read one HTTP/1.1 response on a keep-alive connection, returning the body length
/// and whether the server announced `connection: close`.
/// Assumes a `Content-Length` (all three servers send one for these routes).
fn read_response<R: Read>(reader: &mut BufReader<R>) -> std::io::Result<(usize, bool)> {
    use std::io::BufRead;
    let mut content_length: Option<usize> = None;
    let mut close = false;
    let mut status_ok = false;
    let mut line = String::new();
    // Status line + headers.
    loop {
        line.clear();
        let n = reader.read_line(&mut line)?;
        if n == 0 {
            return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "eof in head"));
        }
        if line == "\r\n" || line == "\n" {
            break; // end of headers
        }
        if line.starts_with("HTTP/") {
            status_ok = line.contains(" 200") || line.contains(" 201") || line.contains(" 204");
        } else if let Some((k, v)) = line.split_once(':') {
            if k.trim().eq_ignore_ascii_case("content-length") {
                content_length = v.trim().parse().ok();
            } else if k.trim().eq_ignore_ascii_case("connection") {
                close = v.trim().eq_ignore_ascii_case("close");
            }
        }
    }
    if !status_ok {
        return Err(std::io::Error::new(std::io::ErrorKind::Other, format!("bad status: {line:?}")));
    }
    // Consume exactly the body so the connection is ready for the next request.
    let len = content_length.unwrap_or(0);
    let mut remaining = len;
    let mut buf = [0u8; 64 * 1024];
    while remaining > 0 {
        let want = remaining.min(buf.len());
        let got = reader.read(&mut buf[..want])?;
        if got == 0 {
            return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "eof in body"));
        }
        remaining -= got;
    }
    Ok((len, close))
}
