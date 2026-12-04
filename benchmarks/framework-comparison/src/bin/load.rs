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
//! The driver is a tokio runtime with one worker per core it may use, one task
//! per connection. It used to be one OS thread per connection with blocking
//! I/O: 64 threads on the driver's 2 vCPUs spent their time switching, capped
//! near 65-70k requests/s per core, and on a fast runner (Xeon 8573C, Dec
//! 2026) all three servers measured the same ~137k — the driver's ceiling,
//! not theirs.
//!
//! The latency is closed-loop (a worker sends its next request only after the
//! previous reply), so a stall delays the requests that would have queued behind
//! it rather than counting against them: the tail is a lower bound — comparable
//! between servers, not an absolute SLO figure.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

const MIB: usize = 1024 * 1024;

/// A connection, plain or TLS (`TLS=1`).
trait Io: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Io for T {}

/// What one connection's task did.
#[derive(Default)]
struct Tally {
    reqs: u64,
    bytes: u64,
    errors: u64,
    reconnects: u64,
    lat: Vec<u64>,
}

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

    // Build the request bytes once, shared across connections.
    let request: Arc<Vec<u8>> = Arc::new(build_request(&mode, payload_mib));
    // For upload/multipart the "transferred" bytes are what we send; for download,
    // what we receive (filled in per response).
    let sent_per_req = if mode == "download" { 0 } else { request.len() as u64 };
    let download = mode == "download";

    // TLS=1: speak HTTPS (no certificate check — the bench's own self-signed one).
    let tls = (std::env::var("TLS").as_deref() == Ok("1"))
        .then(|| tokio_rustls::TlsConnector::from(kernway_tls::client_config(None, kernway_tls::CertCheck::None).expect("tls config")));

    // One worker per core this process may run on (taskset narrows it).
    let workers = std::thread::available_parallelism().map_or(1, |n| n.get());
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(workers).enable_all().build().expect("runtime");
    let stop = Arc::new(AtomicBool::new(false));
    let start = Instant::now();

    let tallies: Vec<Tally> = rt.block_on(async {
        let mut tasks = Vec::with_capacity(concurrency);
        for _ in 0..concurrency {
            let (addr, request, stop, tls) = (addr.clone(), Arc::clone(&request), Arc::clone(&stop), tls.clone());
            tasks.push(tokio::spawn(async move {
                let connect = || async {
                    let tcp = tokio::net::TcpStream::connect(&addr).await.ok()?;
                    tcp.set_nodelay(true).ok();
                    let io: Box<dyn Io> = match &tls {
                        Some(c) => Box::new(c.connect("localhost".try_into().ok()?, tcp).await.ok()?),
                        None => Box::new(tcp),
                    };
                    Some(io)
                };
                let mut t = Tally { lat: Vec::with_capacity(1 << 20), ..Tally::default() };
                let Some(mut io) = connect().await else {
                    t.errors += 1;
                    return t;
                };
                let mut rd = Reader::new();
                while !stop.load(Ordering::Relaxed) {
                    let sent_at = Instant::now();
                    let sent = match io.write_all(&request).await {
                        Ok(()) => io.flush().await,
                        Err(e) => Err(e),
                    };
                    if let Err(e) = sent {
                        eprintln!("load: request write failed after {:?} ({} done on this connection): {e}", start.elapsed(), t.reqs);
                        t.errors += 1;
                        break;
                    }
                    match rd.response(&mut io).await {
                        Ok((body_len, close)) => {
                            t.lat.push(sent_at.elapsed().as_nanos() as u64);
                            t.reqs += 1;
                            t.bytes += if download { body_len as u64 } else { sent_per_req };
                            if close {
                                // The server capped this connection: open another, as
                                // a real client does. Counted in throughput, not latency.
                                t.reconnects += 1;
                                rd = Reader::new();
                                match connect().await {
                                    Some(next) => io = next,
                                    None => {
                                        t.errors += 1;
                                        break;
                                    }
                                }
                            }
                        }
                        Err(e) => {
                            eprintln!("load: response failed after {:?} ({} done on this connection, sent {:?} ago): {e}", start.elapsed(), t.reqs, sent_at.elapsed());
                            t.errors += 1;
                            break;
                        }
                    }
                }
                t
            }));
        }
        tokio::time::sleep(Duration::from_secs(secs)).await;
        stop.store(true, Ordering::Relaxed);
        let mut out = Vec::with_capacity(tasks.len());
        for task in tasks {
            out.push(task.await.unwrap_or_default());
        }
        out
    });
    let elapsed = start.elapsed().as_secs_f64();

    let reqs: u64 = tallies.iter().map(|t| t.reqs).sum();
    let bytes: u64 = tallies.iter().map(|t| t.bytes).sum();
    let errs: u64 = tallies.iter().map(|t| t.errors).sum();
    let reconnects: u64 = tallies.iter().map(|t| t.reconnects).sum();
    let rps = reqs as f64 / elapsed;
    let mbps = (bytes as f64 / MIB as f64) / elapsed;
    let mut lat: Vec<u64> = tallies.iter().flat_map(|t| t.lat.iter().copied()).collect();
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
    // Requests each connection completed: a fair server gives every connection
    // about the same share; a skew means some connections were starved.
    let mut shares: Vec<u64> = tallies.iter().map(|t| t.reqs).collect();
    shares.sort_unstable();
    let share = |p: f64| shares.get(((shares.len().saturating_sub(1)) as f64 * p) as usize).copied().unwrap_or(0);
    let (conn_min, conn_med, conn_max) = (share(0.0), share(0.5), share(1.0));
    if std::env::var_os("LOAD_SHARES").is_some() {
        eprintln!("shares: {shares:?}");
    }

    // One machine-readable line the orchestration parses.
    println!(
        "RESULT mode={mode} conc={concurrency} secs={secs} payload_mib={payload_mib} reqs={reqs} rps={rps:.0} mbps={mbps:.1} errors={errs} reconnects={reconnects} p50_us={p50:.0} p99_us={p99:.0} p999_us={p999:.0} max_us={max:.0} conn_reqs={conn_min}/{conn_med}/{conn_max}"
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

/// Reads responses off one keep-alive connection: one buffer, reused.
struct Reader {
    buf: Vec<u8>,
    /// `buf[off..len]` is read but not yet consumed.
    off: usize,
    len: usize,
}

impl Reader {
    fn new() -> Self {
        Self { buf: vec![0; 64 * 1024], off: 0, len: 0 }
    }

    async fn fill<R: AsyncRead + Unpin + ?Sized>(&mut self, io: &mut R) -> std::io::Result<()> {
        if self.off > 0 {
            self.buf.copy_within(self.off..self.len, 0);
            self.len -= self.off;
            self.off = 0;
        }
        if self.len == self.buf.len() {
            self.buf.resize(self.buf.len() * 2, 0);
        }
        let n = io.read(&mut self.buf[self.len..]).await?;
        if n == 0 {
            return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "eof"));
        }
        self.len += n;
        Ok(())
    }

    /// One HTTP/1.1 response: its body length and whether the server announced
    /// `connection: close`. Assumes a `Content-Length` (all three servers send
    /// one for these routes).
    async fn response<R: AsyncRead + Unpin + ?Sized>(&mut self, io: &mut R) -> std::io::Result<(usize, bool)> {
        let head_end = loop {
            if let Some(i) = self.buf[self.off..self.len].windows(4).position(|w| w == b"\r\n\r\n") {
                break self.off + i + 4;
            }
            self.fill(io).await?;
        };
        let head = &self.buf[self.off..head_end];
        let status_ok = head.starts_with(b"HTTP/1.1 2") || head.starts_with(b"HTTP/1.0 2");
        if !status_ok {
            let line = String::from_utf8_lossy(&head[..head.len().min(64)]).into_owned();
            return Err(std::io::Error::other(format!("bad status: {line:?}")));
        }
        let (mut content_length, mut close) = (0usize, false);
        for line in head.split(|&b| b == b'\n').skip(1) {
            let Some(colon) = line.iter().position(|&b| b == b':') else { continue };
            let (k, v) = (&line[..colon], std::str::from_utf8(&line[colon + 1..]).unwrap_or("").trim());
            if k.eq_ignore_ascii_case(b"content-length") {
                content_length = v.parse().unwrap_or(0);
            } else if k.eq_ignore_ascii_case(b"connection") {
                close = v.eq_ignore_ascii_case("close");
            }
        }
        self.off = head_end;
        // Consume exactly the body so the connection is ready for the next request.
        let mut remaining = content_length;
        loop {
            let have = (self.len - self.off).min(remaining);
            self.off += have;
            remaining -= have;
            if remaining == 0 {
                return Ok((content_length, close));
            }
            self.off = 0;
            self.len = 0;
            self.fill(io).await?;
        }
    }
}
