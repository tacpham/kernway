//! Soak test: hours of mixed, partly hostile traffic against a running server,
//! and the server's resources sampled between rounds — a leak shows as a trend.
//!
//! Usage:
//!   soak <host:port> <server-pid> <secs> [conns] [spool-dir]
//!
//! Each connection loops over random requests on one kept-alive socket:
//! plaintext, JSON, a 1 MiB upload, a download, a 1 MiB multipart form,
//! pipelined pairs, `Expect: 100-continue`. Some are abandoned on purpose —
//! the socket closed mid-body, mid-download, mid-head — the cases where a
//! server forgets a temp file, a pipe, a pool job or a buffer.
//!
//! Every `ROUND` seconds the traffic pauses, the server gets a moment to
//! finish what the aborted connections left, and its resident memory, open
//! file descriptors, threads and leftover spool files are sampled (Linux,
//! from `/proc`). It fails (exit 1) if a request that should have succeeded
//! did not, or if after the first round (warm-up: allocator pools, pipe
//! reuse, buffers grown to their working size) descriptors or spool files
//! are not back to that level, or memory grew past a bound.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const MIB: usize = 1024 * 1024;
/// Seconds of traffic between two samples.
const ROUND: u64 = 20;

#[derive(Default)]
struct Counts {
    ok: AtomicU64,
    aborted: AtomicU64,
    failed: AtomicU64,
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 4 {
        eprintln!("usage: soak <host:port> <server-pid> <secs> [conns] [spool-dir]");
        std::process::exit(2);
    }
    let addr = args[1].clone();
    let pid: u32 = args[2].parse().expect("pid");
    let secs: u64 = args[3].parse().expect("secs");
    let conns: usize = args.get(4).and_then(|s| s.parse().ok()).unwrap_or(32);
    let spool_dir = args.get(5).cloned();

    let counts = Arc::new(Counts::default());
    let started = Instant::now();
    let rounds = secs.div_ceil(ROUND).max(2);
    let mut samples: Vec<Sample> = Vec::new();
    for round in 0..rounds {
        let stop = Arc::new(AtomicBool::new(false));
        let workers: Vec<_> = (0..conns)
            .map(|i| {
                let (addr, stop, counts) = (addr.clone(), Arc::clone(&stop), Arc::clone(&counts));
                let seed = 0x9E37_79B9_7F4A_7C15u64 ^ ((round << 32) + i as u64 + 1);
                std::thread::spawn(move || worker(&addr, &stop, &counts, seed))
            })
            .collect();
        std::thread::sleep(Duration::from_secs(ROUND));
        stop.store(true, Ordering::SeqCst);
        for w in workers {
            w.join().ok();
        }
        // Aborted connections are noticed by the server at its next read:
        // give it time to close them and their spool files.
        std::thread::sleep(Duration::from_secs(2));
        let s = Sample::take(pid, spool_dir.as_deref());
        println!(
            "round {round:>3} t={:>5}s ok={} aborted={} failed={} rss_mib={:.1} fds={} threads={} spool_files={} pooled_files={}",
            started.elapsed().as_secs(),
            counts.ok.load(Ordering::Relaxed),
            counts.aborted.load(Ordering::Relaxed),
            counts.failed.load(Ordering::Relaxed),
            s.rss_kib as f64 / 1024.0,
            s.fds,
            s.threads,
            s.spool_files,
            s.pooled_files,
        );
        samples.push(s);
    }

    let mut problems = Vec::new();
    let failed = counts.failed.load(Ordering::Relaxed);
    if failed > 0 {
        problems.push(format!("{failed} requests that should have succeeded failed"));
    }
    if counts.ok.load(Ordering::Relaxed) == 0 {
        problems.push("no request succeeded".into());
    }
    let warm = &samples[0];
    let last = samples.last().unwrap();
    // Slack: a connection the server is still closing, the splice pipes each
    // shard keeps for reuse (up to 8 pairs, 32 descriptors a shard), and the
    // spool files the server keeps open for reuse (up to 16 in all).
    let slack = 4 + 16 + 32 * std::env::var("SOAK_SHARDS").ok().and_then(|v| v.parse().ok()).unwrap_or(4);
    if last.fds > warm.fds.max(samples[1].fds) + slack {
        problems.push(format!("descriptors grew: {} after warm-up, {} at the end", warm.fds, last.fds));
    }
    if last.spool_files > warm.spool_files {
        problems.push(format!("spool files left behind: {} after warm-up, {} at the end", warm.spool_files, last.spool_files));
    }
    // Files of finished uploads the server keeps to overwrite (Linux): a
    // bounded set, not a leak — but never past its bound.
    if let Some(most) = samples.iter().map(|s| s.pooled_files).max().filter(|&n| n > POOL_MAX) {
        problems.push(format!("spool files kept for reuse past their bound: {most} > {POOL_MAX}"));
    }
    if last.threads > warm.threads + 2 {
        problems.push(format!("threads grew: {} after warm-up, {} at the end", warm.threads, last.threads));
    }
    // Memory: the allocator keeps what it got and the working set moves a
    // little with the mix, so allow a margin — a leak in a path this test
    // drives thousands of times a round still crosses it within a few rounds.
    let peak_early = samples.iter().take(2).map(|s| s.rss_kib).max().unwrap_or(0);
    let bound = peak_early + peak_early / 4 + 32 * 1024;
    if last.rss_kib > bound {
        problems.push(format!("memory grew: {} KiB early, {} KiB at the end (bound {bound})", peak_early, last.rss_kib));
    }
    if problems.is_empty() {
        println!("SOAK OK");
    } else {
        for p in &problems {
            println!("SOAK FAIL: {p}");
        }
        std::process::exit(1);
    }
}

struct Sample {
    rss_kib: u64,
    fds: usize,
    threads: u64,
    /// Files of uploads still in flight, or left behind.
    spool_files: usize,
    /// Files the server keeps for the next uploads to overwrite.
    pooled_files: usize,
}

/// The most spool files Kernway keeps for reuse (`conn::spool_pool::MAX_FILES`).
const POOL_MAX: usize = 16;

impl Sample {
    fn take(pid: u32, spool_dir: Option<&str>) -> Self {
        let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap_or_default();
        let field = |name: &str| {
            status
                .lines()
                .find_map(|l| l.strip_prefix(name))
                .and_then(|v| v.split_whitespace().next())
                .and_then(|v| v.parse().ok())
                .unwrap_or(0)
        };
        let fds = std::fs::read_dir(format!("/proc/{pid}/fd")).map_or(0, Iterator::count);
        let names: Vec<String> = spool_dir
            .and_then(|d| std::fs::read_dir(d).ok())
            .map(|dir| dir.flatten().map(|e| e.file_name().to_string_lossy().into_owned()).collect())
            .unwrap_or_default();
        let pooled_files = names.iter().filter(|n| n.starts_with("kernway-pool-")).count();
        Self { rss_kib: field("VmRSS:"), fds, threads: field("Threads:"), spool_files: names.len() - pooled_files, pooled_files }
    }
}

/// xorshift64*: reproducible per connection and round.
struct Rng(u64);
impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) % n
    }
}

struct Conn {
    w: TcpStream,
    r: BufReader<TcpStream>,
    /// Requests answered on this connection so far.
    served: u64,
}

fn connect(addr: &str) -> Option<Conn> {
    let s = TcpStream::connect(addr).ok()?;
    s.set_nodelay(true).ok();
    s.set_read_timeout(Some(Duration::from_secs(30))).ok();
    Some(Conn { w: s.try_clone().ok()?, r: BufReader::new(s), served: 0 })
}

fn worker(addr: &str, stop: &AtomicBool, counts: &Counts, seed: u64) {
    let mut rng = Rng(seed);
    let upload = request("POST", "/upload", "application/octet-stream", &vec![b'u'; MIB]);
    let form = multipart(MIB);
    let json = request(
        "POST",
        "/json",
        "application/json",
        br#"{"id":1,"customer":"Soak","email":"s@example.com","items":[{"sku":"A","qty":1,"price":1.5}],"express":false}"#,
    );
    let mut conn = None;
    while !stop.load(Ordering::Relaxed) {
        let c = match conn.take() {
            Some(c) => c,
            None => match connect(addr) {
                Some(c) => c,
                None => {
                    counts.failed.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(Duration::from_millis(100));
                    continue;
                }
            },
        };
        let pick = rng.below(100);
        let served = c.served;
        let outcome = match pick {
            0..=29 => exchange(c, b"GET /plaintext HTTP/1.1\r\nHost: s\r\n\r\n", 1),
            30..=44 => exchange(c, &json, 1),
            45..=59 => exchange(c, &upload, 1),
            60..=69 => exchange(c, b"GET /download HTTP/1.1\r\nHost: s\r\n\r\n", 1),
            70..=79 => exchange(c, &form, 1),
            80..=84 => {
                let mut two = b"GET /plaintext HTTP/1.1\r\nHost: s\r\n\r\n".to_vec();
                two.extend_from_slice(&json);
                exchange(c, &two, 2)
            }
            85..=87 => expect_continue(c, &upload),
            // The hostile ones: the connection is dropped, nothing expected.
            88..=91 => abandon(c, &upload[..upload.len() / 2]),
            92..=94 => abandon(c, &form[..form.len() / 3]),
            95..=97 => abandon_download(c),
            _ => abandon(c, b"GET /plaintext HTTP/1.1\r\nHost: "),
        };
        match outcome {
            Outcome::Ok(c) => {
                counts.ok.fetch_add(1, Ordering::Relaxed);
                conn = c;
            }
            Outcome::Aborted => {
                counts.aborted.fetch_add(1, Ordering::Relaxed);
            }
            Outcome::Failed(why) => {
                counts.failed.fetch_add(1, Ordering::Relaxed);
                eprintln!("failed: pick {pick} after {served} on the connection: {why}");
            }
        }
    }
}

enum Outcome {
    /// Answered as expected; the connection, if it may be reused.
    Ok(Option<Conn>),
    Aborted,
    Failed(String),
}

fn exchange(mut c: Conn, raw: &[u8], answers: usize) -> Outcome {
    if let Err(e) = c.w.write_all(raw) {
        return Outcome::Failed(format!("write: {e}"));
    }
    let mut keep = true;
    for _ in 0..answers {
        match read_response(&mut c.r) {
            Ok(close) => {
                keep &= !close;
                c.served += 1;
            }
            Err(e) => return Outcome::Failed(e),
        }
    }
    Outcome::Ok(keep.then_some(c))
}

fn expect_continue(mut c: Conn, upload: &[u8]) -> Outcome {
    let split = upload.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
    let mut head = upload[..split - 2].to_vec();
    head.extend_from_slice(b"Expect: 100-continue\r\n\r\n");
    if let Err(e) = c.w.write_all(&head) {
        return Outcome::Failed(format!("write: {e}"));
    }
    let mut line = String::new();
    if c.r.read_line(&mut line).is_err() || !line.starts_with("HTTP/1.1 100") {
        return Outcome::Failed(format!("no 100 Continue: {line:?}"));
    }
    line.clear();
    let _ = c.r.read_line(&mut line); // the blank line after it
    if let Err(e) = c.w.write_all(&upload[split..]) {
        return Outcome::Failed(format!("write: {e}"));
    }
    match read_response(&mut c.r) {
        Ok(close) => {
            c.served += 1;
            Outcome::Ok((!close).then_some(c))
        }
        Err(e) => Outcome::Failed(e),
    }
}

fn abandon(mut c: Conn, partial: &[u8]) -> Outcome {
    let _ = c.w.write_all(partial);
    let _ = c.w.shutdown(std::net::Shutdown::Both);
    Outcome::Aborted
}

fn abandon_download(mut c: Conn) -> Outcome {
    let _ = c.w.write_all(b"GET /download HTTP/1.1\r\nHost: s\r\n\r\n");
    let mut buf = [0u8; 16 * 1024];
    let _ = c.r.read(&mut buf);
    // Closed with most of the file unread: the server's send fails mid-way.
    drop(c);
    Outcome::Aborted
}

fn request(method: &str, path: &str, ctype: &str, body: &[u8]) -> Vec<u8> {
    let mut r = format!("{method} {path} HTTP/1.1\r\nHost: s\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\n\r\n", body.len()).into_bytes();
    r.extend_from_slice(body);
    r
}

fn multipart(len: usize) -> Vec<u8> {
    let b = "----kwsoak";
    let mut body = format!("--{b}\r\nContent-Disposition: form-data; name=\"note\"\r\n\r\nhello\r\n--{b}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"f.bin\"\r\nContent-Type: application/octet-stream\r\n\r\n").into_bytes();
    body.extend(std::iter::repeat(b'm').take(len));
    body.extend_from_slice(format!("\r\n--{b}--\r\n").as_bytes());
    request("POST", "/multipart", &format!("multipart/form-data; boundary={b}"), &body)
}

/// One response: `Ok(close)`, or why it was not a good one.
fn read_response(r: &mut BufReader<TcpStream>) -> Result<bool, String> {
    let mut line = String::new();
    let mut status = String::new();
    let mut len = None;
    let mut close = false;
    loop {
        line.clear();
        match r.read_line(&mut line) {
            Ok(0) => return Err("closed before the answer".into()),
            Ok(_) => {}
            Err(e) => return Err(format!("read: {e}")),
        }
        if line == "\r\n" {
            break;
        }
        if status.is_empty() {
            status = line.trim_end().to_string();
        } else if let Some((k, v)) = line.split_once(':') {
            if k.eq_ignore_ascii_case("content-length") {
                len = v.trim().parse::<u64>().ok();
            } else if k.eq_ignore_ascii_case("connection") {
                close = v.trim().eq_ignore_ascii_case("close");
            }
        }
    }
    if !status.starts_with("HTTP/1.1 200") {
        return Err(format!("status {status:?}"));
    }
    let len = len.ok_or("no Content-Length")?;
    let got = std::io::copy(&mut r.take(len), &mut std::io::sink()).map_err(|e| format!("body: {e}"))?;
    if got != len {
        return Err(format!("body cut at {got} of {len}"));
    }
    Ok(close)
}
