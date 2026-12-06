//! The access log: one line per request the server answered, written where
//! the response actually ends — at the connection, not in a middleware.
//!
//! A middleware sees a handler's response; it does not see what the
//! connection refused on its own (a malformed head: 400, a slow one: 408, an
//! upload over the ceiling: 413, 417, 431), how many bytes reached the
//! client, or how long the client took to receive them. Those are exactly the
//! lines an operator needs, so the log is written by the connection loop once
//! the last byte is out.
//!
//! ## Cost on the request path
//!
//! A line is formatted straight into a buffer owned by the shard that served
//! the request (a lock nobody else takes except a writer thread swapping it
//! out once a second) — no allocation per line, no shared lock, no syscall.
//! A writer thread collects every shard's buffer each
//! [`flush_interval`](AccessLog::flush_interval) or as soon as one passes
//! 64 KiB, and writes the batch to the sink — nginx's `buffer=`/`flush=`,
//! without having to configure it.
//!
//! The request path never waits on the sink: if the sink stalls (a full
//! disk, a blocked pipe) and a shard's buffer reaches 8 MiB, further lines
//! are dropped and counted, and the count is written once the sink recovers.
//! A log is not worth a stalled server.
//!
//! ## Formats
//!
//! - [`AccessFormat::Combined`] — the Apache/nginx combined format every log
//!   tool parses, plus the time taken in microseconds:
//!   `127.0.0.1 - - [04/Dec/2026:10:00:00 +0000] "GET /a HTTP/1.1" 200 13 "-" "curl/8.0" 152`
//! - [`AccessFormat::Json`] — one JSON object per line, with the request id
//!   (`x-request-id`) as well.
//!
//! The path is logged without its query string: queries often carry tokens,
//! and an access log is read by more people than the app's secrets should be.
//!
//! ```no_run
//! use kernway_server::{AccessFormat, AccessLog, KernwayApp};
//! KernwayApp::builder()
//!     .access_log(AccessLog::stdout().format(AccessFormat::Json))
//!     .build();
//! ```
//!
//! Or from configuration: `server.access-log=stdout` (or `stderr`, or a file
//! path, appended to) and `server.access-log.format=combined|json`.

use std::cell::RefCell;
use std::io::{self, Write};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// A shard's buffer past this asks the writer to come at once.
const EAGER: usize = 64 * 1024;
/// A shard's buffer past this drops lines: the sink is not keeping up.
const CAP: usize = 8 * 1024 * 1024;

/// How each line is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AccessFormat {
    /// Apache/nginx combined log format, plus microseconds taken.
    #[default]
    Combined,
    /// One JSON object per line.
    Json,
}

/// One answered request, as the connection saw it.
pub(crate) struct Entry<'a> {
    pub(crate) peer: Option<SocketAddr>,
    /// `None` when the head could not be parsed: there is no request line.
    pub(crate) method: Option<&'a str>,
    pub(crate) target: Option<&'a str>,
    pub(crate) version: &'a str,
    pub(crate) status: u16,
    /// Body bytes the client was sent (`None`: the write failed part-way).
    pub(crate) bytes: Option<u64>,
    pub(crate) referer: Option<&'a str>,
    pub(crate) user_agent: Option<&'a str>,
    pub(crate) request_id: Option<&'a str>,
    pub(crate) micros: u64,
}

/// The server's access log. Cheap to clone; every clone writes to the same sink.
#[derive(Clone)]
pub struct AccessLog {
    format: AccessFormat,
    shared: Arc<Shared>,
}

struct Shared {
    /// Every thread's buffer that has logged here, for the writer to collect.
    slots: Mutex<Vec<Arc<Slot>>>,
    wake: Mutex<Signal>,
    cond: Condvar,
    dropped: AtomicU64,
    // Lock: read by the writer thread once per flush, set by configuration.
    interval: Mutex<Duration>,
    stopped: AtomicBool,
}

#[derive(Default)]
struct Signal {
    /// A buffer passed [`EAGER`].
    eager: bool,
    /// Flushes asked for / done (see [`AccessLog::flush`]).
    asked: u64,
    done: u64,
}

#[derive(Default)]
struct Slot {
    // Lock: one slot per thread, so the logging thread never contends with
    // another logger — only, briefly, with the writer taking the buffer.
    buf: Mutex<Vec<u8>>,
}

thread_local! {
    /// This thread's buffer in each access log it has written to (normally one).
    static SLOTS: RefCell<Vec<(usize, Arc<Slot>)>> = const { RefCell::new(Vec::new()) };
    /// The formatted current second: (unix second, combined, RFC 3339).
    static CLOCK: RefCell<(u64, String, String)> = const { RefCell::new((u64::MAX, String::new(), String::new())) };
    /// The last client address written, formatted: a connection's requests
    /// all come from one, so it is formatted once, not per line.
    static PEER: RefCell<(Option<std::net::IpAddr>, String)> = const { RefCell::new((None, String::new())) };
}

impl AccessLog {
    /// Write to any sink. The writer thread owns it.
    pub fn to(sink: impl Write + Send + 'static) -> Self {
        let shared = Arc::new(Shared {
            slots: Mutex::new(Vec::new()),
            wake: Mutex::new(Signal::default()),
            cond: Condvar::new(),
            dropped: AtomicU64::new(0),
            interval: Mutex::new(Duration::from_secs(1)),
            stopped: AtomicBool::new(false),
        });
        let writer = Arc::clone(&shared);
        std::thread::Builder::new()
            .name("kernway-access-log".into())
            .spawn(move || writer.run(Box::new(sink)))
            .expect("spawn the access-log writer");
        Self {
            format: AccessFormat::default(),
            shared,
        }
    }

    /// To standard output.
    pub fn stdout() -> Self {
        Self::to(io::stdout())
    }

    /// To standard error.
    pub fn stderr() -> Self {
        Self::to(io::stderr())
    }

    /// Appended to the file at `path` (created if missing).
    pub fn file(path: impl AsRef<Path>) -> io::Result<Self> {
        let file = std::fs::OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Self::to(file))
    }

    /// The line format (default [`AccessFormat::Combined`]).
    #[must_use]
    pub fn format(mut self, format: AccessFormat) -> Self {
        self.format = format;
        self
    }

    /// How long a line may wait in a shard's buffer before it is written
    /// (default 1 s). A busy shard's buffer is written sooner, at 64 KiB.
    #[must_use]
    pub fn flush_interval(self, every: Duration) -> Self {
        *self.shared.interval.lock().unwrap_or_else(|p| p.into_inner()) = every.max(Duration::from_millis(1));
        self
    }

    /// Lines dropped because the sink could not keep up.
    pub fn dropped(&self) -> u64 {
        self.shared.dropped.load(Ordering::Relaxed)
    }

    /// Write every line logged so far, and return once the sink has them.
    /// The server calls it when it stops.
    pub fn flush(&self) {
        let mut signal = self.shared.wake.lock().unwrap_or_else(|p| p.into_inner());
        signal.asked += 1;
        let want = signal.asked;
        self.shared.cond.notify_all();
        while signal.done < want && !self.shared.stopped.load(Ordering::Acquire) {
            signal = self.shared.cond.wait(signal).unwrap_or_else(|p| p.into_inner());
        }
    }

    pub(crate) fn record(&self, entry: &Entry<'_>) {
        let key = Arc::as_ptr(&self.shared) as usize;
        let eager = SLOTS.with(|slots| {
            let mut slots = slots.borrow_mut();
            let at = match slots.iter().position(|(k, _)| *k == key) {
                Some(at) => at,
                None => {
                    let slot = Arc::new(Slot::default());
                    self.shared.slots.lock().unwrap_or_else(|p| p.into_inner()).push(Arc::clone(&slot));
                    slots.push((key, slot));
                    slots.len() - 1
                }
            };
            let mut buf = slots[at].1.buf.lock().unwrap_or_else(|p| p.into_inner());
            if buf.len() >= CAP {
                self.shared.dropped.fetch_add(1, Ordering::Relaxed);
                return false;
            }
            let before = buf.len();
            match self.format {
                AccessFormat::Combined => combined(&mut buf, entry),
                AccessFormat::Json => json(&mut buf, entry),
            }
            before < EAGER && buf.len() >= EAGER
        });
        if eager {
            self.shared.wake.lock().unwrap_or_else(|p| p.into_inner()).eager = true;
            self.shared.cond.notify_all();
        }
    }
}

impl Shared {
    /// The writer thread: collect, write, repeat. It ends when the last
    /// [`AccessLog`] handle is gone, after writing what is left.
    fn run(self: Arc<Self>, mut sink: Box<dyn Write + Send>) {
        let mut spare = Vec::new();
        let mut reported = 0u64;
        loop {
            let (asked, last) = {
                let interval = *self.interval.lock().unwrap_or_else(|p| p.into_inner());
                let mut signal = self.wake.lock().unwrap_or_else(|p| p.into_inner());
                if !signal.eager && signal.asked == signal.done && Arc::strong_count(&self) > 1 {
                    signal = self.cond.wait_timeout(signal, interval).unwrap_or_else(|p| p.into_inner()).0;
                }
                signal.eager = false;
                // Only the writer left: every handle is gone, so nothing more can come.
                (signal.asked, Arc::strong_count(&self) == 1)
            };
            let slots: Vec<Arc<Slot>> = self.slots.lock().unwrap_or_else(|p| p.into_inner()).clone();
            for slot in slots {
                {
                    let mut buf = slot.buf.lock().unwrap_or_else(|p| p.into_inner());
                    if buf.is_empty() {
                        continue;
                    }
                    std::mem::swap(&mut *buf, &mut spare);
                }
                let _ = sink.write_all(&spare);
                spare.clear();
                // Do not hold on to one burst's worth of memory forever.
                if spare.capacity() > 4 * EAGER {
                    spare = Vec::new();
                }
            }
            let dropped = self.dropped.load(Ordering::Relaxed);
            if dropped > reported {
                let _ = writeln!(sink, "# kernway access log: {} line(s) dropped, the sink was not keeping up", dropped - reported);
                reported = dropped;
            }
            let _ = sink.flush();
            {
                let mut signal = self.wake.lock().unwrap_or_else(|p| p.into_inner());
                signal.done = signal.done.max(asked);
                self.cond.notify_all();
            }
            if last {
                self.stopped.store(true, Ordering::Release);
                self.cond.notify_all();
                return;
            }
        }
    }
}

/// `[04/Dec/2026:10:00:00 +0000]` and `2026-12-04T10:00:00` for this second,
/// formatted once per second per thread.
fn with_clock<R>(f: impl FnOnce(&str, &str, u32) -> R) -> R {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    let secs = now.as_secs();
    CLOCK.with(|clock| {
        let mut clock = clock.borrow_mut();
        if clock.0 != secs {
            const MONTHS: [&str; 12] = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
            let (y, m, d) = kernway_core::time::civil_from_days((secs / 86_400) as i64);
            let (hh, mm, ss) = ((secs % 86_400) / 3600, (secs % 3600) / 60, secs % 60);
            clock.0 = secs;
            clock.1 = format!("{d:02}/{}/{y}:{hh:02}:{mm:02}:{ss:02} +0000", MONTHS[(m - 1) as usize]);
            clock.2 = format!("{y}-{m:02}-{d:02}T{hh:02}:{mm:02}:{ss:02}");
        }
        f(&clock.1, &clock.2, now.subsec_millis())
    })
}

/// `n` in decimal, without the formatting machinery.
fn number(out: &mut Vec<u8>, mut n: u64) {
    let mut digits = [0u8; 20];
    let mut at = digits.len();
    loop {
        at -= 1;
        digits[at] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    out.extend_from_slice(&digits[at..]);
}

fn peer_ip(out: &mut Vec<u8>, peer: Option<SocketAddr>) -> bool {
    let Some(addr) = peer else { return false };
    let ip = addr.ip();
    PEER.with(|cache| {
        let mut cache = cache.borrow_mut();
        if cache.0 != Some(ip) {
            cache.1.clear();
            let _ = std::fmt::Write::write_fmt(&mut cache.1, format_args!("{ip}"));
            cache.0 = Some(ip);
        }
        out.extend_from_slice(cache.1.as_bytes());
    });
    true
}

fn combined(out: &mut Vec<u8>, e: &Entry<'_>) {
    if !peer_ip(out, e.peer) {
        out.push(b'-');
    }
    out.extend_from_slice(b" - - [");
    with_clock(|clf, _, _| out.extend_from_slice(clf.as_bytes()));
    out.extend_from_slice(b"] \"");
    match (e.method, e.target) {
        (Some(method), Some(target)) => {
            escape_clf(out, method);
            out.push(b' ');
            escape_clf(out, target);
            out.push(b' ');
            out.extend_from_slice(e.version.as_bytes());
        }
        _ => out.push(b'-'),
    }
    out.extend_from_slice(b"\" ");
    number(out, u64::from(e.status));
    out.push(b' ');
    match e.bytes {
        Some(n) => number(out, n),
        None => out.push(b'-'),
    }
    for field in [e.referer, e.user_agent] {
        out.extend_from_slice(b" \"");
        match field {
            Some(v) => escape_clf(out, v),
            None => out.push(b'-'),
        }
        out.push(b'"');
    }
    out.push(b' ');
    number(out, e.micros);
    out.push(b'\n');
}

/// nginx's escaping: `"`, `\` and anything outside printable ASCII as `\xHH`,
/// so a crafted path or User-Agent cannot forge a line or a field.
fn escape_clf(out: &mut Vec<u8>, s: &str) {
    let plain = |b: &u8| *b != b'"' && *b != b'\\' && (0x20..0x7f).contains(b);
    if s.as_bytes().iter().all(plain) {
        out.extend_from_slice(s.as_bytes());
        return;
    }
    for &b in s.as_bytes() {
        if b == b'"' || b == b'\\' || !(0x20..0x7f).contains(&b) {
            let _ = write!(out, "\\x{b:02X}");
        } else {
            out.push(b);
        }
    }
}

fn json(out: &mut Vec<u8>, e: &Entry<'_>) {
    out.extend_from_slice(b"{\"time\":\"");
    with_clock(|_, iso, millis| {
        out.extend_from_slice(iso.as_bytes());
        out.extend_from_slice(&[b'.', b'0' + (millis / 100) as u8, b'0' + (millis / 10 % 10) as u8, b'0' + (millis % 10) as u8, b'Z']);
    });
    out.extend_from_slice(b"\",\"remote\":");
    out.push(b'"');
    if peer_ip(out, e.peer) {
        out.push(b'"');
    } else {
        out.pop();
        out.extend_from_slice(b"null");
    }
    let fields: [(&str, Option<&str>); 6] = [
        ("method", e.method),
        ("target", e.target),
        ("version", Some(e.version)),
        ("referer", e.referer),
        ("user_agent", e.user_agent),
        ("request_id", e.request_id),
    ];
    for (name, value) in fields {
        out.extend_from_slice(b",\"");
        out.extend_from_slice(name.as_bytes());
        out.extend_from_slice(b"\":");
        match value {
            Some(v) => escape_json(out, v),
            None => out.extend_from_slice(b"null"),
        }
    }
    out.extend_from_slice(b",\"status\":");
    number(out, u64::from(e.status));
    out.extend_from_slice(b",\"bytes\":");
    match e.bytes {
        Some(n) => number(out, n),
        None => out.extend_from_slice(b"null"),
    }
    out.extend_from_slice(b",\"micros\":");
    number(out, e.micros);
    out.extend_from_slice(b"}\n");
}

fn escape_json(out: &mut Vec<u8>, s: &str) {
    out.push(b'"');
    if !s.bytes().any(|b| b == b'"' || b == b'\\' || b < 0x20) {
        out.extend_from_slice(s.as_bytes());
        out.push(b'"');
        return;
    }
    for c in s.chars() {
        match c {
            '"' => out.extend_from_slice(b"\\\""),
            '\\' => out.extend_from_slice(b"\\\\"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => {
                let mut b = [0u8; 4];
                out.extend_from_slice(c.encode_utf8(&mut b).as_bytes());
            }
        }
    }
    out.push(b'"');
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry() -> Entry<'static> {
        Entry {
            peer: Some("10.0.0.7:5555".parse().unwrap()),
            method: Some("GET"),
            target: Some("/a?b=1"),
            version: "HTTP/1.1",
            status: 200,
            bytes: Some(13),
            referer: None,
            user_agent: Some("curl/8.0"),
            request_id: Some("r-1"),
            micros: 152,
        }
    }

    #[test]
    fn combined_is_the_format_log_tools_parse() {
        let mut out = Vec::new();
        combined(&mut out, &entry());
        let line = String::from_utf8(out).unwrap();
        let (head, rest) = line.split_once(" [").unwrap();
        assert_eq!(head, "10.0.0.7 - -");
        let (time, rest) = rest.split_once("] ").unwrap();
        assert!(time.ends_with(" +0000") && time.len() == 26, "{time}");
        assert_eq!(rest, "\"GET /a?b=1 HTTP/1.1\" 200 13 \"-\" \"curl/8.0\" 152\n");
    }

    #[test]
    fn a_crafted_field_cannot_forge_a_line_or_a_field() {
        let mut e = entry();
        e.target = Some("/x\" 200 0 \"-\" \"-\" 1\n10.6.6.6 - - [");
        e.user_agent = Some("evil\\\"\r\n");
        let mut out = Vec::new();
        combined(&mut out, &e);
        let line = String::from_utf8(out).unwrap();
        assert_eq!(line.matches('\n').count(), 1, "one line: {line}");
        assert_eq!(line.matches('"').count(), 6, "three quoted fields: {line}");
        assert!(line.contains("/x\\x22 200 0 \\x22-\\x22 \\x22-\\x22 1\\x0A10.6.6.6"), "{line}");

        let mut out = Vec::new();
        json(&mut out, &e);
        let line = String::from_utf8(out).unwrap();
        assert_eq!(line.matches('\n').count(), 1, "{line}");
        let v: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(v["target"], e.target.unwrap());
        assert_eq!(v["user_agent"], e.user_agent.unwrap());
    }

    #[test]
    fn json_carries_every_field_and_nulls_what_is_unknown() {
        let mut e = entry();
        e.method = None;
        e.target = None;
        e.bytes = None;
        let mut out = Vec::new();
        json(&mut out, &e);
        let v: serde_json::Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(v["remote"], "10.0.0.7");
        assert_eq!(v["status"], 200);
        assert!(v["method"].is_null() && v["target"].is_null() && v["bytes"].is_null() && v["referer"].is_null());
        assert_eq!(v["request_id"], "r-1");
        assert_eq!(v["micros"], 152);
        let time = v["time"].as_str().unwrap();
        assert!(time.len() == 24 && time.ends_with('Z'), "{time}");
    }

    #[derive(Clone, Default)]
    struct Capture(Arc<Mutex<Vec<u8>>>);
    impl Write for Capture {
        fn write(&mut self, b: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn lines_from_many_threads_all_arrive_whole_on_flush() {
        let sink = Capture::default();
        let log = AccessLog::to(sink.clone()).flush_interval(Duration::from_secs(3600));
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let log = log.clone();
                std::thread::spawn(move || (0..1000).for_each(|_| log.record(&entry())))
            })
            .collect();
        threads.into_iter().for_each(|t| t.join().unwrap());
        log.flush();
        let text = String::from_utf8(sink.0.lock().unwrap().clone()).unwrap();
        assert_eq!(text.lines().count(), 8000);
        assert!(text.lines().all(|l| l.ends_with("\"curl/8.0\" 152")));
        assert_eq!(log.dropped(), 0);
    }

    #[test]
    fn lines_are_written_within_the_interval_without_a_flush() {
        let sink = Capture::default();
        let log = AccessLog::to(sink.clone()).flush_interval(Duration::from_millis(20));
        log.record(&entry());
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while sink.0.lock().unwrap().is_empty() {
            assert!(std::time::Instant::now() < deadline, "never written");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// A sink that blocks until released: the request path must not wait on it.
    struct Stuck(Arc<(Mutex<bool>, Condvar)>, Capture);
    impl Write for Stuck {
        fn write(&mut self, b: &[u8]) -> io::Result<usize> {
            let (lock, cond) = &*self.0;
            let mut open = lock.lock().unwrap();
            while !*open {
                open = cond.wait(open).unwrap();
            }
            self.1.write(b)
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn a_stalled_sink_drops_and_counts_lines_instead_of_blocking() {
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let sink = Capture::default();
        let log = AccessLog::to(Stuck(Arc::clone(&gate), sink.clone())).flush_interval(Duration::from_millis(1));
        // The writer takes the first batch and blocks in the sink; everything
        // after piles up in this thread's buffer until the cap.
        log.record(&entry());
        std::thread::sleep(Duration::from_millis(50));
        let started = std::time::Instant::now();
        for _ in 0..200_000 {
            log.record(&entry());
        }
        assert!(started.elapsed() < Duration::from_secs(5), "recording never waited on the sink");
        assert!(log.dropped() > 0, "past the cap, lines are dropped");
        *gate.0.lock().unwrap() = true;
        gate.1.notify_all();
        log.flush();
        log.flush(); // the drop count goes out with the batch after recovery
        let text = String::from_utf8(sink.0.lock().unwrap().clone()).unwrap();
        let kept = text.lines().filter(|l| l.ends_with(" 152")).count() as u64;
        assert_eq!(kept + log.dropped(), 200_001, "every line is either written or counted");
        assert!(text.contains(&format!("{} line(s) dropped", log.dropped())), "and the drop is reported");
    }
}
