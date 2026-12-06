//! HTTP/1.1 on one connection: read a request (head, then body — in memory,
//! spooled, or chunked), dispatch it, write the response, repeat while the
//! connection is kept alive.

use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

use di_core::AppContext;
use kernway_core::{
    error::StatusCode,
    request::{HttpVersion, Request},
    response::{Body, Response, Upgraded},
};
use kernway_http::{
    encode_head, encode_head_chunked, encode_response, parse_head, Connection, ParsedHead,
};
use kernway_static::StaticFiles;
use rt_core::Shutdown;

use crate::{
    limits::BodyClock,
    middleware::Middleware,
    router::Router,
};
use crate::app::*;
use crate::conn::*;
use crate::dispatch::*;

/// Serve requests on `stream` until the connection closes.
///
/// Persistent by default for HTTP/1.1 (RFC 9112 §9.3). Each wait on the client
/// is bounded, so one client cannot hold a task and a descriptor for free:
///
/// - [`KeepAliveConfig::idle_timeout`] — each pause in reading, including the
///   wait for the next request on a kept-alive connection;
/// - [`ServerLimits::head_timeout`] — the whole request head, from its first
///   byte (a slowloris that sends one byte inside every pause);
/// - [`ServerLimits::body_min_rate`] — the body's average rate;
/// - [`ServerLimits::request_timeout`] — the handler;
/// - [`ServerLimits::write_timeout`] — each part of the response the client
///   must take;
/// - [`KeepAliveConfig::max_requests`] — requests per connection, so a
///   long-lived client is eventually rebalanced (buffers do not need it: the
///   read buffer shrinks back after a large request, `settle_read_buf`).
pub(crate) async fn serve_connection<T: Transport>(
    mut stream: T,
    router: Arc<Router>,
    context: Arc<AppContext>,
    middlewares: Arc<Vec<Arc<dyn Middleware>>>,
    static_files: Option<Arc<StaticFiles>>,
    conn: Arc<ConnConfig>,
    shutdown: Shutdown,
) {
    let keep_alive = conn.keep_alive;
    let limits = &conn.limits;
    let write_timeout = limits.write_timeout;
    // Read buffers come from the shard's free-list and return to it on drop, so
    // connection churn reuses allocations instead of a fresh pair per connection.
    let mut buf = crate::bufpool::PooledBuf::cleared(READ_CHUNK);
    let mut chunk = crate::bufpool::PooledBuf::filled(READ_CHUNK);
    let mut served: u32 = 0;
    // One registration with the shutdown signal for the connection's life,
    // made on its first idle wait — not one per request (the signal's lock is
    // shared by every shard).
    let mut stop = shutdown.wait();
    // The peer address is per-connection; stamp it on each request so the app can
    // resolve the real client (directly, or via forwarded headers behind a proxy).
    let peer = stream.peer_addr();
    // What the access log needs from a request outlives the request (which the
    // handler consumes); kept here, its strings are reused request after request.
    let mut access = conn.access_log.as_ref().map(|_| AccessFields::default());

    loop {
        // The head deadline runs from the request's first byte. Bytes left
        // over from the last request (pipelining) are that first byte.
        let mut head_started = (!buf.is_empty()).then(Instant::now);
        // --- Read the head, then the body (small → memory, large → temp file) ---
        let (mut request, consumed) = {
            // Read until the head (request line + headers) is buffered. The body is
            // handled separately below, so a multi-GB upload never grows this buffer.
            let (head_req, head_end, content_length, chunked) = loop {
                // HTTP/2 with prior knowledge (h2c, KEP-0019): a connection
                // that opens with the HTTP/2 preface is served as HTTP/2. Part
                // of the preface is not yet a request either way: read on.
                #[cfg(feature = "http2")]
                let preface_part = served == 0 && conn.http2.is_some() && is_preface_start(&buf);
                #[cfg(not(feature = "http2"))]
                let preface_part = false;
                #[cfg(feature = "http2")]
                if preface_part && buf.len() >= kernway_h2::frame::PREFACE.len() {
                    let buffered = buf.to_vec();
                    drop(buf);
                    drop(chunk);
                    return Box::pin(super::h2::serve_h2(stream, buffered, router, context, middlewares, static_files, conn, shutdown)).await;
                }
                let parsed = if preface_part { Ok(ParsedHead::Incomplete) } else { parse_head(&buf) };
                match parsed {
                    Ok(ParsedHead::Complete {
                        request,
                        head_end,
                        content_length,
                        chunked,
                    }) => break (request, head_end, content_length, chunked),
                    Ok(ParsedHead::Incomplete) => {}
                    Err(err) => {
                        // 400, 431, 501 or 505, then close: a stream whose framing is
                        // in doubt cannot be read further.
                        let status = StatusCode(err.status());
                        log_refusal(&conn, peer, None, head_started, status, &err.to_string());
                        return refuse(&mut stream, status, &err.to_string(), write_timeout).await;
                    }
                }
                // Each pause is bounded by the idle timeout; once the head has
                // started, the whole head is bounded too.
                let wait = match head_started {
                    None => keep_alive.idle_timeout,
                    Some(started) => match limits.head_timeout.checked_sub(started.elapsed()) {
                        Some(left) if !left.is_zero() => left.min(keep_alive.idle_timeout),
                        _ => {
                            log_refusal(&conn, peer, None, head_started, StatusCode(408), HEAD_TOO_SLOW);
                            return refuse(&mut stream, StatusCode(408), HEAD_TOO_SLOW, write_timeout).await;
                        }
                    },
                };
                let read = rt_core::timeout(wait, stream.read(&mut chunk));
                // A *kept-alive* connection sitting idle is the common case at
                // shutdown: it holds no request, so waiting out its idle timeout
                // would spend the whole drain budget on a client with nothing to
                // say. Racing the signal closes it at once.
                //
                // Two cases are deliberately excluded:
                //
                // - a non-empty buffer — a half-read request is work in flight, and
                //   finishing it is the point of draining;
                // - `served == 0` — a connection accepted moments before the signal,
                //   whose first request is still on the wire. Closing it would turn
                //   a request the client already sent into a connection reset, which
                //   is the one failure a graceful shutdown is supposed to prevent.
                //   It gets the normal idle timeout; the shard's drain deadline is
                //   the outer bound if it never speaks.
                let read = if buf.is_empty() && served > 0 {
                    match stop.until(read).await {
                        Some(read) => read,
                        None => return close(&mut stream),
                    }
                } else {
                    read.await
                };
                match read {
                    // Out of time with a head part-way in: say why.
                    Err(_) if head_started.is_some_and(|s| s.elapsed() >= limits.head_timeout) => {
                        log_refusal(&conn, peer, None, head_started, StatusCode(408), HEAD_TOO_SLOW);
                        return refuse(&mut stream, StatusCode(408), HEAD_TOO_SLOW, write_timeout).await;
                    }
                    // Idle, EOF, or a broken connection: nothing left to serve.
                    Err(_) | Ok(Ok(0)) | Ok(Err(_)) => return close(&mut stream),
                    Ok(Ok(n)) => {
                        head_started.get_or_insert_with(Instant::now);
                        buf.extend_from_slice(&chunk[..n]);
                    }
                }
            };

            // `Expect: 100-continue` (RFC 9110 §10.1.1): the client holds the
            // body back until told to send it. Refusals (413 below, 417 here)
            // go out instead of the 100, so a refused upload never crosses the
            // network; a body that is already arriving needs no invitation.
            match expectation(&head_req, content_length, chunked) {
                Expectation::None => {}
                Expectation::Unsupported => {
                    const WHY: &str = "only 100-continue can be expected";
                    log_refusal(&conn, peer, Some(&head_req), head_started, StatusCode(417), WHY);
                    return refuse(&mut stream, StatusCode(417), WHY, write_timeout).await;
                }
                Expectation::Continue => {
                    let refused = !chunked && content_length as u64 > conn.upload.max_upload_size;
                    if !refused && buf.len() == head_end && send(&mut stream, CONTINUE, write_timeout).await.is_err() {
                        return close(&mut stream);
                    }
                }
            }

            let body = if chunked {
                // A chunked body: decode it as it arrives — in memory up to
                // `max_inmemory_body`, spooled beyond that, refused past the ceiling.
                read_chunked_body(&mut stream, &mut buf, head_end, &conn)
                    .await
                    .map(|body| (body, 0)) // `buf` now holds only what follows the body
            } else if content_length as u64 > conn.upload.max_upload_size {
                // Refuse an oversized upload before reading (or spooling) any of its body.
                Err(BodyFailure::Refuse(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "upload exceeds the configured maximum".into(),
                ))
            } else if content_length <= conn.upload.max_inmemory_body {
                // Small body: finish buffering it in memory (the fast path).
                let total = head_end + content_length;
                let mut clock = BodyClock::start(limits);
                let mut failed = None;
                while buf.len() < total {
                    match read_body(&mut stream, &mut chunk, keep_alive.idle_timeout, &mut clock).await {
                        Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        Err(why) => {
                            failed = Some(why);
                            break;
                        }
                    }
                }
                match failed {
                    Some(why) => Err(why),
                    None => Ok((RequestBody::Memory(buf[head_end..total].to_vec()), total)),
                }
            } else if let Some(boundary) = head_req
                .header("content-type")
                .and_then(crate::multipart::boundary_of)
            {
                // A large form: split it as it arrives, each file part written
                // once to its own temp file.
                super::spool::spool_form(&mut stream, &mut buf, head_end, content_length, &boundary, &conn)
                    .await
                    .map(|parts| (RequestBody::Form(parts), 0))
            } else {
                // Large body: stream it to a temp file — memory stays O(chunk). This
                // drains the head+body from `buf`, leaving any pipelined tail.
                spool_body(&mut stream, &mut buf, head_end, content_length, &conn)
                    .await
                    .map(|spooled| (RequestBody::Spooled(spooled), 0))
            };
            match body {
                Ok((body, consumed)) => {
                    let mut request = head_req;
                    match body {
                        RequestBody::Memory(b) => request.body = b,
                        RequestBody::Spooled(s) => request.body_spool = Some(s),
                        RequestBody::Form(parts) => {
                            request.form = kernway_core::request::ParsedForm::new(parts);
                        }
                    }
                    (request, consumed)
                }
                Err(BodyFailure::Refuse(status, why)) => {
                    log_refusal(&conn, peer, Some(&head_req), head_started, status, &why);
                    return refuse(&mut stream, status, &why, write_timeout).await;
                }
                Err(BodyFailure::Gone) => return close(&mut stream),
            }
        };

        // --- Answer it ---
        request.remote_addr = peer;
        served += 1;
        let client_wants_more = request.wants_keep_alive();
        // A server on its way out answers this request and says so, rather than
        // inviting the client to send another down a connection about to close
        // — the race that turns a rolling restart into stray 502s.
        let mut persist = keep_alive.enabled
            && client_wants_more
            && served < keep_alive.max_requests
            && !shutdown.is_triggered();

        if let Some(fields) = access.as_mut() {
            fields.capture(&request);
        }
        let Dispatched {
            mut response,
            is_head,
            close_after,
        } = dispatch(request, &router, &context, &middlewares, static_files.as_deref(), limits).await;
        if close_after {
            persist = false;
        }
        // A protocol switch (a WebSocket handshake): send the `101` head, then the
        // connection leaves HTTP — both socket halves go to the upgrade task,
        // which owns them until it returns. Bytes already read past this request
        // are the first bytes of the new protocol, so they travel with it.
        if matches!(response.body, Body::Upgrade { .. }) {
            let Body::Upgrade { on_upgrade } = std::mem::replace(&mut response.body, Body::Empty)
            else {
                unreachable!("checked just above")
            };
            let head = encode_head(&response, Connection::Upgrade, 0);
            let sent = send(&mut stream, &head, write_timeout).await;
            log_answer(&conn, peer, access.as_ref(), head_started, response.status, sent.as_ref().ok().map(|()| 0));
            if sent.is_err() {
                return;
            }
            let buffered = buf.get(consumed..).map(<[u8]>::to_vec).unwrap_or_default();
            // The upgraded connection may live for hours: give the HTTP read
            // buffers back to the shard's pool now instead of pinning them
            // (2 x READ_CHUNK) for its whole lifetime.
            drop(buf);
            drop(chunk);
            let Some((reader, writer)) = stream.upgrade() else {
                return;
            };
            // Run the new protocol as its own task on this shard and let this
            // HTTP task end: awaiting it here would keep the whole suspended
            // `serve_connection` future (its locals and state machine, ~2 KiB)
            // alive next to the WebSocket for the connection's lifetime. The
            // socket's connection count travels with its halves.
            rt_core::spawn(on_upgrade(Upgraded {
                reader,
                writer,
                buffered,
                remote_addr: peer,
            }));
            return;
        }

        if let Some(release) = &conn.release {
            if !response.headers.contains_key(crate::release::HEADER) {
                response.headers.insert(crate::release::HEADER, release);
            }
        }
        if conn.dev {
            crate::dev::inject(&mut response);
        }
        let connection = if persist {
            Connection::KeepAlive
        } else {
            Connection::Close
        };
        let written = write_response(&mut stream, &mut response, connection, is_head, conn.file_chunk, write_timeout, &mut stop).await;
        log_answer(&conn, peer, access.as_ref(), head_started, response.status, written.as_ref().ok().copied());
        if written.is_err() {
            return; // peer vanished or stopped reading mid-write; nothing to half-close
        }

        if !persist {
            return close(&mut stream);
        }

        // Drop this request's bytes; anything left is a pipelined next request
        // and must survive into the following iteration.
        buf.drain(..consumed);
        settle_read_buf(&mut buf);
    }
}

/// `buf` begins the HTTP/2 preface (all of it, or as much as has arrived).
#[cfg(feature = "http2")]
fn is_preface_start(buf: &[u8]) -> bool {
    let preface = kernway_h2::frame::PREFACE;
    let n = buf.len().min(preface.len());
    n > 0 && buf[..n] == preface[..n]
}

/// A read buffer above this, once a request is done with it, is shrunk back.
const READ_BUF_KEEP: usize = 4 * READ_CHUNK;

/// After a large request head ballooned `buf`, give the memory back instead of
/// holding it for the connection's life. Ordinary requests never reach the
/// threshold, so this costs them nothing.
fn settle_read_buf(buf: &mut Vec<u8>) {
    if buf.capacity() > READ_BUF_KEEP && buf.len() <= READ_CHUNK {
        buf.shrink_to(READ_CHUNK);
    }
}

/// Answer with `status` and a plain-text reason, then close: what follows on
/// this connection can no longer be trusted (or waited for).
const HEAD_TOO_SLOW: &str = "request head took too long";

/// The parts of a request its access-log line needs, copied before the
/// handler takes the request. One per connection: the strings keep their
/// capacity, so logging allocates nothing after a connection's first request.
#[derive(Default)]
pub(crate) struct AccessFields {
    method: String,
    path: String,
    version: HttpVersion,
    referer: Option<String>,
    user_agent: Option<String>,
    request_id: Option<String>,
}

impl AccessFields {
    pub(crate) fn capture(&mut self, req: &Request) {
        fn keep(slot: &mut Option<String>, value: Option<&str>) {
            match (slot.as_mut(), value) {
                (Some(s), Some(v)) => {
                    s.clear();
                    s.push_str(v);
                }
                (None, Some(v)) => *slot = Some(v.to_owned()),
                (Some(s), None) => {
                    s.clear();
                }
                (None, None) => {}
            }
        }
        self.method.clear();
        self.method.push_str(&req.method);
        self.path.clear();
        self.path.push_str(&req.path);
        self.version = req.version;
        keep(&mut self.referer, req.header("referer"));
        keep(&mut self.user_agent, req.header("user-agent"));
        keep(&mut self.request_id, req.header("x-request-id"));
    }
}

fn non_empty(s: &Option<String>) -> Option<&str> {
    s.as_deref().filter(|v| !v.is_empty())
}

fn micros_since(started: Option<Instant>) -> u64 {
    started.map_or(0, |s| u64::try_from(s.elapsed().as_micros()).unwrap_or(u64::MAX))
}

/// Log a request that was answered (`bytes: None` — the write failed).
pub(crate) fn log_answer(conn: &ConnConfig, peer: Option<std::net::SocketAddr>, fields: Option<&AccessFields>, started: Option<Instant>, status: StatusCode, bytes: Option<u64>) {
    let (Some(log), Some(f)) = (&conn.access_log, fields) else { return };
    let version = if f.version == HttpVersion::Http10 { "HTTP/1.0" } else { "HTTP/1.1" };
    log.record(&crate::access_log::Entry {
        peer,
        method: Some(&f.method),
        target: Some(&f.path),
        version,
        status: status.0,
        bytes,
        referer: non_empty(&f.referer),
        user_agent: non_empty(&f.user_agent),
        request_id: non_empty(&f.request_id),
        micros: micros_since(started),
    });
}

/// Log a request the connection refused before any handler saw it (`req`:
/// its head, when that much was understood).
fn log_refusal(conn: &ConnConfig, peer: Option<std::net::SocketAddr>, req: Option<&Request>, started: Option<Instant>, status: StatusCode, why: &str) {
    let Some(log) = &conn.access_log else { return };
    let version = match req.map(|r| r.version) {
        Some(HttpVersion::Http10) => "HTTP/1.0",
        _ => "HTTP/1.1",
    };
    log.record(&crate::access_log::Entry {
        peer,
        method: req.map(|r| r.method.as_str()),
        target: req.map(|r| r.path.as_str()),
        version,
        status: status.0,
        bytes: Some(why.len() as u64),
        referer: req.and_then(|r| r.header("referer")),
        user_agent: req.and_then(|r| r.header("user-agent")),
        request_id: req.and_then(|r| r.header("x-request-id")),
        micros: micros_since(started),
    });
}

/// The interim response that invites an expecting client to send its body.
const CONTINUE: &[u8] = b"HTTP/1.1 100 Continue\r\n\r\n";

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Expectation {
    /// No `Expect`, an HTTP/1.0 client (which cannot send one), or no body.
    None,
    /// `100-continue` on a request with a body.
    Continue,
    /// An expectation other than `100-continue`: 417.
    Unsupported,
}

/// What a request's `Expect` header asks of the server.
pub(crate) fn expectation(req: &Request, content_length: usize, chunked: bool) -> Expectation {
    let Some(value) = req.header("expect") else { return Expectation::None };
    // RFC 9110 §10.1.1: a server ignores Expect from an HTTP/1.0 client.
    if req.version == HttpVersion::Http10 {
        return Expectation::None;
    }
    if !value.trim().eq_ignore_ascii_case("100-continue") {
        return Expectation::Unsupported;
    }
    if content_length == 0 && !chunked {
        return Expectation::None;
    }
    Expectation::Continue
}

pub(crate) async fn refuse<T: Transport>(stream: &mut T, status: StatusCode, why: &str, write_timeout: Duration) {
    let response = Response::new(status)
        .content_type("text/plain")
        .body(why.as_bytes().to_vec());
    let _ = send(stream, &encode_response(&response), write_timeout).await;
    close(stream);
}

/// Half-close the write side so the peer sees EOF at once instead of waiting on
/// its own timeout for the `connection: close` we announced.
pub(crate) fn close<T: Transport>(stream: &mut T) {
    stream.shutdown_write();
}

/// Largest part of a response written under one [`ServerLimits::write_timeout`].
///
/// The deadline is for progress, not for the whole response: a client must
/// take each slice in time, so a slow but steady download completes while a
/// client that stopped reading is let go.
pub(crate) const WRITE_SLICE: usize = 256 * 1024;

pub(crate) fn write_stalled() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "client stopped reading the response")
}

/// Write all of `bytes`, each [`WRITE_SLICE`] within `deadline`.
pub(crate) async fn send<T: Transport>(stream: &mut T, mut bytes: &[u8], deadline: Duration) -> io::Result<()> {
    while !bytes.is_empty() {
        let n = bytes.len().min(WRITE_SLICE);
        rt_core::timeout(deadline, stream.write_all(&bytes[..n]))
            .await
            .map_err(|_| write_stalled())??;
        bytes = &bytes[n..];
    }
    Ok(())
}

/// [`send`] for a head and an in-memory body: the head and the first slice
/// leave in one vectored write, as before, so a small response is still one
/// syscall.
pub(crate) async fn send_head_body<T: Transport>(stream: &mut T, head: &[u8], body: &[u8], deadline: Duration) -> io::Result<()> {
    let first = body.len().min(WRITE_SLICE);
    rt_core::timeout(deadline, stream.write_head_body(head, &body[..first]))
        .await
        .map_err(|_| write_stalled())??;
    send(stream, &body[first..], deadline).await
}

/// A request body, read.
pub(crate) enum RequestBody {
    Memory(Vec<u8>),
    Spooled(kernway_core::request::SpooledBody),
    /// A large `multipart/form-data` body, split into its parts as it arrived.
    Form(Vec<kernway_core::request::FormPart>),
}

/// Why a request body could not be read.
pub(crate) enum BodyFailure {
    /// Answer with this status and close.
    Refuse(StatusCode, String),
    /// The client went away: just close.
    Gone,
}

/// Read the next part of a body into `chunk`, holding the client to the idle
/// timeout for each pause and to the body's minimum rate overall.
pub(crate) async fn read_body<T: Transport>(
    stream: &mut T,
    chunk: &mut [u8],
    idle_timeout: Duration,
    clock: &mut BodyClock,
) -> Result<usize, BodyFailure> {
    match rt_core::timeout(idle_timeout, stream.read(chunk)).await {
        Ok(Ok(n)) if n > 0 => {
            if clock.record(n) {
                Ok(n)
            } else {
                Err(too_slow())
            }
        }
        Err(_) => Err(too_slow()),
        Ok(_) => Err(BodyFailure::Gone),
    }
}

pub(crate) fn too_slow() -> BodyFailure {
    BodyFailure::Refuse(StatusCode(408), "request body arrived too slowly".into())
}

pub(crate) fn spool_full() -> BodyFailure {
    BodyFailure::Refuse(
        StatusCode::SERVICE_UNAVAILABLE,
        "the server is holding too many uploads; try again later".into(),
    )
}

pub(crate) fn spool_failed(e: &io::Error) -> BodyFailure {
    kernway_log::warn!(target: "kernway_server", "could not spool an upload to disk: {e}");
    BodyFailure::Refuse(StatusCode::INTERNAL_SERVER_ERROR, "could not store the upload".into())
}

/// A spooled body that owns its temp file from before the file exists, so the
/// file is removed however reading stops: an error, a refusal, or the
/// connection's future being dropped mid-upload (shutdown, a dead client).
pub(crate) fn new_spool(conn: &ConnConfig) -> kernway_core::request::SpooledBody {
    kernway_core::request::SpooledBody {
        path: upload_temp_path(&conn.upload.temp_dir),
        len: 0,
        lease: Some(conn.spool.lease()),
        // Set once the whole body has arrived (see `arrived`).
        recycle: None,
    }
}

/// Mark `spool` as holding a whole body: from now on its file may be kept for
/// reuse when the request ends (Linux; see `spool_pool`). A body broken off
/// half-way is removed at once instead, so abandoned uploads never fill the
/// pool.
pub(crate) fn arrived(spool: kernway_core::request::SpooledBody) -> kernway_core::request::SpooledBody {
    #[cfg(target_os = "linux")]
    let spool = {
        let mut spool = spool;
        spool.recycle = Some(super::spool_pool::recycle);
        spool
    };
    spool
}

/// Create a temp file for an upload the way `mkstemp`, Go's `os.CreateTemp` and
/// Python's `tempfile` do: readable by this user only (0600), and only if
/// nothing is at `path` yet — in a shared directory such as `/tmp`, a name
/// another user created first (a symlink to a file of ours, say) is refused
/// instead of followed and overwritten.
pub(crate) fn create_private(path: &std::path::Path) -> io::Result<std::fs::File> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(path)
}

/// Create the spool's temp file on the blocking pool (see [`create_private`]).
pub(crate) async fn create_spool_file(spool: &kernway_core::request::SpooledBody) -> io::Result<std::fs::File> {
    let path = spool.path.clone();
    rt_core::spawn_blocking(move || create_private(&path))
        .await
        .unwrap_or_else(|| Err(io::Error::other("blocking pool unavailable")))
}

/// A spool file for a body of `len` bytes: on Linux one this shard kept from an
/// earlier upload when it has one (see `spool_pool`: cut to `len` here, every
/// byte overwritten before a handler sees it), else a fresh one.
async fn reuse_or_create_spool_file(spool: &kernway_core::request::SpooledBody, len: u64) -> io::Result<std::fs::File> {
    #[cfg(target_os = "linux")]
    if let Some(file) = super::spool_pool::checkout(&spool.path, len) {
        return Ok(file);
    }
    let _ = len;
    create_spool_file(spool).await
}

/// Claim `more` bytes of the server-wide spool budget for `spool`.
pub(crate) fn grow_spool(spool: &mut kernway_core::request::SpooledBody, more: u64) -> bool {
    let Some(lease) = spool.lease.as_mut() else { return true };
    if lease.try_grow(more) {
        return true;
    }
    // Files kept for reuse hold budget too: give it back before refusing.
    #[cfg(target_os = "linux")]
    if spool.path.parent().is_some_and(super::spool_pool::evict) {
        return lease.try_grow(more);
    }
    false
}

/// Stream a request body from the socket straight to a temporary file. Memory
/// is O(chunk), not O(body) — the inbound mirror of [`stream_file`].
///
/// Each full `file_chunk` buffer is written on the blocking pool while the next
/// one fills from the socket (two buffers, traded back and forth — no copy per
/// read), so the disk and the network run at the same time instead of taking
/// turns.
///
/// Consumes the head and exactly `content_length` body bytes from `buf`, leaving any
/// pipelined bytes of the *next* request at the front of `buf`.
pub(crate) async fn spool_body<T: Transport>(
    stream: &mut T,
    buf: &mut Vec<u8>,
    head_end: usize,
    content_length: usize,
    conn: &ConnConfig,
) -> Result<kernway_core::request::SpooledBody, BodyFailure> {
    let mut spool = new_spool(conn);
    // The length is known up front, so claim it all before reading any of it.
    if !grow_spool(&mut spool, content_length as u64) {
        return Err(spool_full());
    }
    let file = reuse_or_create_spool_file(&spool, content_length as u64).await.map_err(|e| spool_failed(&e))?;
    let mut writer = super::spool::PoolWriter::new(file);

    let cap = conn.file_chunk.max(8 * 1024).min(content_length.max(1));
    let mut chunk = vec![0u8; cap];
    // Body bytes already read alongside the head start the first buffer.
    let from_buf = content_length.min(buf.len() - head_end);
    let mut filled = from_buf.min(cap);
    chunk[..filled].copy_from_slice(&buf[head_end..head_end + filled]);
    if from_buf > filled {
        // More arrived with the head than one buffer holds: write it as is.
        let head_part = buf[head_end + filled..head_end + from_buf].to_vec();
        let len = filled;
        // The first write hands back no buffer; the second hands back `chunk`.
        writer.write(chunk, len).await.map_err(|e| spool_failed(&e))?;
        let n = head_part.len();
        chunk = writer.write(head_part, n).await.map_err(|e| spool_failed(&e))?;
        chunk.resize(cap, 0);
        filled = 0;
    }
    // Everything past the body is the next pipelined request — keep it as the new `buf`.
    *buf = buf.split_off(head_end + from_buf);
    let mut written = from_buf - filled; // handed to the writer

    let mut clock = BodyClock::start(&conn.limits);
    // Linux, plain TCP: the rest of the body never passes through user space.
    #[cfg(target_os = "linux")]
    if written + filled < content_length {
        let head_bytes = filled;
        if head_bytes > 0 {
            chunk = writer.write(chunk, head_bytes).await.map_err(|e| spool_failed(&e))?;
            chunk.resize(cap, 0);
        }
        let file = writer.into_file().await.map_err(|e| spool_failed(&e))?;
        let at = (written + head_bytes) as u64;
        let left = content_length - written - head_bytes;
        match super::spool::splice_body(stream, file, at, left, conn, &mut clock).await? {
            super::spool::Spliced::Done => {
                spool.len = content_length as u64;
                return Ok(arrived(spool));
            }
            super::spool::Spliced::Unsupported(file) => {
                writer = super::spool::PoolWriter::new(file);
                written += head_bytes;
                filled = 0;
                // The writer appends; the file's cursor is at `written` already.
            }
        }
    }
    while written + filled < content_length {
        let n = read_body(stream, &mut chunk[filled..], conn.keep_alive.idle_timeout, &mut clock).await?;
        let take = (content_length - written - filled).min(n);
        if n > take {
            // Overshoot past the body belongs to the next request.
            buf.extend_from_slice(&chunk[filled + take..filled + n]);
        }
        filled += take;
        if filled == cap {
            chunk = writer.write(chunk, filled).await.map_err(|e| spool_failed(&e))?;
            chunk.resize(cap, 0);
            written += filled;
            filled = 0;
        }
    }
    if filled > 0 {
        writer.write(chunk, filled).await.map_err(|e| spool_failed(&e))?;
    }
    writer.finish().await.map_err(|e| spool_failed(&e))?;

    spool.len = content_length as u64;
    Ok(arrived(spool))
}

/// Read and decode a `Transfer-Encoding: chunked` body that starts at `head_end` in
/// `buf`. On return `buf` holds only the bytes after the body (a pipelined request).
pub(crate) async fn read_chunked_body<T: Transport>(
    stream: &mut T,
    buf: &mut Vec<u8>,
    head_end: usize,
    conn: &ConnConfig,
) -> Result<RequestBody, BodyFailure> {
    let upload = &conn.upload;
    let mut rest = buf.split_off(head_end);
    buf.clear();
    let mut dec = kernway_http::chunked::ChunkDecoder::new();
    let mut out = Vec::new();
    // Once the body outgrows memory: the spool (which owns the temp file) and
    // the open file it is being written through.
    let mut spooled: Option<(kernway_core::request::SpooledBody, std::fs::File)> = None;
    let mut clock = BodyClock::start(&conn.limits);
    let mut chunk = vec![0u8; conn.file_chunk.max(8 * 1024)];
    loop {
        dec.pull(&mut rest, &mut out)
            .map_err(|e| BodyFailure::Refuse(StatusCode::BAD_REQUEST, e.to_string()))?;
        let on_disk = spooled.as_ref().map_or(0, |(s, _)| s.len);
        if on_disk + out.len() as u64 > upload.max_upload_size {
            return Err(BodyFailure::Refuse(
                StatusCode::PAYLOAD_TOO_LARGE,
                "upload exceeds the configured maximum".into(),
            ));
        }
        // Past the in-memory threshold: move what we have to a temp file, then keep
        // appending there.
        if spooled.is_none() && out.len() > upload.max_inmemory_body {
            let spool = new_spool(conn);
            let file = create_spool_file(&spool).await.map_err(|e| spool_failed(&e))?;
            spooled = Some((spool, file));
        }
        if let Some((mut spool, file)) = spooled.take() {
            let file = if out.is_empty() {
                file
            } else {
                let data = std::mem::take(&mut out);
                if !grow_spool(&mut spool, data.len() as u64) {
                    return Err(spool_full());
                }
                spool.len += data.len() as u64;
                write_all_blocking(file, data).await.map_err(|e| spool_failed(&e))?
            };
            spooled = Some((spool, file));
        }
        if dec.is_done() {
            *buf = rest;
            return match spooled {
                None => Ok(RequestBody::Memory(out)),
                Some((spool, mut file)) => {
                    use std::io::Write;
                    rt_core::spawn_blocking(move || file.flush())
                        .await
                        .unwrap_or_else(|| Err(io::Error::other("blocking pool unavailable")))
                        .map_err(|e| spool_failed(&e))?;
                    Ok(RequestBody::Spooled(arrived(spool)))
                }
            };
        }
        let n = read_body(stream, &mut chunk, conn.keep_alive.idle_timeout, &mut clock).await?;
        rest.extend_from_slice(&chunk[..n]);
    }
}

/// Append `data` to `file` on the blocking pool, handing the file back to keep writing.
pub(crate) async fn write_all_blocking(file: std::fs::File, data: Vec<u8>) -> io::Result<std::fs::File> {
    use std::io::Write;
    match rt_core::spawn_blocking(move || {
        let mut file = file;
        file.write_all(&data).map(|()| file)
    })
    .await
    {
        Some(result) => result,
        None => Err(io::Error::other("blocking pool unavailable")),
    }
}

/// A unique temp-file path for a spooled upload (`<dir>/kernway-upload-<pid>-<nanos>-<n>.tmp`).
pub(crate) fn upload_temp_path(dir: &std::path::Path) -> std::path::PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    dir.join(format!(
        "kernway-upload-{}-{}-{}.tmp",
        std::process::id(),
        nanos,
        n
    ))
}

/// Default chunk size for streaming a file body, overridable with
/// [`AppBuilder::file_chunk_size`].
///
/// Measured, not guessed (see BENCHMARKS.md, `stream_chunk`): download throughput
/// climbs steeply with chunk size — the old 64 KiB sat at ~41% of peak, because
/// each chunk is a `spawn_blocking` hop whose overhead dominates when the chunk is
/// small — and peaks near 4 MiB before cache pressure drops it. 256 KiB is the
/// default: ~1.75× the throughput of 64 KiB while keeping per-connection memory
/// bounded (it multiplies by concurrency). A download-heavy server can raise it.
pub(crate) const FILE_CHUNK: usize = 256 * 1024;

/// Write a response. An in-memory body goes out in one buffer (head and bytes
/// coalesced); a [`Body::File`] streams — the head first, then the file in
/// bounded chunks, each read on the blocking pool so it never stalls the shard.
pub(crate) async fn write_response<T: Transport>(
    stream: &mut T,
    response: &mut Response,
    connection: Connection,
    is_head: bool,
    file_chunk: usize,
    write_timeout: Duration,
    stop: &mut rt_core::shutdown::Waiting,
) -> std::io::Result<u64> {
    // A HEAD gets exactly the headers a GET would — including the Content-Length
    // the body *would* have — and no body. `encode_head` takes the length
    // separately, so a File's length is sent without the File being read.
    if is_head {
        let head = encode_head(response, connection, response.body.len());
        return send(stream, &head, write_timeout).await.map(|()| 0);
    }
    match &response.body {
        Body::File { path, len, range } => {
            let head = encode_head(response, connection, response.body.len());
            send(stream, &head, write_timeout).await?;
            let total = range.map_or(*len, |(s, e)| e - s);
            return stream_file(stream, path.clone(), *range, *len, file_chunk, write_timeout).await.map(|()| total);
        }
        // `Upgrade` never reaches here (the connection loop hands it over first);
        // treated as an empty body rather than a panic.
        Body::Empty | Body::Bytes(_) | Body::Upgrade { .. } => {
            // Head and body go out in one `writev` — the body is sent straight from
            // the response, never copied into a coalesced buffer (a big saving for
            // large in-memory bodies), yet still one syscall so keep-alive responses
            // aren't split for Nagle to stall.
            let head = encode_head(response, connection, response.body.len());
            let body = response.body_bytes();
            return send_head_body(stream, &head, body, write_timeout).await.map(|()| body.len() as u64);
        }
        Body::Stream { .. } | Body::Chunked { .. } => {} // handled below with a fresh &mut borrow
    }
    // A streamed body, pulled chunk by chunk — nothing held whole in memory.
    // Compute the head first (immutable borrow of `response`), then take the
    // source by `&mut` for the pull loop.
    let chunked = matches!(response.body, Body::Chunked { .. });
    let head = if chunked {
        encode_head_chunked(response, connection)
    } else {
        encode_head(response, connection, response.body.len())
    };
    send(stream, &head, write_timeout).await?;
    let mut sent = 0u64;
    match &mut response.body {
        // Known length: chunks written raw (Content-Length is already on the wire).
        Body::Stream { source, .. } => {
            while let Some(chunk) = source.next().await? {
                send(stream, &chunk, write_timeout).await?;
                sent += chunk.len() as u64;
            }
        }
        // Open-ended: each chunk framed `<hex-len>\r\n<data>\r\n`, closed by `0\r\n\r\n`.
        // A live feed (SSE) may end itself when shutdown begins
        // (`BodyStream::on_shutdown`), so its client reconnects to the next
        // build at once; asked once, then the race stops.
        Body::Chunked { source } => {
            let mut watching = true;
            // Set when the stream ended itself for shutdown: send this, then end.
            let mut last = false;
            loop {
                let next = if !watching {
                    source.next().await?
                } else if let Some(next) = stop.until(source.next()).await {
                    next?
                } else {
                    watching = false;
                    match source.on_shutdown() {
                        Some(tail) => {
                            last = true;
                            Some(tail)
                        }
                        None => continue,
                    }
                };
                let Some(chunk) = next else { break };
                // A zero-length chunk would terminate the body early.
                if !chunk.is_empty() {
                    send(stream, format!("{:x}\r\n", chunk.len()).as_bytes(), write_timeout).await?;
                    send(stream, &chunk, write_timeout).await?;
                    send(stream, b"\r\n", write_timeout).await?;
                    sent += chunk.len() as u64;
                }
                if last {
                    break;
                }
            }
            send(stream, b"0\r\n\r\n", write_timeout).await?;
        }
        _ => {}
    }
    Ok(sent)
}

/// Stream a file (or a byte range of it) to the socket, chunk by chunk.
/// Memory is O(chunk), not O(file): one chunk buffer, reused.
///
/// A chunk already in the page cache is read right here on the shard
/// ([`rt_core::fs::read_at_nowait`]: Linux `preadv2(RWF_NOWAIT)`, which cannot
/// block). A chunk that would wait for the disk — and every chunk on a file
/// system or platform that cannot tell, such as a container's overlayfs — is
/// read on the blocking pool, into the same buffer. The open is on the pool
/// too. Before, every chunk made the pool round trip with a freshly zeroed
/// buffer, and on a hot file the hop cost more than the read.
///
/// Reading the next chunk on the pool while this one is written (double
/// buffering) was tried and measured slower (7.6 vs 8.9 GB/s): the extra pool
/// threads it keeps busy take CPU from the shards doing the socket writes.
///
/// The head — with its `Content-Length` — is already on the wire, so a read
/// failure mid-stream cannot be signalled in band; the connection is simply
/// closed (returning `Ok`, since there is nothing more to do).
pub(crate) async fn stream_file<T: Transport>(
    stream: &mut T,
    path: std::path::PathBuf,
    range: Option<(u64, u64)>,
    len: u64,
    file_chunk: usize,
    write_timeout: Duration,
) -> std::io::Result<()> {
    let start = range.map_or(0, |(s, _)| s);
    let total = range.map_or(len, |(s, e)| e - s);

    // Open on the blocking pool: an open can wait on the disk (or a network
    // file system) as long as a read can.
    let file = match rt_core::spawn_blocking(move || std::fs::File::open(&path)).await {
        Some(Ok(f)) => Arc::new(f),
        _ => return Ok(()), // open failed after the head went out — close
    };

    // What is in memory is sent on the shard — zero-copy where the transport
    // can, else read in place — and only cold ranges go to the blocking pool
    // (see rt_core::fs). The pool's read leaves its range cached, so a file
    // read once is served from memory from then on.
    let residency = rt_core::fs::Residency::new(&file, start + total);
    let cap = usize::try_from(total).unwrap_or(usize::MAX).min(file_chunk).max(1);
    let mut buf: Vec<u8> = Vec::new();
    let mut zero_copy = true;
    let mut offset = start;
    let mut remaining = total;
    while remaining > 0 {
        let left = usize::try_from(remaining).unwrap_or(usize::MAX);
        let hot = residency.resident(offset, left.min(HOT_WINDOW));
        if hot > 0 && zero_copy {
            match rt_core::timeout(write_timeout, stream.send_file(&file, offset, hot)).await {
                Ok(Ok(Some(0))) => break, // the file ended early
                Ok(Ok(Some(n))) => {
                    offset += n as u64;
                    remaining -= n as u64;
                    continue;
                }
                Ok(Ok(None)) => zero_copy = false, // not on this transport: buffers from here on
                Ok(Err(e)) => return Err(e),
                Err(_) => return Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "write timed out")),
            }
        }
        if buf.is_empty() {
            buf = vec![0u8; cap];
        }
        let got = if hot > 0 {
            let want = hot.min(cap);
            match rt_core::fs::read_at(&file, &mut buf[..want], offset) {
                Ok(n) => n,
                Err(_) => return Ok(()),
            }
        } else {
            let want = left.min(cap);
            match read_on_pool(&file, std::mem::take(&mut buf), want, offset).await {
                Some((owned, Ok(n))) => {
                    buf = owned;
                    n
                }
                _ => return Ok(()),
            }
        };
        if got == 0 {
            break; // EOF before the expected length — stop
        }
        send(stream, &buf[..got], write_timeout).await?;
        offset += got as u64;
        remaining -= got as u64;
    }
    Ok(())
}

/// The most a residency check covers at once (one `mincore` over 256 pages)
/// and the most one `sendfile` is offered: larger windows let one connection
/// hold the shard longer and measured worse tail latency (p99 77 vs 94 ms at 4 MiB).
const HOT_WINDOW: usize = 1024 * 1024;

/// A chunk read on the blocking pool: the buffer comes back with the result.
type PoolRead = (Vec<u8>, std::io::Result<usize>);

/// Start reading `want` bytes at `offset` into `buf` on the blocking pool.
pub(crate) fn read_on_pool(file: &Arc<std::fs::File>, mut buf: Vec<u8>, want: usize, offset: u64) -> rt_core::Blocking<PoolRead> {
    let file = Arc::clone(file);
    rt_core::spawn_blocking(move || {
        let got = read_full_at(&file, &mut buf[..want], offset);
        (buf, got)
    })
}

/// Read `buf.len()` bytes at `offset`, or fewer at end of file. Blocking.
fn read_full_at(file: &std::fs::File, buf: &mut [u8], offset: u64) -> std::io::Result<usize> {
    let mut got = 0;
    while got < buf.len() {
        #[cfg(unix)]
        let n = std::os::unix::fs::FileExt::read_at(file, &mut buf[got..], offset + got as u64);
        #[cfg(windows)]
        let n = std::os::windows::fs::FileExt::seek_read(file, &mut buf[got..], offset + got as u64);
        match n {
            Ok(0) => break,
            Ok(n) => got += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(got)
}


#[cfg(test)]
mod keep_alive_tests {
    use super::*;
    
    
    
    
    
    
    use std::sync::Arc;
    
    use std::time::{Duration, Instant};
    use di_core::AppContext;
    
    use kernway_core::{
        error::StatusCode,
        response::{Response, Upgraded},
    };
    
    
    use rt_core::Shutdown;
    
    use crate::{
        limits::ServerLimits,
        middleware::Middleware,
        router::Router,
    };
    
    
    
    
    
    
    use kernway_core::request::HttpVersion;
    use std::io::{Read, Write};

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
        // A live feed: one event, then nothing until shutdown ends it.
        router.add(
            "GET",
            "/live",
            sync_handler(|_req, _ctx| Response::new(StatusCode::OK).chunked(Box::new(Feed { sent: false }))),
        );
        // A download that keeps going through a shutdown: three slow chunks.
        router.add(
            "GET",
            "/slow",
            sync_handler(|_req, _ctx| Response::new(StatusCode::OK).chunked(Box::new(Slow(3)))),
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

    struct Feed {
        sent: bool,
    }
    impl kernway_core::response::BodyStream for Feed {
        fn next(&mut self) -> kernway_core::layer::BoxFuture<'_, std::io::Result<Option<Vec<u8>>>> {
            Box::pin(async move {
                if std::mem::replace(&mut self.sent, true) {
                    std::future::pending::<()>().await;
                }
                Ok(Some(b"event-1".to_vec()))
            })
        }
        fn on_shutdown(&mut self) -> Option<Vec<u8>> {
            Some(b"bye".to_vec())
        }
    }

    struct Slow(u8);
    impl kernway_core::response::BodyStream for Slow {
        fn next(&mut self) -> kernway_core::layer::BoxFuture<'_, std::io::Result<Option<Vec<u8>>>> {
            Box::pin(async move {
                if self.0 == 0 {
                    return Ok(None);
                }
                rt_core::sleep(Duration::from_millis(40)).await;
                self.0 -= 1;
                Ok(Some(format!("part{}", self.0).into_bytes()))
            })
        }
    }

    /// A deploy drains the old process: a live feed ends at once with its
    /// tail (its client reconnects to the new build), a download finishes.
    #[test]
    fn shutdown_ends_a_live_feed_but_not_a_download() {
        use std::io::{Read, Write};
        let read_until = |sock: &mut std::net::TcpStream, want: &str| {
            let mut got = Vec::new();
            let mut byte = [0u8; 1];
            while !String::from_utf8_lossy(&got).contains(want) {
                assert_eq!(sock.read(&mut byte).unwrap(), 1, "closed before {want:?}: {:?}", String::from_utf8_lossy(&got));
                got.push(byte[0]);
            }
        };
        let live = with_server_shutdown(KeepAliveConfig::default(), Shutdown::new(), move |mut sock, shutdown| {
            sock.write_all(b"GET /live HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
            read_until(&mut sock, "event-1\r\n");
            let started = std::time::Instant::now();
            shutdown.trigger();
            let mut rest = String::new();
            sock.read_to_string(&mut rest).unwrap();
            (rest, started.elapsed())
        });
        assert_eq!(live.0, "3\r\nbye\r\n0\r\n\r\n", "the tail, then the end of the body");
        assert!(live.1 < Duration::from_secs(2), "ended at once, not at the drain timeout: {:?}", live.1);

        let download = with_server_shutdown(KeepAliveConfig::default(), Shutdown::new(), move |mut sock, shutdown| {
            sock.write_all(b"GET /slow HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
            read_until(&mut sock, "\r\n\r\n");
            shutdown.trigger();
            let mut rest = String::new();
            sock.read_to_string(&mut rest).unwrap();
            rest
        });
        for part in ["part2", "part1", "part0"] {
            assert!(download.contains(part), "{download:?}");
        }
        assert!(download.ends_with("0\r\n\r\n"), "{download:?}");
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

    /// Every response says which release served it (KEP-0016), and a header
    /// the handler set itself is left alone.
    #[test]
    fn every_response_names_the_release_that_served_it() {
        let conn = ConnConfig {
            release: Some("1.4.2+3f9c2ab".into()),
            ..ConnConfig::new(KeepAliveConfig::default(), FILE_CHUNK, UploadConfig::default(), ServerLimits::default())
        };
        let (ok, missing) = serve_one(conn, Shutdown::new(), |mut sock, _| {
            sock.write_all(b"GET /ping HTTP/1.1\r\nhost: x\r\n\r\n").unwrap();
            let ok = read_one(&mut sock);
            sock.write_all(b"GET /nowhere HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n").unwrap();
            (ok, read_one(&mut sock))
        });
        for got in [&ok, &missing] {
            assert!(got.to_lowercase().contains("x-release: 1.4.2+3f9c2ab\r\n"), "{got:?}");
        }
        let plain = with_server(KeepAliveConfig::default(), |mut sock| {
            sock.write_all(b"GET /ping HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n").unwrap();
            read_one(&mut sock)
        });
        assert!(!plain.to_lowercase().contains("x-release"), "no release known, no header: {plain:?}");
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
        let conn = ConnConfig::new(keep_alive, FILE_CHUNK, UploadConfig::default(), ServerLimits::default());
        serve_one(conn, shutdown, client)
    }

    /// Serve one connection configured with `conn`.
    fn serve_one<T: Send + 'static>(
        conn: ConnConfig,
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
                Arc::new(conn),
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
    fn a_ballooned_read_buffer_shrinks_back_and_a_normal_one_is_left_alone() {
        let mut big = Vec::with_capacity(256 * 1024);
        big.extend_from_slice(b"GET / HTTP/1.1\r\n");
        settle_read_buf(&mut big);
        assert!(big.capacity() <= READ_BUF_KEEP && big.starts_with(b"GET /"), "{}", big.capacity());
        let mut normal = Vec::with_capacity(READ_CHUNK);
        let before = normal.as_ptr();
        settle_read_buf(&mut normal);
        assert_eq!(normal.as_ptr(), before, "no reallocation on the ordinary path");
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
}

#[cfg(all(test, unix))]
mod temp_file_tests {
    use super::create_private;

    fn scratch(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("kw-private-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn an_upload_file_is_readable_by_this_user_only() {
        use std::os::unix::fs::PermissionsExt;
        let dir = scratch("mode");
        let path = dir.join("upload.tmp");
        drop(create_private(&path).unwrap());
        assert_eq!(std::fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_name_someone_else_took_first_is_refused_not_followed() {
        let dir = scratch("symlink");
        let victim = dir.join("victim");
        std::fs::write(&victim, b"keep me").unwrap();
        let planted = dir.join("upload.tmp");
        std::os::unix::fs::symlink(&victim, &planted).unwrap();
        let err = create_private(&planted).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read(&victim).unwrap(), b"keep me");
        // A plain file planted there is refused too, not truncated.
        let taken = dir.join("taken.tmp");
        std::fs::write(&taken, b"theirs").unwrap();
        assert!(create_private(&taken).is_err());
        assert_eq!(std::fs::read(&taken).unwrap(), b"theirs");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
