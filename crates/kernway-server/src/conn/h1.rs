//! HTTP/1.1 on one connection: read a request (head, then body — in memory,
//! spooled, or chunked), dispatch it, write the response, repeat while the
//! connection is kept alive.

use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

use di_core::AppContext;
use kernway_core::{
    error::StatusCode,
    response::{Body, Response, Upgraded, UpgradedRead, UpgradedWrite},
};
use kernway_http::{
    encode_head, encode_head_chunked, encode_response, parse_head, Connection, ParsedHead,
};
use kernway_static::StaticFiles;
use rt_core::Shutdown;
use rt_net::AsyncTcpStream;

use crate::{
    limits::BodyClock,
    middleware::Middleware,
    router::Router,
};
use kernway_core::layer::BoxFuture;
use crate::app::*;
use crate::conn::*;
use crate::dispatch::*;
use crate::static_serve::*;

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
/// - [`KeepAliveConfig::max_requests`] — requests per connection, so buffers
///   and per-connection state are eventually reclaimed.
pub(crate) async fn serve_connection(
    mut stream: AsyncTcpStream,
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
    // The peer address is per-connection; stamp it on each request so the app can
    // resolve the real client (directly, or via forwarded headers behind a proxy).
    let peer = stream.peer_addr().ok();

    loop {
        // --- Read the head, then the body (small → memory, large → temp file) ---
        let (mut request, consumed) = {
            // The head deadline runs from the request's first byte. Bytes left
            // over from the last request (pipelining) are that first byte.
            let mut head_started = (!buf.is_empty()).then(Instant::now);
            // Read until the head (request line + headers) is buffered. The body is
            // handled separately below, so a multi-GB upload never grows this buffer.
            let (head_req, head_end, content_length, chunked) = loop {
                match parse_head(&buf) {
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
                        return refuse(&mut stream, StatusCode(err.status()), &err.to_string(), write_timeout).await;
                    }
                }
                // Each pause is bounded by the idle timeout; once the head has
                // started, the whole head is bounded too.
                let wait = match head_started {
                    None => keep_alive.idle_timeout,
                    Some(started) => match limits.head_timeout.checked_sub(started.elapsed()) {
                        Some(left) if !left.is_zero() => left.min(keep_alive.idle_timeout),
                        _ => return refuse(&mut stream, StatusCode(408), "request head took too long", write_timeout).await,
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
                    match rt_core::until_shutdown(&shutdown, read).await {
                        Some(read) => read,
                        None => return close(&mut stream),
                    }
                } else {
                    read.await
                };
                match read {
                    // Out of time with a head part-way in: say why.
                    Err(_) if head_started.is_some_and(|s| s.elapsed() >= limits.head_timeout) => {
                        return refuse(&mut stream, StatusCode(408), "request head took too long", write_timeout).await;
                    }
                    // Idle, EOF, or a broken connection: nothing left to serve.
                    Err(_) | Ok(Ok(0)) | Ok(Err(_)) => return close(&mut stream),
                    Ok(Ok(n)) => {
                        head_started.get_or_insert_with(Instant::now);
                        buf.extend_from_slice(&chunk[..n]);
                    }
                }
            };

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
                    }
                    (request, consumed)
                }
                Err(BodyFailure::Refuse(status, why)) => {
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

        // Captured before the match: a `None` from `try_static` moves `request`
        // into `handle`, so the method must be read first.
        let is_head = request.method.eq_ignore_ascii_case("HEAD");

        // A static-file hit is served from the blocking pool so the read never
        // stalls this shard; a miss (no root configured, an unsupported method, a
        // route claims the path, or no such file) falls through to the router.
        let mut response = match try_static(static_files.as_deref(), &router, &request).await {
            Some(file_response) => file_response,
            None => match limits.request_timeout {
                None => handle(request, &router, &context, &middlewares).await,
                // Dropping the handler future at the deadline is safe for the
                // framework's own clients: a pooled connection caught mid-call
                // is discarded, not returned to the pool.
                Some(limit) => match rt_core::timeout(limit, handle(request, &router, &context, &middlewares)).await {
                    Ok(response) => response,
                    Err(_) => {
                        kernway_log::warn!(
                            target: "kernway_server",
                            "a handler ran past the request timeout ({limit:?}); answered 503"
                        );
                        persist = false;
                        Response::new(StatusCode::SERVICE_UNAVAILABLE)
                            .content_type("text/plain")
                            .body(b"the request took too long".to_vec())
                    }
                },
            },
        };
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
            if send(&mut stream, &head, write_timeout).await.is_err() {
                return;
            }
            let buffered = buf.get(consumed..).map(<[u8]>::to_vec).unwrap_or_default();
            // The upgraded connection may live for hours: give the HTTP read
            // buffers back to the shard's pool now instead of pinning them
            // (2 x READ_CHUNK) for its whole lifetime.
            drop(buf);
            drop(chunk);
            let (reader, writer) = stream.into_split();
            // Run the new protocol as its own task on this shard and let this
            // HTTP task end: awaiting it here would keep the whole suspended
            // `serve_connection` future (its locals and state machine, ~2 KiB)
            // alive next to the WebSocket for the connection's lifetime. The
            // socket's connection count travels with its halves.
            rt_core::spawn(on_upgrade(Upgraded {
                reader: Box::new(UpgradeReader(reader)),
                writer: Box::new(UpgradeWriter(writer)),
                buffered,
                remote_addr: peer,
            }));
            return;
        }

        let connection = if persist {
            Connection::KeepAlive
        } else {
            Connection::Close
        };
        if write_response(&mut stream, &mut response, connection, is_head, conn.file_chunk, write_timeout)
            .await
            .is_err()
        {
            return; // peer vanished or stopped reading mid-write; nothing to half-close
        }

        if !persist {
            return close(&mut stream);
        }

        // Drop this request's bytes; anything left is a pipelined next request
        // and must survive into the following iteration.
        buf.drain(..consumed);
    }
}

/// Answer with `status` and a plain-text reason, then close: what follows on
/// this connection can no longer be trusted (or waited for).
pub(crate) async fn refuse(stream: &mut AsyncTcpStream, status: StatusCode, why: &str, write_timeout: Duration) {
    let response = Response::new(status)
        .content_type("text/plain")
        .body(why.as_bytes().to_vec());
    let _ = send(stream, &encode_response(&response), write_timeout).await;
    close(stream);
}

/// The read half of an upgraded connection, as `kernway-core` sees it.
pub(crate) struct UpgradeReader(rt_net::stream::TcpReadHalf);

impl UpgradedRead for UpgradeReader {
    fn read<'a>(&'a mut self, buf: &'a mut [u8]) -> BoxFuture<'a, io::Result<usize>> {
        Box::pin(self.0.read(buf))
    }
}

/// The write half of an upgraded connection, as `kernway-core` sees it.
pub(crate) struct UpgradeWriter(rt_net::stream::TcpWriteHalf);

impl UpgradedWrite for UpgradeWriter {
    fn write_all<'a>(&'a mut self, buf: &'a [u8]) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(self.0.write_all(buf))
    }

    fn write_all_vectored<'a>(&'a mut self, bufs: &'a [&'a [u8]]) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(self.0.write_all_vectored(bufs))
    }

    fn shutdown(&mut self) {
        let _ = self.0.shutdown(std::net::Shutdown::Write);
    }
}

/// Half-close the write side so the peer sees EOF at once instead of waiting on
/// its own timeout for the `connection: close` we announced.
pub(crate) fn close(stream: &mut AsyncTcpStream) {
    let _ = stream.shutdown(std::net::Shutdown::Write);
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
pub(crate) async fn send(stream: &mut AsyncTcpStream, mut bytes: &[u8], deadline: Duration) -> io::Result<()> {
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
pub(crate) async fn send_head_body(stream: &mut AsyncTcpStream, head: &[u8], body: &[u8], deadline: Duration) -> io::Result<()> {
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
pub(crate) async fn read_body(
    stream: &mut AsyncTcpStream,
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
    }
}

/// Create the spool's temp file on the blocking pool.
pub(crate) async fn create_spool_file(spool: &kernway_core::request::SpooledBody) -> io::Result<std::fs::File> {
    let path = spool.path.clone();
    rt_core::spawn_blocking(move || std::fs::File::create(&path))
        .await
        .unwrap_or_else(|| Err(io::Error::other("blocking pool unavailable")))
}

/// Claim `more` bytes of the server-wide spool budget for `spool`.
pub(crate) fn grow_spool(spool: &mut kernway_core::request::SpooledBody, more: u64) -> bool {
    spool.lease.as_mut().is_none_or(|lease| lease.try_grow(more))
}

/// Stream a request body from the socket straight to a temporary file, in `file_chunk`
/// reads, each file write on the blocking pool so the shard never stalls. Memory is
/// O(chunk), not O(body) — the inbound mirror of [`stream_file`].
///
/// Consumes the head and exactly `content_length` body bytes from `buf`, leaving any
/// pipelined bytes of the *next* request at the front of `buf`.
pub(crate) async fn spool_body(
    stream: &mut AsyncTcpStream,
    buf: &mut Vec<u8>,
    head_end: usize,
    content_length: usize,
    conn: &ConnConfig,
) -> Result<kernway_core::request::SpooledBody, BodyFailure> {
    use std::io::Write; // for `file.flush()` on the blocking pool
    let mut spool = new_spool(conn);
    // The length is known up front, so claim it all before reading any of it.
    if !grow_spool(&mut spool, content_length as u64) {
        return Err(spool_full());
    }
    let mut file = create_spool_file(&spool).await.map_err(|e| spool_failed(&e))?;

    let mut written = 0usize;

    // Body bytes already read alongside the head go to the file first.
    let body_have = buf.len() - head_end;
    let from_buf = content_length.min(body_have);
    if from_buf > 0 {
        let data = buf[head_end..head_end + from_buf].to_vec();
        file = write_all_blocking(file, data).await.map_err(|e| spool_failed(&e))?;
        written += from_buf;
    }
    // Everything past the body is the next pipelined request — keep it as the new `buf`.
    *buf = buf.split_off(head_end + from_buf);

    // Stream the rest of the body from the socket.
    let mut clock = BodyClock::start(&conn.limits);
    let mut chunk = vec![0u8; conn.file_chunk];
    while written < content_length {
        let n = read_body(stream, &mut chunk, conn.keep_alive.idle_timeout, &mut clock).await?;
        let take = (content_length - written).min(n);
        file = write_all_blocking(file, chunk[..take].to_vec())
            .await
            .map_err(|e| spool_failed(&e))?;
        written += take;
        if n > take {
            // Overshoot past the body belongs to the next request.
            buf.extend_from_slice(&chunk[take..n]);
        }
    }

    // Flush before a handler is handed the path.
    rt_core::spawn_blocking(move || file.flush())
        .await
        .unwrap_or_else(|| Err(io::Error::other("blocking pool unavailable")))
        .map_err(|e| spool_failed(&e))?;

    spool.len = content_length as u64;
    Ok(spool)
}

/// Read and decode a `Transfer-Encoding: chunked` body that starts at `head_end` in
/// `buf`. On return `buf` holds only the bytes after the body (a pipelined request).
pub(crate) async fn read_chunked_body(
    stream: &mut AsyncTcpStream,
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
                    Ok(RequestBody::Spooled(spool))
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
pub(crate) async fn write_response(
    stream: &mut AsyncTcpStream,
    response: &mut Response,
    connection: Connection,
    is_head: bool,
    file_chunk: usize,
    write_timeout: Duration,
) -> std::io::Result<()> {
    // A HEAD gets exactly the headers a GET would — including the Content-Length
    // the body *would* have — and no body. `encode_head` takes the length
    // separately, so a File's length is sent without the File being read.
    if is_head {
        let head = encode_head(response, connection, response.body.len());
        return send(stream, &head, write_timeout).await;
    }
    match &response.body {
        Body::File { path, len, range } => {
            let head = encode_head(response, connection, response.body.len());
            send(stream, &head, write_timeout).await?;
            return stream_file(stream, path.clone(), *range, *len, file_chunk, write_timeout).await;
        }
        // `Upgrade` never reaches here (the connection loop hands it over first);
        // treated as an empty body rather than a panic.
        Body::Empty | Body::Bytes(_) | Body::Upgrade { .. } => {
            // Head and body go out in one `writev` — the body is sent straight from
            // the response, never copied into a coalesced buffer (a big saving for
            // large in-memory bodies), yet still one syscall so keep-alive responses
            // aren't split for Nagle to stall.
            let head = encode_head(response, connection, response.body.len());
            return send_head_body(stream, &head, response.body_bytes(), write_timeout).await;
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
    match &mut response.body {
        // Known length: chunks written raw (Content-Length is already on the wire).
        Body::Stream { source, .. } => {
            while let Some(chunk) = source.next().await? {
                send(stream, &chunk, write_timeout).await?;
            }
        }
        // Open-ended: each chunk framed `<hex-len>\r\n<data>\r\n`, closed by `0\r\n\r\n`.
        Body::Chunked { source } => {
            while let Some(chunk) = source.next().await? {
                if chunk.is_empty() {
                    continue; // a zero-length chunk would terminate the body early
                }
                send(stream, format!("{:x}\r\n", chunk.len()).as_bytes(), write_timeout).await?;
                send(stream, &chunk, write_timeout).await?;
                send(stream, b"\r\n", write_timeout).await?;
            }
            send(stream, b"0\r\n\r\n", write_timeout).await?;
        }
        _ => {}
    }
    Ok(())
}

/// Stream a file (or a byte range of it) to the socket, chunk by chunk. Each
/// open, seek, and read runs on the blocking pool via `spawn_blocking`; only the
/// socket write is on the shard. Memory is O(chunk), not O(file).
///
/// The head — with its `Content-Length` — is already on the wire, so a read
/// failure mid-stream cannot be signalled in band; the connection is simply
/// closed (returning `Ok`, since there is nothing more to do).
pub(crate) async fn stream_file(
    stream: &mut AsyncTcpStream,
    path: std::path::PathBuf,
    range: Option<(u64, u64)>,
    len: u64,
    file_chunk: usize,
    write_timeout: Duration,
) -> std::io::Result<()> {
    use std::io::{Read, Seek, SeekFrom};

    let start = range.map_or(0, |(s, _)| s);
    let total = range.map_or(len, |(s, e)| e - s);

    // Open and seek on the blocking pool.
    let opened = rt_core::spawn_blocking(move || {
        let mut f = std::fs::File::open(&path)?;
        if start > 0 {
            f.seek(SeekFrom::Start(start))?;
        }
        std::io::Result::Ok(f)
    })
    .await;
    let mut file = match opened {
        Some(Ok(f)) => f,
        _ => return Ok(()), // open failed after the head went out — close
    };

    let mut remaining = total;
    while remaining > 0 {
        let want = remaining.min(file_chunk as u64) as usize;
        // Read one chunk on the blocking pool; move the file in and back out.
        let read = rt_core::spawn_blocking(move || {
            let mut buf = vec![0u8; want];
            let mut got = 0;
            while got < buf.len() {
                match file.read(&mut buf[got..])? {
                    0 => break, // EOF
                    n => got += n,
                }
            }
            buf.truncate(got);
            std::io::Result::Ok((buf, file))
        })
        .await;
        let (chunk, returned) = match read {
            Some(Ok(x)) => x,
            _ => return Ok(()),
        };
        if chunk.is_empty() {
            break; // EOF before the expected length — stop
        }
        file = returned;
        send(stream, &chunk, write_timeout).await?;
        remaining -= chunk.len() as u64;
    }
    Ok(())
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
                Arc::new(ConnConfig::new(keep_alive, FILE_CHUNK, UploadConfig::default(), ServerLimits::default())),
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
}
