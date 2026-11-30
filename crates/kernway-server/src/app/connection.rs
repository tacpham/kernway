//! A connection's life: keep-alive loop, request bodies (spooled uploads,
//!  chunked), protocol upgrades, and writing responses (KEP-0002).

use super::*;

#[allow(clippy::too_many_arguments)]
pub(super) async fn serve_connection(
    mut stream: AsyncTcpStream,
    router: Arc<Router>,
    context: Arc<AppContext>,
    middlewares: Arc<Vec<Arc<dyn Middleware>>>,
    static_files: Option<Arc<StaticFiles>>,
    keep_alive: KeepAliveConfig,
    file_chunk: usize,
    upload: Arc<UploadConfig>,
    shutdown: Shutdown,
) {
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
                        let response = Response::new(StatusCode(err.status()))
                            .content_type("text/plain")
                            .body(err.to_string().into_bytes());
                        let _ = stream.write_all(&encode_response(&response)).await;
                        return close(&mut stream);
                    }
                }
                // The idle timer covers waiting for the *first* byte of a request as
                // well as a stalled one mid-way, which is what a slowloris does.
                let read = rt_core::timeout(keep_alive.idle_timeout, stream.read(&mut chunk));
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
                    // Timed out, EOF, or a broken connection: nothing left to serve.
                    Err(_) | Ok(Ok(0)) | Ok(Err(_)) => return close(&mut stream),
                    Ok(Ok(n)) => buf.extend_from_slice(&chunk[..n]),
                }
            };

            if chunked {
                // A chunked body: decode it as it arrives — in memory up to
                // `max_inmemory_body`, spooled beyond that, refused past the ceiling.
                match read_chunked_body(&mut stream, &mut buf, head_end, &upload, file_chunk, keep_alive.idle_timeout).await {
                    Ok(body) => {
                        let mut request = head_req;
                        match body {
                            ChunkedBody::Memory(b) => request.body = b,
                            ChunkedBody::Spooled(s) => request.body_spool = Some(s),
                        }
                        (request, 0) // `buf` now holds only what follows the body
                    }
                    Err(ChunkedFailure::Refuse(status, why)) => {
                        let response = Response::new(status).content_type("text/plain").body(why.into_bytes());
                        let _ = stream.write_all(&encode_response(&response)).await;
                        return close(&mut stream);
                    }
                    Err(ChunkedFailure::Gone) => return close(&mut stream),
                }
            } else if content_length as u64 > upload.max_upload_size {
                // Refuse an oversized upload before reading (or spooling) any of its body.
                let response = Response::new(StatusCode::PAYLOAD_TOO_LARGE)
                    .content_type("text/plain")
                    .body(b"upload exceeds the configured maximum".to_vec());
                let _ = stream.write_all(&encode_response(&response)).await;
                return close(&mut stream);
            } else if content_length <= upload.max_inmemory_body {
                // Small body: finish buffering it in memory (the fast path).
                let total = head_end + content_length;
                while buf.len() < total {
                    match rt_core::timeout(keep_alive.idle_timeout, stream.read(&mut chunk)).await {
                        Err(_) | Ok(Ok(0)) | Ok(Err(_)) => return close(&mut stream),
                        Ok(Ok(n)) => buf.extend_from_slice(&chunk[..n]),
                    }
                }
                let mut request = head_req;
                request.body = buf[head_end..total].to_vec();
                (request, total)
            } else {
                // Large body: stream it to a temp file — memory stays O(chunk). This
                // drains the head+body from `buf`, leaving any pipelined tail.
                match spool_body(
                    &mut stream,
                    &mut buf,
                    head_end,
                    content_length,
                    &upload,
                    file_chunk,
                    keep_alive.idle_timeout,
                )
                .await
                {
                    Ok(spooled) => {
                        let mut request = head_req;
                        request.body_spool = Some(spooled);
                        (request, 0) // `buf` already drained by spool_body
                    }
                    Err(_) => return close(&mut stream),
                }
            }
        };

        // --- Answer it ---
        request.remote_addr = peer;
        served += 1;
        let client_wants_more = request.wants_keep_alive();
        // A server on its way out answers this request and says so, rather than
        // inviting the client to send another down a connection about to close
        // — the race that turns a rolling restart into stray 502s.
        let persist = keep_alive.enabled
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
            None => handle(request, &router, &context, &middlewares).await,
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
            if stream.write_all(&head).await.is_err() {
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
            // alive next to the WebSocket for the connection's lifetime.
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
        if write_response(&mut stream, &mut response, connection, is_head, file_chunk)
            .await
            .is_err()
        {
            return; // peer vanished mid-write; nothing to half-close
        }

        if !persist {
            return close(&mut stream);
        }

        // Drop this request's bytes; anything left is a pipelined next request
        // and must survive into the following iteration.
        buf.drain(..consumed);
    }
}

/// The read half of an upgraded connection, as `kernway-core` sees it.
pub(super) struct UpgradeReader(rt_net::stream::TcpReadHalf);

impl UpgradedRead for UpgradeReader {
    fn read<'a>(&'a mut self, buf: &'a mut [u8]) -> BoxFuture<'a, io::Result<usize>> {
        Box::pin(self.0.read(buf))
    }
}

/// The write half of an upgraded connection, as `kernway-core` sees it.
pub(super) struct UpgradeWriter(rt_net::stream::TcpWriteHalf);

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
pub(super) fn close(stream: &mut AsyncTcpStream) {
    let _ = stream.shutdown(std::net::Shutdown::Write);
}

/// Stream a request body from the socket straight to a temporary file, in `file_chunk`
/// reads, each file write on the blocking pool so the shard never stalls. Memory is
/// O(chunk), not O(body) — the inbound mirror of [`stream_file`].
///
/// Consumes the head and exactly `content_length` body bytes from `buf`, leaving any
/// pipelined bytes of the *next* request at the front of `buf`.
pub(super) async fn spool_body(
    stream: &mut AsyncTcpStream,
    buf: &mut Vec<u8>,
    head_end: usize,
    content_length: usize,
    upload: &UploadConfig,
    file_chunk: usize,
    idle_timeout: Duration,
) -> io::Result<kernway_core::request::SpooledBody> {
    use std::io::Write; // for `file.flush()` on the blocking pool
    let blocking_gone = || io::Error::other("blocking pool unavailable");
    let path = upload_temp_path(&upload.temp_dir);

    // Create the temp file on the blocking pool.
    let mut file = {
        let path = path.clone();
        match rt_core::spawn_blocking(move || std::fs::File::create(&path)).await {
            Some(result) => result?,
            None => return Err(blocking_gone()),
        }
    };

    let mut written = 0usize;

    // Body bytes already read alongside the head go to the file first.
    let body_have = buf.len() - head_end;
    let from_buf = content_length.min(body_have);
    if from_buf > 0 {
        let data = buf[head_end..head_end + from_buf].to_vec();
        file = write_all_blocking(file, data).await?;
        written += from_buf;
    }
    // Everything past the body is the next pipelined request — keep it as the new `buf`.
    *buf = buf.split_off(head_end + from_buf);

    // Stream the rest of the body from the socket.
    let mut chunk = vec![0u8; file_chunk];
    while written < content_length {
        let n = match rt_core::timeout(idle_timeout, stream.read(&mut chunk)).await {
            Ok(Ok(n)) => n,
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "upload stalled or closed",
                ))
            }
        };
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "connection closed mid-upload",
            ));
        }
        let take = (content_length - written).min(n);
        file = write_all_blocking(file, chunk[..take].to_vec()).await?;
        written += take;
        if n > take {
            // Overshoot past the body belongs to the next request.
            buf.extend_from_slice(&chunk[take..n]);
        }
    }

    // Flush before a handler is handed the path.
    match rt_core::spawn_blocking(move || file.flush()).await {
        Some(result) => result?,
        None => return Err(blocking_gone()),
    }

    Ok(kernway_core::request::SpooledBody {
        path,
        len: content_length as u64,
    })
}

/// A decoded chunked request body.
pub(super) enum ChunkedBody {
    Memory(Vec<u8>),
    Spooled(kernway_core::request::SpooledBody),
}

/// Why a chunked body could not be read.
pub(super) enum ChunkedFailure {
    /// Answer with this status and close.
    Refuse(StatusCode, String),
    /// The client went away or stalled: just close.
    Gone,
}

/// Read and decode a `Transfer-Encoding: chunked` body that starts at `head_end` in
/// `buf`. On return `buf` holds only the bytes after the body (a pipelined request).
pub(super) async fn read_chunked_body(
    stream: &mut AsyncTcpStream,
    buf: &mut Vec<u8>,
    head_end: usize,
    upload: &UploadConfig,
    file_chunk: usize,
    idle_timeout: Duration,
) -> Result<ChunkedBody, ChunkedFailure> {
    let mut rest = buf.split_off(head_end);
    buf.clear();
    let mut dec = kernway_http::chunked::ChunkDecoder::new();
    let mut out = Vec::new();
    // Bytes already written to the spool file (once there is one).
    let mut spooled: u64 = 0;
    let mut file: Option<(std::fs::File, std::path::PathBuf)> = None;
    let mut chunk = vec![0u8; file_chunk.max(8 * 1024)];
    loop {
        dec.pull(&mut rest, &mut out).map_err(|e| ChunkedFailure::Refuse(StatusCode::BAD_REQUEST, e.to_string()))?;
        if spooled + out.len() as u64 > upload.max_upload_size {
            return Err(ChunkedFailure::Refuse(StatusCode::PAYLOAD_TOO_LARGE, "upload exceeds the configured maximum".into()));
        }
        // Past the in-memory threshold: move what we have to a temp file, then keep
        // appending there.
        if file.is_none() && out.len() > upload.max_inmemory_body {
            let path = upload_temp_path(&upload.temp_dir);
            let p2 = path.clone();
            let f = match rt_core::spawn_blocking(move || std::fs::File::create(&p2)).await {
                Some(Ok(f)) => f,
                _ => return Err(ChunkedFailure::Gone),
            };
            file = Some((f, path));
        }
        if let Some((f, path)) = file.take() {
            let f = if out.is_empty() {
                f
            } else {
                let data = std::mem::take(&mut out);
                spooled += data.len() as u64;
                write_all_blocking(f, data).await.map_err(|_| ChunkedFailure::Gone)?
            };
            file = Some((f, path));
        }
        if dec.is_done() {
            *buf = rest;
            return match file {
                None => Ok(ChunkedBody::Memory(out)),
                Some((mut f, path)) => {
                    use std::io::Write;
                    match rt_core::spawn_blocking(move || f.flush()).await {
                        Some(Ok(())) => Ok(ChunkedBody::Spooled(kernway_core::request::SpooledBody { path, len: spooled })),
                        _ => Err(ChunkedFailure::Gone),
                    }
                }
            };
        }
        match rt_core::timeout(idle_timeout, stream.read(&mut chunk)).await {
            Ok(Ok(n)) if n > 0 => rest.extend_from_slice(&chunk[..n]),
            _ => return Err(ChunkedFailure::Gone),
        }
    }
}

/// Append `data` to `file` on the blocking pool, handing the file back to keep writing.
pub(super) async fn write_all_blocking(file: std::fs::File, data: Vec<u8>) -> io::Result<std::fs::File> {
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
pub(super) fn upload_temp_path(dir: &std::path::Path) -> std::path::PathBuf {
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
pub(super) const FILE_CHUNK: usize = 256 * 1024;

/// Write a response. An in-memory body goes out in one buffer (head and bytes
/// coalesced); a [`Body::File`] streams — the head first, then the file in
/// bounded chunks, each read on the blocking pool so it never stalls the shard.
pub(super) async fn write_response(
    stream: &mut AsyncTcpStream,
    response: &mut Response,
    connection: Connection,
    is_head: bool,
    file_chunk: usize,
) -> std::io::Result<()> {
    // A HEAD gets exactly the headers a GET would — including the Content-Length
    // the body *would* have — and no body. `encode_head` takes the length
    // separately, so a File's length is sent without the File being read.
    if is_head {
        let head = encode_head(response, connection, response.body.len());
        return stream.write_all(&head).await;
    }
    match &response.body {
        Body::File { path, len, range } => {
            let head = encode_head(response, connection, response.body.len());
            stream.write_all(&head).await?;
            return stream_file(stream, path.clone(), *range, *len, file_chunk).await;
        }
        // `Upgrade` never reaches here (the connection loop hands it over first);
        // treated as an empty body rather than a panic.
        Body::Empty | Body::Bytes(_) | Body::Upgrade { .. } => {
            // Head and body go out in one `writev` — the body is sent straight from
            // the response, never copied into a coalesced buffer (a big saving for
            // large in-memory bodies), yet still one syscall so keep-alive responses
            // aren't split for Nagle to stall.
            let head = encode_head(response, connection, response.body.len());
            return stream.write_head_body(&head, response.body_bytes()).await;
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
    stream.write_all(&head).await?;
    match &mut response.body {
        // Known length: chunks written raw (Content-Length is already on the wire).
        Body::Stream { source, .. } => {
            while let Some(chunk) = source.next().await? {
                stream.write_all(&chunk).await?;
            }
        }
        // Open-ended: each chunk framed `<hex-len>\r\n<data>\r\n`, closed by `0\r\n\r\n`.
        Body::Chunked { source } => {
            while let Some(chunk) = source.next().await? {
                if chunk.is_empty() {
                    continue; // a zero-length chunk would terminate the body early
                }
                stream.write_all(format!("{:x}\r\n", chunk.len()).as_bytes()).await?;
                stream.write_all(&chunk).await?;
                stream.write_all(b"\r\n").await?;
            }
            stream.write_all(b"0\r\n\r\n").await?;
        }
        _ => {}
    }
    Ok(())
}
