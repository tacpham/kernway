//! HTTP Response abstraction.

use crate::error::StatusCode;
use crate::fields::Headers;
use crate::layer::BoxFuture;
use std::path::PathBuf;

/// An async source of body byte-chunks — a response whose bytes are not all in
/// memory or on disk (a proxied upstream, a live feed). [`next`](BodyStream::next)
/// yields the next chunk, `Ok(None)` at the end; an `Err` ends the stream. The
/// connection task pulls chunks and writes them, so memory stays O(chunk).
///
/// **Not `Send`** — the stream is created and polled on one shard (the
/// connection's), so it may hold a `!Send` resource such as a per-core Redis
/// subscription feeding a live SSE response.
pub trait BodyStream {
    /// The next body chunk, or `None` when the stream is exhausted.
    fn next(&mut self) -> BoxFuture<'_, std::io::Result<Option<Vec<u8>>>>;

    /// The server has begun to shut down — a deploy handing over to a new
    /// build (KEP-0015), or a stop — while this open-ended (chunked) body is
    /// still streaming. `Some(tail)`: send `tail` and end the body now, so a
    /// live feed's client reconnects (to the new build) at once instead of
    /// being held until the drain timeout cuts it. `None` (the default): keep
    /// streaming — a download must finish.
    fn on_shutdown(&mut self) -> Option<Vec<u8>> {
        None
    }
}

/// The read side of a connection taken over after `101 Switching Protocols`.
///
/// Implemented by the server's transport; kept as a trait so `kernway-core`
/// needs no runtime dependency. **Not `Send`** — it lives on the connection's shard.
pub trait UpgradedRead {
    /// Read into `buf`; `Ok(0)` means the peer closed its side.
    fn read<'a>(&'a mut self, buf: &'a mut [u8]) -> BoxFuture<'a, std::io::Result<usize>>;
}

/// The write side of a connection taken over after `101 Switching Protocols`.
pub trait UpgradedWrite {
    /// Write the whole buffer.
    fn write_all<'a>(&'a mut self, buf: &'a [u8]) -> BoxFuture<'a, std::io::Result<()>>;
    /// Write every buffer, in order, as if concatenated — ideally with vectored
    /// writes (`writev`), so many queued frames, including shared broadcast
    /// buffers, go out in one syscall without being copied together first.
    ///
    /// The default concatenates and calls [`write_all`](Self::write_all); a
    /// transport overrides it with real vectored I/O.
    fn write_all_vectored<'a>(
        &'a mut self,
        bufs: &'a [&'a [u8]],
    ) -> BoxFuture<'a, std::io::Result<()>> {
        Box::pin(async move {
            let joined = bufs.concat();
            self.write_all(&joined).await
        })
    }
    /// Half-close the write direction (the peer sees EOF).
    fn shutdown(&mut self);
}

/// A connection handed to an upgrade handler — see [`Response::upgrade`].
///
/// The two halves can be driven by two tasks at once (one reading, one
/// writing), which is what a full-duplex protocol like WebSocket needs.
pub struct Upgraded {
    /// Reading half.
    pub reader: Box<dyn UpgradedRead>,
    /// Writing half.
    pub writer: Box<dyn UpgradedWrite>,
    /// Bytes the server already read past the upgrade request — the start of the
    /// new protocol's stream. Consume these before reading from `reader`.
    pub buffered: Vec<u8>,
    /// The peer address, when known.
    pub remote_addr: Option<std::net::SocketAddr>,
}

/// The task run on a connection after a `101` — owns the connection until it ends.
pub type OnUpgrade = Box<dyn FnOnce(Upgraded) -> BoxFuture<'static, ()>>;

/// A response body: bytes in memory, or a file the connection task streams.
///
/// Per [KEP-0002]. The common case is `Bytes` — what every `IntoResponse`
/// produces. `File` lets a handler name a file instead of carrying its contents,
/// so a large download is not read whole into memory: the async connection task
/// reads it in bounded chunks off the blocking pool.
///
/// [KEP-0002]: https://github.com/tacpham/kernway/blob/main/docs/kep/0002-response-body.md
pub enum Body {
    /// No body — a `HEAD` response, a `204`, a `304`.
    Empty,
    /// Bytes already in memory. What handlers and `IntoResponse` produce.
    Bytes(Vec<u8>),
    /// A file to stream. `len` is the full file size; `range`, when set, is the
    /// half-open byte interval `[start, end)` to send for a `206`.
    File {
        /// Path to the file, resolved and safety-checked by the caller.
        path: PathBuf,
        /// Full file length, for `Content-Length` and range arithmetic.
        len: u64,
        /// The byte interval to send, for a partial response; `None` sends all.
        range: Option<(u64, u64)>,
    },
    /// A streamed body pulled from an async source (a proxied upstream). `len` is
    /// the total `Content-Length` (known from the upstream), so it streams framed
    /// with keep-alive — the connection task pulls chunks off `source` and writes
    /// them, never holding the whole body.
    Stream {
        /// Total body length, for `Content-Length`.
        len: u64,
        /// The async chunk source.
        source: Box<dyn BodyStream>,
    },
    /// An **open-ended** streamed body of unknown length, framed with
    /// `Transfer-Encoding: chunked` (RFC 9112 §7.1) — for a live feed like
    /// Server-Sent Events, where the server keeps pushing until the client
    /// disconnects. Keep-alive is preserved: the terminating `0\r\n\r\n` closes
    /// the body, not the connection.
    Chunked {
        /// The async chunk source; each `next()` is one chunk, `None` ends it.
        source: Box<dyn BodyStream>,
    },
    /// **Protocol switch** (RFC 9110 §15.2.2): after a `101 Switching Protocols`
    /// head, the connection leaves HTTP and is handed to `on_upgrade` — how a
    /// WebSocket handshake hands its socket over. No HTTP body is written.
    Upgrade {
        /// The task that takes the connection over.
        on_upgrade: OnUpgrade,
    },
}

impl std::fmt::Debug for Body {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Body::Empty => f.write_str("Empty"),
            Body::Bytes(b) => write!(f, "Bytes({} bytes)", b.len()),
            Body::File { path, len, range } => f
                .debug_struct("File")
                .field("path", path)
                .field("len", len)
                .field("range", range)
                .finish(),
            Body::Stream { len, .. } => write!(f, "Stream({len} bytes)"),
            Body::Chunked { .. } => f.write_str("Chunked(open-ended)"),
            Body::Upgrade { .. } => f.write_str("Upgrade"),
        }
    }
}

impl Body {
    /// The number of bytes this body will write — the `Content-Length`.
    ///
    /// For a `File` with a range, that is the range width, not the file size.
    #[must_use]
    pub fn len(&self) -> u64 {
        match self {
            Body::Empty => 0,
            Body::Bytes(b) => b.len() as u64,
            Body::File { len, range, .. } => range.map_or(*len, |(s, e)| e - s),
            Body::Stream { len, .. } => *len,
            // Open-ended: length is unknown; it is framed chunked, not by length.
            Body::Chunked { .. } => 0,
            // A protocol switch has no HTTP body.
            Body::Upgrade { .. } => 0,
        }
    }

    /// Whether the body writes no bytes.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Raw HTTP response — implementation-agnostic.
#[derive(Debug)]
pub struct Response {
    /// Status line code.
    pub status: StatusCode,
    /// Response headers. A [`Headers`] (one-buffer), not a `HashMap` — a response
    /// sets a few short-keyed headers and the encoder iterates them once and
    /// sizes its buffer from [`Headers::byte_len`] in O(1). See KEP-0000 §2.
    pub headers: Headers,
    /// Response body — bytes, a file, or empty.
    pub body: Body,
}

impl Response {
    /// Create an empty response with a status code.
    pub fn new(status: StatusCode) -> Self {
        Self {
            status,
            headers: Headers::new(),
            body: Body::Empty,
        }
    }

    /// Set the body to bytes in memory.
    pub fn body(mut self, body: impl Into<Vec<u8>>) -> Self {
        self.body = Body::Bytes(body.into());
        self
    }

    /// Set the body to a file the connection task will stream. `len` is the full
    /// file size; the read happens later, off the request path.
    pub fn file(mut self, path: impl Into<PathBuf>, len: u64) -> Self {
        self.body = Body::File {
            path: path.into(),
            len,
            range: None,
        };
        self
    }

    /// The in-memory body bytes, or an empty slice for `Empty`/`File`.
    ///
    /// A convenience for reading a `Bytes` body (tests, middleware). A `File`
    /// body has no bytes in memory, so this returns `&[]` for it — use the
    /// `Body::File` fields to stream.
    #[must_use]
    pub fn body_bytes(&self) -> &[u8] {
        match &self.body {
            Body::Bytes(b) => b,
            Body::Empty
            | Body::File { .. }
            | Body::Stream { .. }
            | Body::Chunked { .. }
            | Body::Upgrade { .. } => &[],
        }
    }

    /// Set the body to a streamed source of `len` total bytes (a proxied upstream).
    /// The connection task pulls chunks and writes them; nothing is buffered whole.
    pub fn stream(mut self, len: u64, source: Box<dyn BodyStream>) -> Self {
        self.body = Body::Stream { len, source };
        self
    }

    /// Set the body to an **open-ended** chunked stream of unknown length — a live
    /// feed (e.g. Server-Sent Events). Framed with `Transfer-Encoding: chunked`,
    /// so keep-alive survives; the connection task pulls chunks until the source
    /// ends or the client disconnects.
    pub fn chunked(mut self, source: Box<dyn BodyStream>) -> Self {
        self.body = Body::Chunked { source };
        self
    }

    /// Switch protocols: the server answers with this response's head (status
    /// should be `101 Switching Protocols`, headers set by the caller — e.g. the
    /// WebSocket `Sec-WebSocket-Accept`), then hands the connection to
    /// `on_upgrade`, which owns it until it returns. Used by `kernway-ws`.
    pub fn upgrade<F>(mut self, on_upgrade: F) -> Self
    where
        F: FnOnce(Upgraded) -> BoxFuture<'static, ()> + 'static,
    {
        self.body = Body::Upgrade {
            on_upgrade: Box::new(on_upgrade),
        };
        self
    }

    /// Set Content-Type header.
    pub fn content_type(mut self, ct: impl AsRef<str>) -> Self {
        self.headers.insert("content-type", ct.as_ref());
        self
    }
}

/// Trait for converting any type into an HTTP Response.
///
/// Equivalent to `HttpMessageConverter` in Spring.
/// `Json<T>`, `Html<T>`, `StatusCode`, and `(StatusCode, Json<T>)` all implement this trait.
pub trait IntoResponse {
    /// Convert self into a [`Response`].
    fn into_response(self) -> Response;
}

// --- Blanket implementations ---

impl IntoResponse for Response {
    fn into_response(self) -> Response {
        self
    }
}

impl IntoResponse for StatusCode {
    fn into_response(self) -> Response {
        Response::new(self)
    }
}

impl IntoResponse for &'static str {
    fn into_response(self) -> Response {
        Response::new(StatusCode::OK)
            .content_type("text/plain; charset=utf-8")
            .body(self.as_bytes().to_vec())
    }
}

impl IntoResponse for String {
    fn into_response(self) -> Response {
        Response::new(StatusCode::OK)
            .content_type("text/plain; charset=utf-8")
            .body(self.into_bytes())
    }
}

impl<T: IntoResponse, E: IntoResponse> IntoResponse for Result<T, E> {
    fn into_response(self) -> Response {
        match self {
            Ok(v) => v.into_response(),
            Err(e) => e.into_response(),
        }
    }
}

/// Tuple (StatusCode, T) → response with a custom status.
impl<T: IntoResponse> IntoResponse for (StatusCode, T) {
    fn into_response(self) -> Response {
        let mut resp = self.1.into_response();
        resp.status = self.0;
        resp
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn response_new_has_empty_body_and_headers() {
        let r = Response::new(StatusCode::OK);
        assert_eq!(r.status, StatusCode::OK);
        assert!(r.body.is_empty());
        assert!(r.headers.is_empty());
    }

    #[test]
    fn response_body_builder() {
        let r = Response::new(StatusCode::OK).body(b"hello".to_vec());
        assert_eq!(r.body_bytes(), b"hello");
    }

    #[test]
    fn response_content_type_builder() {
        let r = Response::new(StatusCode::OK).content_type("text/html");
        assert_eq!(r.headers.get("content-type").unwrap(), "text/html");
    }

    #[test]
    fn into_response_static_str() {
        let r = "hello".into_response();
        assert_eq!(r.status, StatusCode::OK);
        assert_eq!(r.body_bytes(), b"hello");
        assert!(r
            .headers
            .get("content-type")
            .unwrap()
            .contains("text/plain"));
    }

    #[test]
    fn into_response_string() {
        let r = String::from("world").into_response();
        assert_eq!(r.body_bytes(), b"world");
    }

    #[test]
    fn into_response_status_code_only() {
        let r = StatusCode::NO_CONTENT.into_response();
        assert_eq!(r.status, StatusCode::NO_CONTENT);
        assert!(r.body.is_empty());
    }

    #[test]
    fn into_response_result_ok() {
        let r: Result<&'static str, StatusCode> = Ok("ok");
        let resp = r.into_response();
        assert_eq!(resp.status, StatusCode::OK);
    }

    #[test]
    fn into_response_result_err() {
        let r: Result<&'static str, StatusCode> = Err(StatusCode::NOT_FOUND);
        let resp = r.into_response();
        assert_eq!(resp.status, StatusCode::NOT_FOUND);
    }

    #[test]
    fn into_response_tuple_overrides_status() {
        let r = (StatusCode::CREATED, "resource created").into_response();
        assert_eq!(r.status, StatusCode::CREATED);
    }
}
