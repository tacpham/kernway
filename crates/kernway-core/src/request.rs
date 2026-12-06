//! HTTP Request abstraction + FromRequest trait.

use crate::error::KernwayError;
use crate::fields::{Headers, QueryParams};
use std::borrow::Cow;
use std::collections::HashMap;
use std::path::PathBuf;

/// A request body too large for memory, streamed to a temporary file by the server
/// (bodies over `max_inmemory_body`). Handlers reach it through the `UploadFile` /
/// `Multipart` extractors; the file is removed when this is dropped unless it was moved
/// out (e.g. `UploadFile::persist`). Memory stays O(chunk), not O(body).
///
/// The server builds one the moment it creates the temp file, so a client that
/// disconnects mid-upload (or an upload refused part-way) never leaves a file
/// behind: dropping the half-written body removes it.
#[derive(Debug)]
pub struct SpooledBody {
    /// Path to the temp file holding the body.
    pub path: PathBuf,
    /// Full body length in bytes.
    pub len: u64,
    /// The share of the server's spool budget this body holds, returned on drop.
    /// `None` when no budget applies.
    pub lease: Option<SpoolLease>,
    /// Offered the file and its lease on drop, before the file is removed:
    /// `true` when it took care of the path (the server keeps spool files for
    /// reuse where that is provably safe, still counted against the budget).
    /// `None`: the file is removed.
    pub recycle: Option<fn(&std::path::Path, Option<SpoolLease>) -> bool>,
}

/// A process-wide ceiling on bytes held in spooled request bodies at once.
///
/// `max_upload_size` bounds one upload; this bounds them all together, so many
/// concurrent large uploads cannot fill the disk between them. Cheap to clone
/// (an `Arc`); every clone draws on the same total.
#[derive(Debug, Clone)]
pub struct SpoolBudget {
    used: std::sync::Arc<std::sync::atomic::AtomicU64>,
    max: u64,
}

impl SpoolBudget {
    /// A budget of `max` bytes in total.
    pub fn new(max: u64) -> Self {
        Self {
            used: std::sync::Arc::default(),
            max,
        }
    }

    /// Bytes currently held by live leases.
    pub fn used(&self) -> u64 {
        self.used.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The configured ceiling.
    pub fn max(&self) -> u64 {
        self.max
    }

    /// Take an empty lease to grow as bytes arrive.
    pub fn lease(&self) -> SpoolLease {
        SpoolLease {
            budget: self.clone(),
            bytes: 0,
        }
    }
}

/// Bytes of a [`SpoolBudget`] held by one spooled body; released on drop.
#[derive(Debug)]
pub struct SpoolLease {
    budget: SpoolBudget,
    bytes: u64,
}

impl SpoolLease {
    /// Claim `more` bytes. `false` (and nothing claimed) if that would take the
    /// budget past its ceiling.
    pub fn try_grow(&mut self, more: u64) -> bool {
        use std::sync::atomic::Ordering;
        let used = &self.budget.used;
        let mut current = used.load(Ordering::Acquire);
        loop {
            let Some(total) = current.checked_add(more).filter(|&t| t <= self.budget.max) else {
                return false;
            };
            match used.compare_exchange_weak(current, total, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => {
                    self.bytes += more;
                    return true;
                }
                Err(actual) => current = actual,
            }
        }
    }

    /// Bytes this lease holds.
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
}

impl Drop for SpoolLease {
    fn drop(&mut self) {
        self.budget
            .used
            .fetch_sub(self.bytes, std::sync::atomic::Ordering::AcqRel);
    }
}

/// One part of a `multipart/form-data` body that the server split off while the
/// body arrived — so a large form is written to disk once, part by part, instead
/// of spooled whole and parsed afterwards. Read through `Multipart`.
#[derive(Debug)]
pub struct FormPart {
    /// `Content-Disposition`'s `name`.
    pub name: String,
    /// `Content-Disposition`'s `filename`, present on a file part.
    pub filename: Option<String>,
    /// The part's own `Content-Type`, if it sent one.
    pub content_type: Option<String>,
    /// The part's bytes.
    pub body: FormPartBody,
}

/// Where a [`FormPart`]'s bytes are.
#[derive(Debug)]
pub enum FormPartBody {
    /// A form field, in memory.
    Memory(Vec<u8>),
    /// A file part, in its own temp file (removed when dropped).
    Spooled(SpooledBody),
}

/// The parts of a `multipart/form-data` body the server already split — see
/// [`FormPart`]. Taken once, by the extractor that reads the form.
///
/// Behind a lock only because extractors see the request by reference; it is
/// never contended (one request, one task).
#[derive(Debug, Default)]
pub struct ParsedForm(std::sync::Mutex<Option<Vec<FormPart>>>);

impl ParsedForm {
    /// Hold `parts` for the extractor.
    #[must_use]
    pub fn new(parts: Vec<FormPart>) -> Self {
        Self(std::sync::Mutex::new(Some(parts)))
    }

    /// The parts, if the server split the body and nobody took them yet.
    pub fn take(&self) -> Option<Vec<FormPart>> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take()
    }

    /// Whether the server split the body into parts (and they are still here).
    #[must_use]
    pub fn is_present(&self) -> bool {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).is_some()
    }
}

impl Drop for SpooledBody {
    fn drop(&mut self) {
        if let Some(recycle) = self.recycle {
            if recycle(&self.path, self.lease.take()) {
                return;
            }
        }
        // Best-effort cleanup: if the body was persisted (renamed) this is already gone.
        let _ = std::fs::remove_file(&self.path);
    }
}

#[cfg(test)]
mod spool_budget_tests {
    use super::*;

    #[test]
    fn leases_share_one_ceiling_and_return_bytes_on_drop() {
        let budget = SpoolBudget::new(100);
        let mut a = budget.lease();
        let mut b = budget.lease();
        assert!(a.try_grow(60));
        assert!(!b.try_grow(50), "60 + 50 is past the ceiling");
        assert_eq!(b.bytes(), 0, "a refused claim takes nothing");
        assert!(b.try_grow(40));
        assert_eq!(budget.used(), 100);
        drop(a);
        assert_eq!(budget.used(), 40);
        drop(b);
        assert_eq!(budget.used(), 0);
    }
}

/// HTTP protocol version of a request.
///
/// The distinction is not cosmetic for HTTP/1: it decides the default
/// connection behaviour — HTTP/1.1 keeps the connection alive unless asked to
/// close, HTTP/1.0 closes unless asked to keep it. Anything that is not exactly
/// `HTTP/1.0` is treated as 1.1. An HTTP/2 request (KEP-0019) arrived on a
/// stream of a multiplexed connection, which the server keeps or closes on
/// its own terms.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum HttpVersion {
    /// `HTTP/1.0` — connection closes by default.
    Http10,
    /// `HTTP/1.1` — connection is persistent by default (RFC 9112 §9.3).
    #[default]
    Http11,
    /// `HTTP/2` — one stream of a multiplexed connection (RFC 9113).
    Http2,
}

impl std::fmt::Display for HttpVersion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            HttpVersion::Http10 => "HTTP/1.0",
            HttpVersion::Http11 => "HTTP/1.1",
            HttpVersion::Http2 => "HTTP/2.0",
        })
    }
}

/// Raw HTTP request — implementation-agnostic.
#[derive(Debug)]
pub struct Request {
    /// HTTP method, uppercase as it arrived on the wire (`GET`, `POST`, ...).
    pub method: String,
    /// Request path, without the query string (`/users/42`).
    pub path: String,
    /// Protocol version — decides the default keep-alive behaviour.
    pub version: HttpVersion,
    /// Request headers. Names compare case-insensitively, per RFC 9110 §5.1.
    pub headers: Headers,
    /// Parsed query string. Names are case-sensitive, unlike headers.
    pub query: QueryParams,
    /// Values captured from the route pattern — `/users/{id}` yields `id`.
    ///
    /// Populated by the router after a route matches, so it is empty on a
    /// hand-built `Request`.
    pub path_params: HashMap<String, String>,
    /// Raw request body, in memory. Empty when the request carries none, or when the
    /// body was too large and streamed to disk instead — see [`body_spool`](Self::body_spool).
    pub body: Vec<u8>,
    /// Set instead of [`body`](Self::body) when the body exceeded `max_inmemory_body`
    /// and was streamed to a temporary file. Reached via the `UploadFile`/`Multipart`
    /// extractors; [`body_bytes`](Self::body_bytes) reads it for the buffered extractors.
    pub body_spool: Option<SpooledBody>,
    /// A large `multipart/form-data` body, already split into its parts as it
    /// arrived (then `body` is empty and `body_spool` is `None`). Read through
    /// the `Multipart` extractor.
    pub form: ParsedForm,
    /// The TCP peer address the request arrived on — the direct client, or a
    /// reverse proxy when one sits in front. `None` on a hand-built request. The
    /// *real* client IP behind a proxy is resolved from this plus the forwarded
    /// headers against a trusted-proxy list (`kernway-security`'s `client_ip`).
    pub remote_addr: Option<std::net::SocketAddr>,
}

impl Request {
    /// Create a new request (for testing). Defaults to HTTP/1.1.
    pub fn new(method: impl Into<String>, path: impl Into<String>) -> Self {
        Self {
            method: method.into(),
            path: path.into(),
            version: HttpVersion::default(),
            headers: Headers::new(),
            query: QueryParams::new(),
            path_params: HashMap::new(),
            body: Vec::new(),
            body_spool: None,
            form: ParsedForm::default(),
            remote_addr: None,
        }
    }

    /// The body bytes, reading the spooled temp file if the body was streamed to disk
    /// (over `max_inmemory_body`). Borrows the in-memory body in the common small-body
    /// case; a spooled body is read fully into memory here, so this is for the buffered
    /// extractors (`Json`, `Validated`) — large uploads should use `UploadFile`/`Multipart`,
    /// which stream from [`body_spool`](Self::body_spool) without materialising it.
    #[must_use]
    pub fn body_bytes(&self) -> Cow<'_, [u8]> {
        match &self.body_spool {
            Some(spool) => Cow::Owned(std::fs::read(&spool.path).unwrap_or_default()),
            None => Cow::Borrowed(&self.body),
        }
    }

    /// Whether the connection should stay open after this request.
    ///
    /// Follows RFC 9112 §9.3: the `connection` header wins, and the version
    /// supplies the default when the header is absent.
    pub fn wants_keep_alive(&self) -> bool {
        // Compared in place rather than through `to_ascii_lowercase`: this runs
        // once per request and the old form allocated a whole copy of the value
        // to answer a question about two known tokens.
        let has = |value: &str, token: &str| {
            value
                .split(',')
                .any(|v| v.trim().eq_ignore_ascii_case(token))
        };
        match self.header("connection") {
            Some(value) if has(value, "close") => false,
            Some(value) if has(value, "keep-alive") => true,
            _ => self.version != HttpVersion::Http10,
        }
    }

    /// Get a header value. Matching is ASCII case-insensitive.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name)
    }

    /// Read one cookie from the `Cookie` header by name, trimmed. `None` if there is no
    /// `Cookie` header or no cookie with that name. The name match is case-sensitive
    /// (cookie names are), and the returned value is the raw (still percent-encoded) text —
    /// decode with [`crate::url::percent_decode`] if the value was encoded when set.
    pub fn cookie(&self, name: &str) -> Option<String> {
        let header = self.header("cookie")?;
        header.split(';').find_map(|pair| {
            let (k, v) = pair.split_once('=')?;
            (k.trim() == name).then(|| v.trim().to_string())
        })
    }
}

// Data extraction from a request happens through `kernway_server::Extract` (which also
// sees the request scope) and the extractors' own `from_request`.
//
// Argument resolution is `kernway_server::Extract` (which also sees the request
// scope), and the extractors' own `from_request`. An early `FromRequest` trait
// lived here (0 impls) and was removed as dead in favour of those.

// --- Error rejection helper ---

/// Simple rejection that wraps KernwayError.
pub struct Rejection(pub KernwayError);

impl crate::response::IntoResponse for Rejection {
    fn into_response(self) -> crate::response::Response {
        use crate::error::StatusCode;
        crate::response::Response::new(StatusCode::BAD_REQUEST)
            .content_type("text/plain")
            .body(self.0.to_string().into_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn with_header(version: HttpVersion, value: &str) -> Request {
        let mut req = Request::new("GET", "/");
        req.version = version;
        req.headers.insert("connection", value);
        req
    }

    #[test]
    fn http11_keeps_the_connection_by_default() {
        assert!(Request::new("GET", "/").wants_keep_alive());
    }

    #[test]
    fn http10_closes_by_default() {
        let mut req = Request::new("GET", "/");
        req.version = HttpVersion::Http10;
        assert!(!req.wants_keep_alive());
    }

    #[test]
    fn the_connection_header_overrides_the_version_default() {
        assert!(!with_header(HttpVersion::Http11, "close").wants_keep_alive());
        assert!(with_header(HttpVersion::Http10, "keep-alive").wants_keep_alive());
    }

    #[test]
    fn the_connection_header_is_case_insensitive() {
        assert!(!with_header(HttpVersion::Http11, "Close").wants_keep_alive());
        assert!(with_header(HttpVersion::Http10, "Keep-Alive").wants_keep_alive());
    }

    #[test]
    fn close_wins_inside_a_comma_separated_list() {
        // Proxies routinely send `connection: keep-alive, close` on the last hop.
        assert!(!with_header(HttpVersion::Http11, "keep-alive, close").wants_keep_alive());
    }

    #[test]
    fn version_renders_back_to_the_wire_form() {
        assert_eq!(HttpVersion::Http10.to_string(), "HTTP/1.0");
        assert_eq!(HttpVersion::Http11.to_string(), "HTTP/1.1");
    }
}
