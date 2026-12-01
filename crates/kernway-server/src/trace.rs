//! W3C Trace Context — one trace id from the edge through every service a request
//! touches.
//!
//! [`Tracing`] reads an incoming `traceparent` header ([W3C Trace Context]) and
//! continues that trace, or starts a new one. The request gets its own span id; the
//! [`TraceContext`] is put in the request scope, every log line the request emits
//! carries `trace=<id> span=<id>`, and the response carries `x-trace-id` so a client
//! (or a support ticket) can name the trace.
//!
//! Propagation to the next service is **explicit**, as everything that crosses a
//! request boundary in Kernway is (KEP-0001, KEP-0011): a handler calling another
//! service sends the header for a child span —
//!
//! ```rust,ignore
//! let trace = scope.get::<TraceContext>()?;
//! http.request(Method::Get, url).header("traceparent", &trace.child().header()).send().await?;
//! ```
//!
//! — and a message producer puts the same value in the message headers. Ids are
//! random but not cryptographic: they identify, they do not authorise.
//!
//! [W3C Trace Context]: https://www.w3.org/TR/trace-context/

use std::cell::Cell;
use std::fmt::Write as _;

use di_core::RequestScope;
use kernway_core::layer::BoxFuture;
use kernway_core::request::Request;
use kernway_core::response::Response;

use crate::middleware::{Middleware, Next};

/// One request's position in a distributed trace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TraceContext {
    trace_id: [u8; 16],
    span_id: [u8; 8],
    parent_id: Option<[u8; 8]>,
    sampled: bool,
}

impl TraceContext {
    /// A new trace (no parent), sampled.
    #[must_use]
    pub fn new_root() -> Self {
        Self { trace_id: random_id(), span_id: random_id(), parent_id: None, sampled: true }
    }

    /// Continue the trace a `traceparent` header names, with a new span of our own.
    /// `None` when the header is malformed (the caller then starts a new trace, as the
    /// spec requires).
    #[must_use]
    pub fn from_header(traceparent: &str) -> Option<Self> {
        let h = traceparent.trim();
        // version-traceid-parentid-flags; a future version may append fields after them.
        let mut parts = h.split('-');
        let version = parts.next()?;
        let (trace, parent, flags) = (parts.next()?, parts.next()?, parts.next()?);
        let rest = parts.next();
        if version.len() != 2 || !is_lower_hex(version) || version == "ff" {
            return None;
        }
        if version == "00" && (rest.is_some() || h.len() != 55) {
            return None;
        }
        let trace_id: [u8; 16] = decode_hex(trace)?;
        let parent_id: [u8; 8] = decode_hex(parent)?;
        let [flags]: [u8; 1] = decode_hex(flags)?;
        if trace_id == [0; 16] || parent_id == [0; 8] {
            return None;
        }
        Some(Self { trace_id, span_id: random_id(), parent_id: Some(parent_id), sampled: flags & 1 == 1 })
    }

    /// A child span in the same trace — what to send downstream.
    #[must_use]
    pub fn child(&self) -> Self {
        Self { trace_id: self.trace_id, span_id: random_id(), parent_id: Some(self.span_id), sampled: self.sampled }
    }

    /// The `traceparent` header value naming this span.
    #[must_use]
    pub fn header(&self) -> String {
        format!("00-{}-{}-{:02x}", self.trace_id(), self.span_id(), u8::from(self.sampled))
    }

    /// The trace id, 32 lowercase hex digits.
    #[must_use]
    pub fn trace_id(&self) -> String {
        hex(&self.trace_id)
    }

    /// This span's id, 16 lowercase hex digits.
    #[must_use]
    pub fn span_id(&self) -> String {
        hex(&self.span_id)
    }

    /// The caller's span id, when the trace came in from upstream.
    #[must_use]
    pub fn parent_id(&self) -> Option<String> {
        self.parent_id.as_ref().map(|p| hex(p))
    }

    /// Whether the trace is sampled (recorded) upstream.
    #[must_use]
    pub fn sampled(&self) -> bool {
        self.sampled
    }
}

fn is_lower_hex(s: &str) -> bool {
    s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn decode_hex<const N: usize>(s: &str) -> Option<[u8; N]> {
    if s.len() != 2 * N || !is_lower_hex(s) {
        return None;
    }
    let mut out = [0u8; N];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&s[2 * i..2 * i + 2], 16).ok()?;
    }
    Some(out)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::with_capacity(bytes.len() * 2), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    })
}

thread_local! {
    /// Per-thread xorshift state, seeded from the clock, the thread and a counter.
    static RNG: Cell<u64> = Cell::new(seed());
}

fn seed() -> u64 {
    use std::hash::{BuildHasher, RandomState};
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_nanos() as u64);
    // RandomState is seeded from the OS once per process; hashing the thread id and
    // a counter with it spreads the seeds of threads started together.
    let h = RandomState::new().hash_one((std::thread::current().id(), N.fetch_add(1, Ordering::Relaxed)));
    (nanos ^ h) | 1
}

fn next_u64() -> u64 {
    RNG.with(|state| {
        let mut x = state.get();
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        state.set(x);
        x
    })
}

/// A random id that is never all zeros (an invalid id in the spec).
fn random_id<const N: usize>() -> [u8; N] {
    loop {
        let mut out = [0u8; N];
        for chunk in out.chunks_mut(8) {
            let bytes = next_u64().to_le_bytes();
            chunk.copy_from_slice(&bytes[..chunk.len()]);
        }
        if out.iter().any(|&b| b != 0) {
            return out;
        }
    }
}

/// Middleware joining each request to a W3C trace ([module docs](self)).
#[derive(Debug, Default, Clone, Copy)]
pub struct Tracing;

impl Tracing {
    /// The tracing middleware.
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

impl Middleware for Tracing {
    fn name(&self) -> &'static str {
        "Tracing"
    }

    fn handle<'a>(&'a self, req: Request, scope: &'a RequestScope, next: Next<'a>) -> BoxFuture<'a, Response> {
        let trace = req.header("traceparent").and_then(TraceContext::from_header).unwrap_or_else(TraceContext::new_root);
        scope.set(trace);
        let trace_id = trace.trace_id();
        Box::pin(async move {
            // Built while polled, so it inherits the enclosing layers' fields (a request
            // id); the rest of the chain is created inside our scope for the same reason.
            let context = kernway_log::Context::inherit().with("trace", trace_id.clone()).with("span", trace.span_id());
            let mut response = kernway_log::scope(context, Box::pin(async move { next.run(req, scope).await })).await;
            response.headers.insert("x-trace-id", &trace_id);
            response
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const VALID: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    #[test]
    fn a_valid_traceparent_is_continued_with_a_new_span() {
        let t = TraceContext::from_header(VALID).unwrap();
        assert_eq!(t.trace_id(), "4bf92f3577b34da6a3ce929d0e0e4736");
        assert_eq!(t.parent_id().as_deref(), Some("00f067aa0ba902b7"));
        assert_ne!(t.span_id(), "00f067aa0ba902b7", "our own span, not the caller's");
        assert!(t.sampled());
        let h = t.header();
        assert_eq!(h.len(), 55);
        assert!(h.starts_with("00-4bf92f3577b34da6a3ce929d0e0e4736-") && h.ends_with("-01"));
        assert_eq!(TraceContext::from_header(&h).unwrap().trace_id(), t.trace_id(), "our header parses back");
    }

    #[test]
    fn the_sampled_flag_is_kept() {
        let t = TraceContext::from_header("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00").unwrap();
        assert!(!t.sampled());
        assert!(t.header().ends_with("-00"));
        assert!(!t.child().sampled());
    }

    #[test]
    fn malformed_headers_are_rejected() {
        for bad in [
            "",
            "garbage",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7",           // no flags
            "00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01",        // uppercase
            "00-00000000000000000000000000000000-00f067aa0ba902b7-01",        // zero trace
            "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",        // zero parent
            "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",        // invalid version
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra",  // v00 has no extra
            "00-4bf92f3577b34da6a3ce929d0e0e473-00f067aa0ba902b7-01",         // short trace id
        ] {
            assert!(TraceContext::from_header(bad).is_none(), "accepted {bad:?}");
        }
        // A future version may append fields; the known ones still parse.
        assert!(TraceContext::from_header("01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-what").is_some());
    }

    #[test]
    fn children_share_the_trace_and_point_at_their_parent() {
        let root = TraceContext::new_root();
        let child = root.child();
        assert_eq!(child.trace_id(), root.trace_id());
        assert_eq!(child.parent_id(), Some(root.span_id()));
        assert_ne!(child.span_id(), root.span_id());
        assert_ne!(TraceContext::new_root().trace_id(), root.trace_id());
    }

    #[test]
    fn the_middleware_continues_the_trace_tags_logs_and_names_it_in_the_response() {
        use kernway_core::error::StatusCode;
        let app = crate::KernwayApp::builder()
            .layer(crate::middleware::RequestIdMiddleware)
            .layer(Tracing)
            .get("/t", |_req: Request, scope: &RequestScope| {
                let trace = scope.get::<TraceContext>().ok().map(|t| t.trace_id()).unwrap_or_default();
                async move {
                    // What a log line emitted by the handler would carry.
                    let ctx = kernway_log::Context::inherit();
                    let logged = format!("{}|{}|{}", trace, ctx.get("trace").unwrap_or(""), ctx.get("req").is_some());
                    Response::new(StatusCode::OK).body(logged.into_bytes())
                }
            })
            .build();
        let client = app.test_client();
        let r = client.get("/t").header("traceparent", VALID).send();
        let id = "4bf92f3577b34da6a3ce929d0e0e4736";
        assert_eq!(r.text(), format!("{id}|{id}|true"), "scope + log context carry the trace; req id kept");
        assert_eq!(r.header("x-trace-id"), Some(id));
        // No header: a fresh trace, still named in the response.
        let r = client.get("/t").send();
        assert_eq!(r.header("x-trace-id").map(str::len), Some(32));
    }
}
