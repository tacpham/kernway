//! Request deadlines ([KEP-0011]) — a bound on how long a handler may run.
//!
//! A handler that waits on a slow database or a wedged upstream holds its shard's
//! resources — a pooled connection, buffers, a slot in the accept queue — for as long as
//! it waits. [`RequestTimeout`] gives every request a [`Deadline`]: when it passes, the
//! handler's future is **dropped**. In Rust that *is* cancellation: every `await` the
//! handler was parked on — a query, an HTTP call, a Redis command — is dropped with it,
//! and each of those releases what it held (a pooled connection checked out
//! mid-operation is discarded, never returned half-used). The client gets a `503`.
//!
//! The deadline is also put in the request scope, so a handler that wants to give a
//! downstream call *less* than the whole remainder — or skip optional work when little
//! time is left — can ask:
//!
//! ```rust,ignore
//! async fn report(scope: &RequestScope) -> Response {
//!     let deadline = scope.get::<Deadline>().ok();
//!     // Bound one call by the request's remaining time:
//!     let rows = match deadline {
//!         Some(d) => d.within(db.query(SQL, &[])).await.map_err(|_| timeout())??,
//!         None => db.query(SQL, &[]).await?,
//!     };
//!     # todo!()
//! }
//! ```
//!
//! What the deadline covers: from the middleware to the moment the handler returns its
//! `Response`. A streamed body (SSE, a large download) and an upgraded WebSocket keep
//! running afterwards — they are bounded by the connection's idle timeout instead.
//!
//! [KEP-0011]: https://github.com/tacpham/kernway/blob/main/docs/kep/0011-request-deadlines.md

use std::future::Future;
use std::time::{Duration, Instant};

use di_core::RequestScope;
use kernway_config::Config;
use kernway_core::error::StatusCode;
use kernway_core::layer::BoxFuture;
use kernway_core::request::Request;
use kernway_core::response::Response;

use crate::middleware::{Middleware, Next};

/// Default request timeout for [`RequestTimeout::from_config`].
pub const DEFAULT_TIMEOUT_SECS: u64 = 30;

/// When a request must be answered by. Set in the request scope by
/// [`RequestTimeout`]; read it with `scope.get::<Deadline>()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Deadline {
    at: Instant,
}

impl Deadline {
    /// A deadline `after` from now.
    #[must_use]
    pub fn after(after: Duration) -> Self {
        Self { at: Instant::now() + after }
    }

    /// A deadline at `at`.
    #[must_use]
    pub fn at(at: Instant) -> Self {
        Self { at }
    }

    /// The instant it falls due.
    #[must_use]
    pub fn instant(&self) -> Instant {
        self.at
    }

    /// Time left; zero once passed.
    #[must_use]
    pub fn remaining(&self) -> Duration {
        self.at.saturating_duration_since(Instant::now())
    }

    /// Whether it has passed.
    #[must_use]
    pub fn is_expired(&self) -> bool {
        Instant::now() >= self.at
    }

    /// Run `future`, giving up — and dropping it — when the deadline passes.
    pub async fn within<F: Future>(&self, future: F) -> Result<F::Output, rt_core::Elapsed> {
        rt_core::timeout(self.remaining(), future).await
    }
}

/// Middleware bounding how long a handler may take ([module docs](self)).
///
/// ```rust,ignore
/// app.layer(RequestTimeout::new(Duration::from_secs(10)).except_prefix("/events"))
/// ```
///
/// Nested deadlines keep the earliest: an inner `RequestTimeout` (or a handler) can
/// shorten the time left, never extend it.
pub struct RequestTimeout {
    timeout: Duration,
    except: Vec<String>,
}

impl RequestTimeout {
    /// Bound every request to `timeout`.
    #[must_use]
    pub fn new(timeout: Duration) -> Self {
        Self { timeout, except: Vec::new() }
    }

    /// From `kernway.server.request-timeout-secs` (default
    /// [`DEFAULT_TIMEOUT_SECS`]) and `kernway.server.request-timeout-except` (a
    /// comma-separated list of path prefixes left unbounded).
    #[must_use]
    pub fn from_config(config: &Config) -> Self {
        let secs = config.get_or("kernway.server.request-timeout-secs", DEFAULT_TIMEOUT_SECS);
        let except = config
            .get::<String>("kernway.server.request-timeout-except")
            .map(|list| list.split(',').map(str::trim).filter(|p| !p.is_empty()).map(String::from).collect())
            .unwrap_or_default();
        Self { timeout: Duration::from_secs(secs), except }
    }

    /// Leave requests under `prefix` unbounded — long-poll endpoints whose handler is
    /// *meant* to wait.
    #[must_use]
    pub fn except_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.except.push(prefix.into());
        self
    }

    fn exempt(&self, path: &str) -> bool {
        self.except.iter().any(|p| path.starts_with(p.as_str()))
    }
}

/// The `503` a request that ran out of time receives.
fn timed_out() -> Response {
    Response::new(StatusCode::SERVICE_UNAVAILABLE)
        .content_type("application/problem+json")
        .body(br#"{"status":503,"title":"Service Unavailable","detail":"request timed out"}"#.to_vec())
}

impl Middleware for RequestTimeout {
    fn name(&self) -> &'static str {
        "RequestTimeout"
    }

    fn handle<'a>(&'a self, req: Request, scope: &'a RequestScope, next: Next<'a>) -> BoxFuture<'a, Response> {
        if self.exempt(&req.path) {
            return next.run(req, scope);
        }
        let mine = Deadline::after(self.timeout);
        let deadline = match scope.get::<Deadline>() {
            Ok(outer) => (*outer).min(mine),
            Err(_) => mine,
        };
        scope.set(deadline);
        let (method, path) = (req.method.clone(), req.path.clone());
        Box::pin(async move {
            match deadline.within(next.run(req, scope)).await {
                Ok(response) => response,
                Err(_) => {
                    kernway_log::warn!(target: "kernway_server", "{method} {path}: timed out, handler cancelled");
                    timed_out()
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::middleware::Terminal;
    use di_core::AppContext;
    use rt_core::Executor;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    /// Sets a flag when dropped — proves the handler's future was cancelled.
    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    /// Run `mw` over a handler that sleeps `work` (and records whether it was
    /// dropped before finishing); return the status, the time taken, whether the
    /// handler was cancelled, and the deadline the handler saw.
    fn run(mw: &RequestTimeout, path: &str, work: Duration) -> (StatusCode, Duration, bool, Option<Deadline>) {
        let cancelled = Arc::new(AtomicBool::new(false));
        let seen: Arc<Mutex<Option<Deadline>>> = Arc::new(Mutex::new(None));
        let ex = Executor::new().unwrap();
        let (status, took) = {
            let cancelled = Arc::clone(&cancelled);
            let seen = Arc::clone(&seen);
            ex.block_on(async move {
                let app = AppContext::new();
                let scope = RequestScope::new(&app);
                let terminal: &Terminal = &|_req, scope: &RequestScope| {
                    let flag = DropFlag(Arc::clone(&cancelled));
                    *seen.lock().unwrap() = scope.get::<Deadline>().ok().map(|d| *d);
                    Box::pin(async move {
                        rt_core::sleep(work).await;
                        std::mem::forget(flag); // finished: not a cancellation
                        Response::new(StatusCode::OK)
                    }) as BoxFuture<'static, Response>
                };
                let start = Instant::now();
                let resp = mw.handle(Request::new("GET", path), &scope, Next { rest: &[], terminal }).await;
                (resp.status, start.elapsed())
            })
            .unwrap()
        };
        let seen = *seen.lock().unwrap();
        (status, took, cancelled.load(Ordering::SeqCst), seen)
    }

    #[test]
    fn a_fast_handler_is_untouched_and_sees_its_deadline() {
        let mw = RequestTimeout::new(Duration::from_secs(5));
        let (status, _, cancelled, seen) = run(&mw, "/fast", Duration::from_millis(1));
        assert_eq!(status, StatusCode::OK);
        assert!(!cancelled);
        let left = seen.expect("deadline in scope").remaining();
        assert!(left > Duration::from_secs(4) && left <= Duration::from_secs(5), "{left:?}");
    }

    #[test]
    fn a_slow_handler_is_cancelled_with_a_503_at_the_deadline() {
        let mw = RequestTimeout::new(Duration::from_millis(50));
        let (status, took, cancelled, _) = run(&mw, "/slow", Duration::from_secs(10));
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(cancelled, "the handler future was dropped");
        assert!(took < Duration::from_secs(2), "answered at the deadline, not after the work: {took:?}");
    }

    #[test]
    fn an_exempt_prefix_is_not_bounded() {
        let mw = RequestTimeout::new(Duration::from_millis(20)).except_prefix("/events");
        let (status, _, cancelled, seen) = run(&mw, "/events/stream", Duration::from_millis(80));
        assert_eq!(status, StatusCode::OK);
        assert!(!cancelled);
        assert!(seen.is_none(), "no deadline set for an exempt path");
    }

    #[test]
    fn nested_deadlines_keep_the_earliest() {
        let app = AppContext::new();
        let scope = RequestScope::new(&app);
        let outer = Deadline::after(Duration::from_millis(100));
        scope.set(outer);
        let ex = Executor::new().unwrap();
        let mw = RequestTimeout::new(Duration::from_secs(60));
        let terminal: &Terminal =
            &|_req, _scope| Box::pin(async { Response::new(StatusCode::OK) }) as BoxFuture<'static, Response>;
        ex.block_on(mw.handle(Request::new("GET", "/"), &scope, Next { rest: &[], terminal })).unwrap();
        assert_eq!(*scope.get::<Deadline>().unwrap(), outer, "a longer inner timeout does not extend it");
    }

    #[test]
    fn from_config_reads_timeout_and_exemptions() {
        let config = kernway_config::ConfigBuilder::default()
            .parse("kernway.server.request-timeout-secs=7\nkernway.server.request-timeout-except=/events, /ws")
            .build();
        let mw = RequestTimeout::from_config(&config);
        assert_eq!(mw.timeout, Duration::from_secs(7));
        assert!(mw.exempt("/ws/chat") && mw.exempt("/events") && !mw.exempt("/api"));
        let default = RequestTimeout::from_config(&kernway_config::ConfigBuilder::default().build());
        assert_eq!(default.timeout, Duration::from_secs(DEFAULT_TIMEOUT_SECS));
    }

    #[test]
    fn within_cancels_a_downstream_call_at_the_deadline() {
        let ex = Executor::new().unwrap();
        let d = Deadline::after(Duration::from_millis(20));
        let r = ex.block_on(d.within(rt_core::sleep(Duration::from_secs(5)))).unwrap();
        assert!(r.is_err());
        assert!(d.is_expired());
        assert_eq!(d.remaining(), Duration::ZERO);
    }
}
