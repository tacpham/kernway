//! Liveness and readiness endpoints, from the app's own dependency checks.
//!
//! - **Liveness** (`/health`): the process is up and serving — `200 {"status":"UP"}`.
//!   An orchestrator restarts an instance whose liveness fails, so it checks nothing
//!   external: a database outage must not restart every instance at once.
//! - **Readiness** (`/ready`): this instance should receive traffic. Runs every
//!   registered check (a database `ping`, a Redis `PING`, a broker connection) at once,
//!   each under a timeout, and answers `200` only when all pass — else `503`, so a load
//!   balancer routes around it. Once shutdown begins it answers `503` immediately, so
//!   traffic drains away while in-flight requests finish.
//!
//! The body follows Spring Boot Actuator's shape, which dashboards already read:
//!
//! ```json
//! {"status":"DOWN","components":{"db":{"status":"UP","ms":2},"redis":{"status":"DOWN","ms":2000,"error":"timed out"}}}
//! ```
//!
//! ```rust,ignore
//! KernwayApp::builder()
//!     .readiness_check("db", || async { DB.with(|db| db.ping()).await.map_err(|e| e.to_string()) })
//!     .health_endpoints("/health", "/ready")
//! ```
//!
//! A check runs on whichever shard received the `/ready` request, so it uses that
//! shard's pool — the same pools that shard's requests use.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use kernway_core::error::StatusCode;
use kernway_core::response::Response;
use rt_core::Shutdown;

/// How long one readiness check may take before it counts as down.
pub const DEFAULT_CHECK_TIMEOUT: Duration = Duration::from_secs(2);

type CheckFuture = Pin<Box<dyn Future<Output = Result<(), String>>>>;

/// One named readiness check.
#[derive(Clone)]
pub(crate) struct Check {
    name: String,
    run: Arc<dyn Fn() -> CheckFuture + Send + Sync>,
}

impl Check {
    pub(crate) fn new<F, Fut>(name: &str, check: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), String>> + 'static,
    {
        Self { name: name.to_string(), run: Arc::new(move || Box::pin(check()) as CheckFuture) }
    }
}

/// The outcome of one check.
struct Outcome {
    name: String,
    error: Option<String>,
    ms: u128,
}

/// Run every check at once, each under `timeout`.
async fn run_all(checks: &[Check], timeout: Duration) -> Vec<Outcome> {
    let futures: Vec<Pin<Box<dyn Future<Output = Outcome>>>> = checks
        .iter()
        .map(|check| {
            let name = check.name.clone();
            let fut = (check.run)();
            Box::pin(async move {
                let start = Instant::now();
                let error = match rt_core::timeout(timeout, fut).await {
                    Ok(Ok(())) => None,
                    Ok(Err(e)) => Some(e),
                    Err(_) => Some("timed out".to_string()),
                };
                Outcome { name, error, ms: start.elapsed().as_millis() }
            }) as Pin<Box<dyn Future<Output = Outcome>>>
        })
        .collect();
    JoinAll { pending: futures.into_iter().map(Some).collect(), done: Vec::new() }.await
}

/// Poll every future until all have finished (no `futures` crate needed).
struct JoinAll<T> {
    pending: Vec<Option<Pin<Box<dyn Future<Output = T>>>>>,
    done: Vec<(usize, T)>,
}

// The futures are boxed (pinned on the heap) and finished values are only moved,
// never pinned, so `JoinAll` itself may move.
impl<T> Unpin for JoinAll<T> {}

impl<T> Future for JoinAll<T> {
    type Output = Vec<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Vec<T>> {
        let this = self.as_mut().get_mut();
        for (i, slot) in this.pending.iter_mut().enumerate() {
            if let Some(fut) = slot {
                if let Poll::Ready(v) = fut.as_mut().poll(cx) {
                    this.done.push((i, v));
                    *slot = None;
                }
            }
        }
        if this.pending.iter().all(Option::is_none) {
            let mut done = std::mem::take(&mut this.done);
            done.sort_by_key(|(i, _)| *i);
            Poll::Ready(done.into_iter().map(|(_, v)| v).collect())
        } else {
            Poll::Pending
        }
    }
}

/// JSON-escape a string for the response body.
fn json_str(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn json_response(status: StatusCode, body: String) -> Response {
    Response::new(status).content_type("application/json").body(body.into_bytes())
}

/// The liveness answer.
pub(crate) fn liveness() -> Response {
    json_response(StatusCode::OK, r#"{"status":"UP"}"#.to_string())
}

/// The readiness answer for `checks`, or `503 OUT_OF_SERVICE` once shutdown began.
pub(crate) async fn readiness(checks: &[Check], timeout: Duration, shutdown: &Shutdown) -> Response {
    if shutdown.is_triggered() {
        return json_response(StatusCode::SERVICE_UNAVAILABLE, r#"{"status":"OUT_OF_SERVICE"}"#.to_string());
    }
    let outcomes = run_all(checks, timeout).await;
    let up = outcomes.iter().all(|o| o.error.is_none());
    let components: Vec<String> = outcomes
        .iter()
        .map(|o| match &o.error {
            None => format!(r#"{}:{{"status":"UP","ms":{}}}"#, json_str(&o.name), o.ms),
            Some(e) => format!(r#"{}:{{"status":"DOWN","ms":{},"error":{}}}"#, json_str(&o.name), o.ms, json_str(e)),
        })
        .collect();
    let body = format!(r#"{{"status":"{}","components":{{{}}}}}"#, if up { "UP" } else { "DOWN" }, components.join(","));
    json_response(if up { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE }, body)
}

#[cfg(test)]
mod tests {
    use crate::KernwayApp;
    use kernway_core::error::StatusCode;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    #[derive(serde::Deserialize)]
    struct Health {
        status: String,
        #[serde(default)]
        components: std::collections::BTreeMap<String, Component>,
    }
    #[derive(serde::Deserialize)]
    struct Component {
        status: String,
        #[serde(default)]
        error: Option<String>,
    }

    fn app(db_up: Arc<AtomicBool>) -> KernwayApp {
        KernwayApp::builder()
            .readiness_check("db", move || {
                let up = db_up.load(Ordering::SeqCst);
                async move { if up { Ok(()) } else { Err("connection refused".to_string()) } }
            })
            .readiness_check("slow-cache", || async {
                rt_core::sleep(Duration::from_millis(5)).await;
                Ok(())
            })
            .readiness_timeout(Duration::from_millis(200))
            .health_endpoints("/health", "/ready")
            .build()
    }

    #[test]
    fn ready_when_every_check_passes() {
        let client = app(Arc::new(AtomicBool::new(true))).test_client();
        let r = client.get("/ready").send();
        assert_eq!(r.status(), StatusCode::OK);
        let h: Health = r.json();
        assert_eq!(h.status, "UP");
        assert_eq!(h.components.len(), 2);
        assert!(h.components.values().all(|c| c.status == "UP"));
    }

    #[test]
    fn a_failing_check_makes_it_unready_but_not_dead() {
        let client = app(Arc::new(AtomicBool::new(false))).test_client();
        let r = client.get("/ready").send();
        assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE);
        let h: Health = r.json();
        assert_eq!(h.status, "DOWN");
        assert_eq!(h.components["db"].status, "DOWN");
        assert_eq!(h.components["db"].error.as_deref(), Some("connection refused"));
        assert_eq!(h.components["slow-cache"].status, "UP");
        // Liveness checks nothing external.
        assert_eq!(client.get("/health").send().status(), StatusCode::OK);
    }

    #[test]
    fn a_hung_check_times_out_as_down() {
        let app = KernwayApp::builder()
            .readiness_check("hung", || async {
                rt_core::sleep(Duration::from_secs(30)).await;
                Ok(())
            })
            .readiness_timeout(Duration::from_millis(30))
            .health_endpoints("/health", "/ready")
            .build();
        let started = std::time::Instant::now();
        let r = app.test_client().get("/ready").send();
        assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(started.elapsed() < Duration::from_secs(5));
        assert_eq!(r.json::<Health>().components["hung"].error.as_deref(), Some("timed out"));
    }

    #[test]
    fn readiness_drops_as_soon_as_shutdown_begins() {
        let app = app(Arc::new(AtomicBool::new(true)));
        let shutdown = app.shutdown_handle();
        let client = app.test_client();
        assert_eq!(client.get("/ready").send().status(), StatusCode::OK);
        shutdown.trigger();
        let r = client.get("/ready").send();
        assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(r.json::<Health>().status, "OUT_OF_SERVICE");
        assert_eq!(client.get("/health").send().status(), StatusCode::OK, "still alive while draining");
    }

    #[test]
    fn names_and_errors_are_json_escaped() {
        assert_eq!(super::json_str("a\"b\\c\n"), r#""a\"b\\c\u000a""#);
    }
}
