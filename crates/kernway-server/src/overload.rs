//! Per-core load shedding — refuse early instead of queueing without bound.
//!
//! On a thread-per-core server each shard serves the connections the kernel handed it;
//! a burst that lands on one core is that core's alone to absorb. Past some number of
//! requests in flight, taking more only makes every one of them slower (they share one
//! core's time) until all of them time out. [`ConcurrencyLimit`] caps the requests one
//! shard runs at once and answers the rest with an immediate `503` and `Retry-After`, so
//! clients back off (or a load balancer retries elsewhere) while the requests already
//! admitted still finish in time.
//!
//! The count is per shard and lives on that shard ([`PerShard`], KEP-0010): admitting a
//! request touches no memory another core uses. Pair it with
//! [`AppBuilder::max_connections_per_shard`](crate::AppBuilder::max_connections_per_shard),
//! which bounds connections (and so memory) the same way one level down, and with
//! [`RequestTimeout`](crate::RequestTimeout), which bounds how long an admitted request
//! may run.
//!
//! ```rust,ignore
//! app.layer(ConcurrencyLimit::per_shard(256).except_prefix("/health"))
//! ```

use std::cell::Cell;
use std::rc::Rc;

use di_core::RequestScope;
use kernway_config::Config;
use kernway_core::error::StatusCode;
use kernway_core::layer::BoxFuture;
use kernway_core::request::Request;
use kernway_core::response::Response;
use rt_core::state::PerShard;

use crate::middleware::{Middleware, Next};

/// Default per-shard cap for [`ConcurrencyLimit::from_config`].
pub const DEFAULT_MAX_IN_FLIGHT: usize = 1024;

/// Middleware capping the requests one shard runs at once ([module docs](self)).
pub struct ConcurrencyLimit {
    max: usize,
    in_flight: PerShard<Cell<usize>>,
    except: Vec<String>,
}

impl ConcurrencyLimit {
    /// At most `max` requests in flight per shard.
    #[must_use]
    pub fn per_shard(max: usize) -> Self {
        Self { max: max.max(1), in_flight: PerShard::new(|| Cell::new(0)), except: Vec::new() }
    }

    /// From `kernway.server.max-in-flight-per-shard` (default
    /// [`DEFAULT_MAX_IN_FLIGHT`]).
    #[must_use]
    pub fn from_config(config: &Config) -> Self {
        Self::per_shard(config.get_or("kernway.server.max-in-flight-per-shard", DEFAULT_MAX_IN_FLIGHT))
    }

    /// Never shed requests under `prefix` — health checks, so an overloaded instance is
    /// still seen as alive rather than restarted mid-burst.
    #[must_use]
    pub fn except_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.except.push(prefix.into());
        self
    }

    /// Requests this shard is running now.
    #[must_use]
    pub fn in_flight(&self) -> usize {
        self.in_flight.get().get()
    }
}

/// One admitted request, counted while it runs (released even if the request is
/// cancelled).
struct Admitted(Rc<Cell<usize>>);

impl Drop for Admitted {
    fn drop(&mut self) {
        self.0.set(self.0.get() - 1);
    }
}

/// The `503` a shed request receives.
fn shed() -> Response {
    let mut response = Response::new(StatusCode::SERVICE_UNAVAILABLE)
        .content_type("application/problem+json")
        .body(br#"{"status":503,"title":"Service Unavailable","detail":"server busy, retry shortly"}"#.to_vec());
    response.headers.insert("retry-after", "1");
    response
}

impl Middleware for ConcurrencyLimit {
    fn name(&self) -> &'static str {
        "ConcurrencyLimit"
    }

    fn handle<'a>(&'a self, req: Request, scope: &'a RequestScope, next: Next<'a>) -> BoxFuture<'a, Response> {
        if self.except.iter().any(|p| req.path.starts_with(p.as_str())) {
            return next.run(req, scope);
        }
        let count = self.in_flight.get();
        if count.get() >= self.max {
            return Box::pin(async { shed() });
        }
        count.set(count.get() + 1);
        let admitted = Admitted(count);
        Box::pin(async move {
            let _admitted = admitted;
            next.run(req, scope).await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::middleware::Terminal;
    use di_core::AppContext;
    use rt_core::Executor;
    use std::time::Duration;

    fn slow_terminal() -> Box<Terminal<'static>> {
        Box::new(|_req, _scope| {
            Box::pin(async {
                rt_core::sleep(Duration::from_millis(50)).await;
                Response::new(StatusCode::OK)
            }) as BoxFuture<'static, Response>
        })
    }

    #[test]
    fn requests_over_the_cap_are_shed_and_admitted_ones_finish() {
        let limit = ConcurrencyLimit::per_shard(2);
        let terminal = slow_terminal();
        let app = AppContext::new();
        let ex = Executor::new().unwrap();
        let statuses = ex
            .block_on(async {
                let scopes: Vec<RequestScope> = (0..4).map(|_| RequestScope::new(&app)).collect();
                // Four arrive together on one shard: two run, two are shed at once.
                let futures: Vec<_> = scopes
                    .iter()
                    .map(|scope| limit.handle(Request::new("GET", "/work"), scope, Next { rest: &[], terminal: &*terminal }))
                    .collect();
                assert_eq!(limit.in_flight(), 2);
                let mut statuses = Vec::new();
                for f in futures {
                    statuses.push(f.await.status);
                }
                statuses
            })
            .unwrap();
        assert_eq!(statuses.iter().filter(|s| **s == StatusCode::OK).count(), 2);
        assert_eq!(statuses.iter().filter(|s| **s == StatusCode::SERVICE_UNAVAILABLE).count(), 2);
        assert_eq!(limit.in_flight(), 0, "slots released when the requests finished");
    }

    #[test]
    fn a_cancelled_request_releases_its_slot() {
        let limit = ConcurrencyLimit::per_shard(1);
        let terminal = slow_terminal();
        let app = AppContext::new();
        let scope = RequestScope::new(&app);
        let f = limit.handle(Request::new("GET", "/"), &scope, Next { rest: &[], terminal: &*terminal });
        assert_eq!(limit.in_flight(), 1);
        drop(f); // e.g. a RequestTimeout gave up on it
        assert_eq!(limit.in_flight(), 0);
    }

    #[test]
    fn exempt_paths_are_never_shed() {
        let limit = ConcurrencyLimit::per_shard(1).except_prefix("/health");
        let terminal = slow_terminal();
        let app = AppContext::new();
        let (a, b) = (RequestScope::new(&app), RequestScope::new(&app));
        let ex = Executor::new().unwrap();
        let (busy, health) = ex
            .block_on(async {
                let busy = limit.handle(Request::new("GET", "/work"), &a, Next { rest: &[], terminal: &*terminal });
                let health = limit.handle(Request::new("GET", "/health"), &b, Next { rest: &[], terminal: &*terminal });
                (busy.await.status, health.await.status)
            })
            .unwrap();
        assert_eq!((busy, health), (StatusCode::OK, StatusCode::OK));
    }

    #[test]
    fn shed_responses_say_when_to_retry() {
        let r = shed();
        assert_eq!(r.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(r.headers.get("retry-after"), Some("1"));
    }

    #[test]
    fn from_config_reads_the_cap() {
        let config = kernway_config::ConfigBuilder::default().parse("kernway.server.max-in-flight-per-shard=8").build();
        assert_eq!(ConcurrencyLimit::from_config(&config).max, 8);
        assert_eq!(ConcurrencyLimit::from_config(&kernway_config::ConfigBuilder::default().build()).max, DEFAULT_MAX_IN_FLIGHT);
    }
}
