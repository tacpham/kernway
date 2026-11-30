//! Prometheus metrics for a Kernway app (feature `metrics`) — the
//! `kernway-metrics` registry served at a path, plus the request metrics every
//! service exports:
//!
//! - `http_requests_total{class}` — responses by status class (`2xx` … `5xx`);
//! - `http_request_duration_seconds` — handling time, as a histogram.
//!
//! Handles are resolved once at startup, so recording a request is a few
//! uncontended atomic adds on the calling shard — no label hashing, no
//! allocation. The process metrics `kernway-metrics` collects (memory, file
//! descriptors, CPU) come with the same scrape.
//!
//! ```rust,ignore
//! App::new().metrics("/metrics").get("/", home).run()
//! ```

use std::sync::{Arc, OnceLock};

use di_core::RequestScope;
use kernway_core::layer::BoxFuture;
use kernway_core::{request::Request, response::Response};
use kernway_metrics::{Counter, Histogram, HistogramConfig};

use crate::middleware::{Middleware, Next};

/// Records every request into the global registry.
pub struct RequestMetrics {
    /// `1xx` … `5xx`, by `status / 100 - 1`; anything else counts as `5xx`.
    by_class: [Counter; 5],
    duration: Histogram,
}

impl RequestMetrics {
    /// The process-wide instance (registered in [`kernway_metrics::global`]
    /// once, however many apps a process builds).
    pub fn global() -> Arc<RequestMetrics> {
        static M: OnceLock<Arc<RequestMetrics>> = OnceLock::new();
        M.get_or_init(|| {
            let reg = kernway_metrics::global();
            let total = reg
                .counter_vec("http_requests_total", "HTTP requests served, by status class.", &["class"])
                .expect("http_requests_total registers once");
            let duration = reg
                .histogram("http_request_duration_seconds", "Time to handle an HTTP request.", HistogramConfig::latency_seconds())
                .expect("http_request_duration_seconds registers once");
            Arc::new(RequestMetrics { by_class: ["1xx", "2xx", "3xx", "4xx", "5xx"].map(|c| total.with(&[c])), duration })
        })
        .clone()
    }

    fn class(status: u16) -> usize {
        match status / 100 {
            1..=5 => usize::from(status / 100 - 1),
            _ => 4,
        }
    }
}

impl Middleware for Arc<RequestMetrics> {
    fn handle<'a>(&'a self, req: Request, scope: &'a RequestScope, next: Next<'a>) -> BoxFuture<'a, Response> {
        Box::pin(async move {
            let timer = self.duration.start_timer();
            let resp = next.run(req, scope).await;
            drop(timer);
            self.by_class[RequestMetrics::class(resp.status.0)].inc();
            resp
        })
    }

    fn name(&self) -> &'static str {
        "RequestMetrics"
    }
}

/// The scrape handler: the global registry in the Prometheus text format.
pub(crate) fn scrape() -> Response {
    kernway_metrics::response(kernway_metrics::global())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_classes() {
        assert_eq!([100, 204, 302, 404, 503, 600, 42].map(RequestMetrics::class), [0, 1, 2, 3, 4, 4, 4]);
        // The same instance however often it is asked for: registration happens once.
        assert!(Arc::ptr_eq(&RequestMetrics::global(), &RequestMetrics::global()));
    }
}
