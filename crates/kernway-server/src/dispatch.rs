//! From a parsed request to a response: the middleware chain, the matched
//! handler, and what a panic or a miss turns into.

use std::any::Any;
use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskCx, Poll};

use di_core::{AppContext, RequestScope};
use kernway_core::{
    error::StatusCode,
    request::Request,
    response::Response,
};

use crate::{
    middleware::{Middleware, Next},
    router::Router,
};
use kernway_core::layer::BoxFuture;
use kernway_static::StaticFiles;

use crate::limits::ServerLimits;
use crate::static_serve::try_static;

/// Run the matched handler (the terminal of the middleware chain). The handler
/// owns the request and returns a `'static` future, so nothing here is borrowed
/// across its `await`.
pub(crate) fn run_handler(
    req: Request,
    router: &Router,
    scope: &RequestScope,
) -> BoxFuture<'static, Response> {
    // A HEAD with no route of its own is answered by the GET route (RFC 9110
    // §9.3.2): the handler runs as for GET, and the transport sends the headers
    // without the body.
    let found = router.find(&req.method, &req.path).or_else(|| {
        req.method
            .eq_ignore_ascii_case("HEAD")
            .then(|| router.find("GET", &req.path))
            .flatten()
    });
    match found {
        Some((handler, params)) => {
            let mut req = req;
            req.path_params = params;
            handler(req, scope)
        }
        None if req.method.eq_ignore_ascii_case("OPTIONS") => {
            // No explicit OPTIONS route: answer it from the routing table
            // (RFC 9110 §9.3.7). `OPTIONS *` asks about the server as a whole.
            let server_wide = req.path == "*";
            let mut methods = if server_wide {
                router.all_methods()
            } else {
                router.allowed_methods(&req.path)
            };
            // A path no route serves is still a 404, OPTIONS or not.
            if methods.is_empty() && !server_wide {
                return not_found(&req);
            }
            // GET implies HEAD (answered by the GET route): list it beside GET.
            if !methods.iter().any(|m| m == "HEAD") {
                if let Some(at) = methods.iter().position(|m| m == "GET") {
                    methods.insert(at + 1, "HEAD".to_string());
                }
            }
            if !methods.iter().any(|m| m == "OPTIONS") {
                methods.push("OPTIONS".to_string());
            }
            let allow = methods.join(", ");
            Box::pin(async move {
                let mut response = Response::new(StatusCode::NO_CONTENT);
                response.headers.insert("allow", &allow);
                response
            })
        }
        None => not_found(&req),
    }
}

/// The `404` for a request no route answers.
pub(crate) fn not_found(req: &Request) -> BoxFuture<'static, Response> {
    let body = format!(r#"{{"error":"no route for {} {}"}}"#, req.method, req.path);
    Box::pin(async move {
        Response::new(StatusCode::NOT_FOUND)
            .content_type("application/json")
            .body(body.into_bytes())
    })
}

/// What [`dispatch`] produced for one request.
pub(crate) struct Dispatched {
    /// The response to send.
    pub(crate) response: Response,
    /// The request was a `HEAD`: send the headers a `GET` would get, no body.
    pub(crate) is_head: bool,
    /// The connection should close after this response (the handler was cut
    /// off at the request timeout, so its state is in doubt).
    pub(crate) close_after: bool,
}

/// Turn one parsed request into a response, whatever protocol carried it:
/// a static file if one matches, else the router (middleware, then the
/// handler) bounded by [`ServerLimits::request_timeout`].
///
/// A static-file hit is served from the blocking pool so the read never stalls
/// the shard; a miss (no root configured, an unsupported method, a route
/// claims the path, or no such file) falls through to the router.
pub(crate) async fn dispatch(
    request: Request,
    router: &Router,
    context: &AppContext,
    middlewares: &[Arc<dyn Middleware>],
    static_files: Option<&StaticFiles>,
    limits: &ServerLimits,
) -> Dispatched {
    // Read before the request moves into the handler.
    let is_head = request.method.eq_ignore_ascii_case("HEAD");
    if let Some(response) = try_static(static_files, router, &request).await {
        return Dispatched {
            response,
            is_head,
            close_after: false,
        };
    }
    let Some(limit) = limits.request_timeout else {
        return Dispatched {
            response: handle(request, router, context, middlewares).await,
            is_head,
            close_after: false,
        };
    };
    // Dropping the handler future at the deadline is safe for the framework's
    // own clients: a pooled connection caught mid-call is discarded, not
    // returned to the pool.
    match rt_core::timeout(limit, handle(request, router, context, middlewares)).await {
        Ok(response) => Dispatched {
            response,
            is_head,
            close_after: false,
        },
        Err(_) => {
            kernway_log::warn!(
                target: "kernway_server",
                "a handler ran past the request timeout ({limit:?}); answered 503"
            );
            Dispatched {
                response: Response::new(StatusCode::SERVICE_UNAVAILABLE)
                    .content_type("text/plain")
                    .body(b"the request took too long".to_vec()),
                is_head,
                close_after: true,
            }
        }
    }
}

/// Run the async middleware chain and the matched route ([KEP-0006]), with panic
/// isolation: a handler (or middleware) that panics becomes a `500`, so one bad
/// request cannot take down the connection task or the requests sharing it.
pub(crate) async fn handle(
    request: Request,
    router: &Router,
    context: &AppContext,
    middlewares: &[Arc<dyn Middleware>],
) -> Response {
    // Build and run the whole chain *inside* the wrapped future, so a panic caught
    // by `CatchUnwind` covers not just an `.await` deep in a handler but also the
    // eager work of dispatch itself (scope, terminal, `Next::run`).
    let inner: BoxFuture<'_, Response> = Box::pin(async move {
        // One request scope per request (KEP-0005), over the application context.
        // Middleware may set request-scoped beans on it; the handler resolves them.
        let scope = RequestScope::new(context);
        let terminal = move |req: Request, scope: &RequestScope| run_handler(req, router, scope);
        Next {
            rest: middlewares,
            terminal: &terminal,
        }
        .run(request, &scope)
        .await
    });
    // A custom panic response, if the app registered one (`on_panic`).
    let on_panic = context.get::<PanicHandler>().ok();
    CatchUnwind { inner, on_panic }.await
}

/// A caller-supplied response for a caught panic — set with
/// [`AppBuilder::on_panic`], registered as a bean so the dispatch can find it.
pub(crate) struct PanicHandler(pub(crate) Box<dyn Fn(&str) -> Response + Send + Sync>);

/// Wraps the request future so a panic on any poll is caught and turned into a
/// `500` — the async equivalent of the sync path's per-request `catch_unwind`
/// (the KEP-0002/KEP-0006 follow-on). Universal: every request goes through it,
/// independent of which middleware are installed. A caller's `on_panic` handler
/// customises the response; otherwise a default RFC 7807 `500`.
pub(crate) struct CatchUnwind<'a> {
    inner: BoxFuture<'a, Response>,
    on_panic: Option<Arc<PanicHandler>>,
}

impl Future for CatchUnwind<'_> {
    type Output = Response;

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskCx<'_>) -> Poll<Response> {
        let this = self.as_mut().get_mut(); // `inner` is a `Pin<Box<…>>`, so `Unpin`.
                                            // `AssertUnwindSafe`: on a caught panic we return a 500 and drop the future,
                                            // never re-polling it, so no observer sees a broken half-state.
        match catch_unwind(AssertUnwindSafe(|| this.inner.as_mut().poll(cx))) {
            Ok(poll) => poll,
            Err(payload) => {
                let message = panic_message(payload.as_ref());
                kernway_log::error!(target: "kernway_server", "handler panicked: {message}");
                let response = match &this.on_panic {
                    Some(handler) => (handler.0)(&message),
                    None => panic_response(),
                };
                Poll::Ready(response)
            }
        }
    }
}

/// A best-effort message from a panic payload (`&str`/`String`, else a placeholder).
pub(crate) fn panic_message(payload: &(dyn Any + Send)) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "unknown panic".to_string()
    }
}

/// The `500` a caught panic becomes — RFC 7807, no internal detail leaked to the client.
pub(crate) fn panic_response() -> Response {
    Response::new(StatusCode::INTERNAL_SERVER_ERROR)
        .content_type("application/json; charset=utf-8")
        .body(
            br#"{"status":500,"title":"Internal Server Error","detail":"the request handler failed"}"#.to_vec(),
        )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::{block_on, sync_handler};
    use std::time::Duration;

    fn router() -> Router {
        let mut router = Router::new();
        router.add(
            "GET",
            "/ok",
            sync_handler(|_req, _scope| Response::new(StatusCode::OK).body(b"ok".to_vec())),
        );
        router.add(
            "GET",
            "/hang",
            Arc::new(|_req, _scope| Box::pin(std::future::pending::<Response>())),
        );
        router
    }

    #[test]
    fn a_route_answers_and_keeps_the_connection() {
        let limits = ServerLimits::default();
        let out = block_on(dispatch(Request::new("GET", "/ok"), &router(), &AppContext::new(), &[], None, &limits));
        assert_eq!(out.response.status, StatusCode::OK);
        assert!(!out.is_head);
        assert!(!out.close_after);
    }

    #[test]
    fn head_is_reported_so_the_transport_sends_no_body() {
        let limits = ServerLimits::default();
        let out = block_on(dispatch(Request::new("HEAD", "/ok"), &router(), &AppContext::new(), &[], None, &limits));
        assert!(out.is_head);
    }

    #[test]
    fn a_handler_past_the_request_timeout_gets_503_and_closes() {
        let limits = ServerLimits {
            request_timeout: Some(Duration::from_millis(20)),
            ..ServerLimits::default()
        };
        let out = block_on(dispatch(Request::new("GET", "/hang"), &router(), &AppContext::new(), &[], None, &limits));
        assert_eq!(out.response.status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(out.close_after);
    }
}
