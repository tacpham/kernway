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

/// Run the matched handler (the terminal of the middleware chain). The handler
/// owns the request and returns a `'static` future, so nothing here is borrowed
/// across its `await`.
pub(crate) fn run_handler(
    req: Request,
    router: &Router,
    scope: &RequestScope,
) -> BoxFuture<'static, Response> {
    match router.find(&req.method, &req.path) {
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
