//! Handler panic isolation: a panic becomes a 500 (or the app's own response).

use super::*;

/// A caller-supplied response for a caught panic — set with
/// [`AppBuilder::on_panic`], registered as a bean so the dispatch can find it.
pub(crate) struct PanicHandler(pub(crate) Box<dyn Fn(&str) -> Response + Send + Sync>);

/// Wraps the request future so a panic on any poll is caught and turned into a
/// `500` — the async equivalent of the sync path's per-request `catch_unwind`
/// (the KEP-0002/KEP-0006 follow-on). Universal: every request goes through it,
/// independent of which middleware are installed. A caller's `on_panic` handler
/// customises the response; otherwise a default RFC 7807 `500`.
pub(super) struct CatchUnwind<'a> {
    pub(super) inner: BoxFuture<'a, Response>,
    pub(super) on_panic: Option<Arc<PanicHandler>>,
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
pub(super) fn panic_message(payload: &(dyn Any + Send)) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "unknown panic".to_string()
    }
}

/// The `500` a caught panic becomes — RFC 7807, no internal detail leaked to the client.
pub(super) fn panic_response() -> Response {
    Response::new(StatusCode::INTERNAL_SERVER_ERROR)
        .content_type("application/json; charset=utf-8")
        .body(
            br#"{"status":500,"title":"Internal Server Error","detail":"the request handler failed"}"#.to_vec(),
        )
}
