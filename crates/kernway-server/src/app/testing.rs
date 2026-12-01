//! An in-process test client — drive a built [`KernwayApp`] without a socket.
//!
//! Spring has `MockMvc`; Kernway's handlers are plain `async fn`s and the app is a value,
//! so a test can run requests straight through it. Each request is written as HTTP/1.1
//! bytes and decoded by the **same parser the server uses** (so query strings, header
//! validation and framing behave as on the wire), then served exactly as a connection
//! would: static files first, then the middleware chain, security, the router and the
//! handler, with the same panic isolation. Only the socket is skipped.
//!
//! ```rust,ignore
//! let app = KernwayApp::builder()
//!     .layer(HttpSecurity::new().authenticated("/api/**").build())
//!     .get("/api/me", me)
//!     .build();
//! let client = app.test_client();
//!
//! assert_eq!(client.get("/api/me").send().status, StatusCode::UNAUTHORIZED);
//! let resp = client.post("/login").json(&creds).send();   // Set-Cookie is remembered…
//! let me: User = client.get("/api/me").send().json();     // …and sent back
//! ```
//!
//! `send()` runs the request on its own executor and blocks; inside an async test use
//! `send_async().await`. Cookies a response sets are kept and sent on later requests (a
//! minimal jar: name/value, removal by `Max-Age=0` or an empty value — no domain/path
//! scoping). Bodies above the server's in-memory request limit are not spooled to disk
//! here; streaming uploads are tested over a real socket.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex, PoisonError};

use di_core::AppContext;
use kernway_core::error::StatusCode;
use kernway_core::fields::Headers;
use kernway_core::response::{Body, Response};
use kernway_http::{parse_bytes, Parsed};
use kernway_static::StaticFiles;
use serde::de::DeserializeOwned;
use serde::Serialize;

use super::{handle, try_static, KernwayApp};
use crate::middleware::Middleware;
use crate::router::Router;

impl KernwayApp {
    /// An in-process client for this app — see [`TestClient`]: requests go through
    /// the server's parser, middleware, security and router, with no socket.
    #[must_use]
    pub fn test_client(&self) -> TestClient {
        TestClient {
            router: Arc::clone(&self.router),
            context: Arc::clone(&self.context),
            middlewares: Arc::clone(&self.middlewares),
            static_files: self.static_files.clone(),
            remote_addr: SocketAddr::from(([127, 0, 0, 1], 40_000)),
            cookies: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

/// Runs requests through a built app without a socket. Cheap to clone; clones share
/// the cookie jar.
#[derive(Clone)]
pub struct TestClient {
    router: Arc<Router>,
    context: Arc<AppContext>,
    middlewares: Arc<Vec<Arc<dyn Middleware>>>,
    static_files: Option<Arc<StaticFiles>>,
    remote_addr: SocketAddr,
    cookies: Arc<Mutex<Vec<(String, String)>>>,
}

impl TestClient {
    /// A request with any method.
    pub fn request(&self, method: &str, target: &str) -> TestRequest<'_> {
        TestRequest { client: self, method: method.to_string(), target: target.to_string(), headers: Vec::new(), body: Vec::new(), remote_addr: self.remote_addr }
    }

    /// A `GET`.
    pub fn get(&self, target: &str) -> TestRequest<'_> {
        self.request("GET", target)
    }

    /// A `POST`.
    pub fn post(&self, target: &str) -> TestRequest<'_> {
        self.request("POST", target)
    }

    /// A `PUT`.
    pub fn put(&self, target: &str) -> TestRequest<'_> {
        self.request("PUT", target)
    }

    /// A `PATCH`.
    pub fn patch(&self, target: &str) -> TestRequest<'_> {
        self.request("PATCH", target)
    }

    /// A `DELETE`.
    pub fn delete(&self, target: &str) -> TestRequest<'_> {
        self.request("DELETE", target)
    }

    /// The client address requests appear to come from (default `127.0.0.1:40000`).
    #[must_use]
    pub fn with_remote_addr(mut self, addr: SocketAddr) -> Self {
        self.remote_addr = addr;
        self
    }

    /// The cookies currently held, as `(name, value)`.
    #[must_use]
    pub fn cookies(&self) -> Vec<(String, String)> {
        self.jar().clone()
    }

    /// Forget every cookie (log out, in effect).
    pub fn clear_cookies(&self) {
        self.jar().clear();
    }

    fn jar(&self) -> std::sync::MutexGuard<'_, Vec<(String, String)>> {
        self.cookies.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn remember(&self, response: &Response) {
        let mut jar = self.jar();
        for (name, value) in response.headers.iter() {
            if !name.eq_ignore_ascii_case("set-cookie") {
                continue;
            }
            let mut attrs = value.split(';');
            let Some((k, v)) = attrs.next().and_then(|kv| kv.split_once('=')) else { continue };
            let (k, v) = (k.trim().to_string(), v.trim().to_string());
            let removed = v.is_empty() || attrs.any(|a| a.trim().eq_ignore_ascii_case("max-age=0"));
            jar.retain(|(name, _)| *name != k);
            if !removed {
                jar.push((k, v));
            }
        }
    }
}

/// A request being built; finish it with [`send`](Self::send) or
/// [`send_async`](Self::send_async).
#[must_use = "a request does nothing until it is sent"]
pub struct TestRequest<'c> {
    client: &'c TestClient,
    method: String,
    target: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
    remote_addr: SocketAddr,
}

impl TestRequest<'_> {
    /// Add a header.
    pub fn header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.to_string(), value.to_string()));
        self
    }

    /// Set a raw body.
    pub fn body(mut self, body: impl Into<Vec<u8>>) -> Self {
        self.body = body.into();
        self
    }

    /// Set a JSON body (and `Content-Type: application/json`).
    ///
    /// # Panics
    /// If `value` does not serialize.
    pub fn json<T: Serialize>(self, value: &T) -> Self {
        let body = serde_json::to_vec(value).expect("test body serializes to JSON");
        self.header("content-type", "application/json").body(body)
    }

    /// Set a form body (`application/x-www-form-urlencoded`).
    pub fn form(self, pairs: &[(&str, &str)]) -> Self {
        let body = pairs.iter().map(|(k, v)| format!("{}={}", form_encode(k), form_encode(v))).collect::<Vec<_>>().join("&");
        self.header("content-type", "application/x-www-form-urlencoded").body(body)
    }

    /// Make this one request appear to come from `addr`.
    pub fn remote_addr(mut self, addr: SocketAddr) -> Self {
        self.remote_addr = addr;
        self
    }

    /// Send it on a fresh executor and wait for the response.
    ///
    /// # Panics
    /// When called on a thread already running an executor — use
    /// [`send_async`](Self::send_async) there.
    pub fn send(self) -> TestResponse {
        rt_core::Executor::new().expect("an executor for the test request").block_on(self.send_async()).expect("the test request ran")
    }

    /// Send it on the current executor.
    pub async fn send_async(self) -> TestResponse {
        let client = self.client;
        let wire = self.encode();
        let mut request = match parse_bytes(&wire) {
            Ok(Parsed::Complete { request, .. }) => request,
            Ok(Parsed::Incomplete) => return TestResponse::from_status(StatusCode::BAD_REQUEST, "incomplete request"),
            // The server answers a request it cannot parse with this status and closes.
            Err(err) => return TestResponse::from_status(StatusCode(err.status()), &err.to_string()),
        };
        request.remote_addr = Some(self.remote_addr);
        let response = match try_static(client.static_files.as_deref(), &client.router, &request).await {
            Some(file) => file,
            None => handle(request, &client.router, &client.context, &client.middlewares).await,
        };
        client.remember(&response);
        TestResponse::collect(response).await
    }

    /// The request as HTTP/1.1 bytes, with the jar's cookies and a `Content-Length`.
    fn encode(&self) -> Vec<u8> {
        let mut head = format!("{} {} HTTP/1.1\r\nhost: localhost\r\n", self.method, self.target);
        for (name, value) in &self.headers {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        let jar = self.client.jar();
        let has_cookie_header = self.headers.iter().any(|(n, _)| n.eq_ignore_ascii_case("cookie"));
        if !jar.is_empty() && !has_cookie_header {
            let cookies = jar.iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join("; ");
            head.push_str(&format!("cookie: {cookies}\r\n"));
        }
        drop(jar);
        if !self.body.is_empty() || matches!(self.method.as_str(), "POST" | "PUT" | "PATCH") {
            head.push_str(&format!("content-length: {}\r\n", self.body.len()));
        }
        head.push_str("\r\n");
        let mut wire = head.into_bytes();
        wire.extend_from_slice(&self.body);
        wire
    }
}

/// `application/x-www-form-urlencoded` for one key or value.
fn form_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'*' => out.push(b as char),
            b' ' => out.push('+'),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// A response with its body collected.
#[derive(Debug)]
pub struct TestResponse {
    /// Status code.
    pub status: StatusCode,
    /// Response headers.
    pub headers: Headers,
    /// The whole body (a file or a stream read to the end; empty for an upgrade).
    pub body: Vec<u8>,
    /// Whether the handler switched protocols (a WebSocket handshake answered `101`).
    pub upgraded: bool,
}

impl TestResponse {
    fn from_status(status: StatusCode, detail: &str) -> Self {
        Self { status, headers: Headers::new(), body: detail.as_bytes().to_vec(), upgraded: false }
    }

    async fn collect(response: Response) -> Self {
        let Response { status, headers, body } = response;
        let mut upgraded = false;
        let body = match body {
            Body::Empty => Vec::new(),
            Body::Bytes(bytes) => bytes,
            Body::File { path, range, .. } => {
                let all = std::fs::read(&path).unwrap_or_default();
                match range {
                    Some((start, end)) => all.get(start as usize..end as usize).map(<[u8]>::to_vec).unwrap_or_default(),
                    None => all,
                }
            }
            Body::Stream { mut source, .. } | Body::Chunked { mut source } => {
                let mut all = Vec::new();
                while let Ok(Some(chunk)) = source.next().await {
                    all.extend_from_slice(&chunk);
                }
                all
            }
            Body::Upgrade { .. } => {
                upgraded = true;
                Vec::new()
            }
        };
        Self { status, headers, body, upgraded }
    }

    /// The value of a header.
    #[must_use]
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name)
    }

    /// The body as UTF-8 text (lossy).
    #[must_use]
    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    /// The body parsed as JSON.
    ///
    /// # Panics
    /// If the body is not JSON of type `T` — with the body in the message.
    #[must_use]
    pub fn json<T: DeserializeOwned>(&self) -> T {
        serde_json::from_slice(&self.body).unwrap_or_else(|e| panic!("response body is not the expected JSON ({e}): {}", self.text()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Access, HttpSecurity, RequestTimeout};
    use di_core::RequestScope;
    use kernway_core::request::Request;
    use kernway_security::SecurityContext;
    use std::time::Duration;

    /// A middleware that authenticates `x-user` (stand-in for a real auth layer).
    struct HeaderAuth;
    impl Middleware for HeaderAuth {
        fn name(&self) -> &'static str {
            "HeaderAuth"
        }
        fn handle<'a>(&'a self, req: Request, scope: &'a RequestScope, next: crate::Next<'a>) -> crate::BoxFuture<'a, Response> {
            if let Some(user) = req.header("x-user") {
                scope.set(SecurityContext::authenticated(user, ["USER"]));
            }
            next.run(req, scope)
        }
    }

    fn app() -> KernwayApp {
        KernwayApp::builder()
            .layer(HeaderAuth)
            .layer(HttpSecurity::new().authenticated("/api/**").any_request(Access::PermitAll).build())
            .layer(RequestTimeout::new(Duration::from_millis(50)))
            .get("/hello", |req: Request, _scope: &RequestScope| async move {
                let who = req.query.get("name").unwrap_or("world").to_string();
                Response::new(StatusCode::OK).body(format!("hello {who}").into_bytes())
            })
            .get("/api/me", |_req: Request, scope: &RequestScope| {
                let user = scope.get::<SecurityContext>().ok().and_then(|c| c.principal().map(String::from));
                async move { Response::new(StatusCode::OK).body(user.unwrap_or_default().into_bytes()) }
            })
            .post("/echo", |req: Request, _scope: &RequestScope| async move {
                Response::new(StatusCode::OK).content_type("application/json").body(req.body.clone())
            })
            .post("/login", |_req: Request, _scope: &RequestScope| async move {
                let mut r = Response::new(StatusCode::OK);
                r.headers.insert("set-cookie", "sid=abc123; Path=/; HttpOnly");
                r
            })
            .post("/logout", |_req: Request, _scope: &RequestScope| async move {
                let mut r = Response::new(StatusCode::OK);
                r.headers.insert("set-cookie", "sid=; Max-Age=0");
                r
            })
            .get("/cookie", |req: Request, _scope: &RequestScope| async move {
                Response::new(StatusCode::OK).body(req.header("cookie").unwrap_or("").as_bytes().to_vec())
            })
            .get("/slow", |_req: Request, _scope: &RequestScope| async move {
                rt_core::sleep(Duration::from_secs(5)).await;
                Response::new(StatusCode::OK)
            })
            .get("/boom", |_req: Request, _scope: &RequestScope| async move {
                if true {
                    panic!("kaboom");
                }
                Response::new(StatusCode::OK)
            })
            .build()
    }

    #[test]
    fn requests_run_through_the_parser_the_chain_and_the_router() {
        let client = app().test_client();
        let r = client.get("/hello?name=kernway%20team").send();
        assert_eq!(r.status, StatusCode::OK);
        assert_eq!(r.text(), "hello kernway team", "query decoded by the server's parser");
        assert_eq!(client.get("/nope").send().status, StatusCode::NOT_FOUND);
    }

    #[test]
    fn security_applies_exactly_as_on_the_wire() {
        let client = app().test_client();
        assert_eq!(client.get("/api/me").send().status, StatusCode::UNAUTHORIZED);
        let r = client.get("/api/me").header("x-user", "ana").send();
        assert_eq!((r.status, r.text().as_str()), (StatusCode::OK, "ana"));
    }

    #[test]
    fn json_bodies_round_trip() {
        #[derive(serde::Serialize, serde::Deserialize, PartialEq, Debug)]
        struct Point {
            x: i32,
            y: i32,
        }
        let r = app().test_client().post("/echo").json(&Point { x: 1, y: -2 }).send();
        assert_eq!(r.json::<Point>(), Point { x: 1, y: -2 });
    }

    #[test]
    fn cookies_are_kept_and_cleared() {
        let client = app().test_client();
        client.post("/login").send();
        assert_eq!(client.get("/cookie").send().text(), "sid=abc123");
        client.post("/logout").send();
        assert!(client.cookies().is_empty());
        assert_eq!(client.get("/cookie").send().text(), "");
    }

    #[test]
    fn timeouts_and_panics_behave_like_production() {
        let client = app().test_client();
        assert_eq!(client.get("/slow").send().status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(client.get("/boom").send().status, StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[test]
    fn a_malformed_request_gets_the_parsers_status() {
        let r = app().test_client().get("/has space").send();
        assert_eq!(r.status, StatusCode::BAD_REQUEST);
    }

    #[test]
    fn send_async_runs_on_the_callers_executor() {
        let client = app().test_client();
        let ex = rt_core::Executor::new().unwrap();
        let status = ex.block_on(async { client.get("/hello").send_async().await.status }).unwrap();
        assert_eq!(status, StatusCode::OK);
    }

    #[test]
    fn handlers_publish_application_events_through_the_bean() {
        use std::rc::Rc;
        use std::sync::atomic::{AtomicU32, Ordering};
        struct Paid(u32);
        let total = Arc::new(AtomicU32::new(0));
        let t = Arc::clone(&total);
        let app = KernwayApp::builder()
            .on("tally", move |e: Rc<Paid>| {
                let t = Arc::clone(&t);
                async move {
                    t.fetch_add(e.0, Ordering::SeqCst);
                    Ok(())
                }
            })
            .post("/pay", |_req: Request, scope: &RequestScope| {
                let bus = scope.get::<crate::EventBus>().expect("the bus is a bean");
                async move {
                    bus.publish(Paid(25)).await.map_err(|e| e.to_string()).unwrap();
                    Response::new(StatusCode::OK)
                }
            })
            .build();
        let client = app.test_client();
        assert_eq!(client.post("/pay").send().status, StatusCode::OK);
        assert_eq!(client.post("/pay").send().status, StatusCode::OK);
        assert_eq!(total.load(Ordering::SeqCst), 50, "listener ran before the handler answered");
    }

    #[test]
    fn form_encoding_escapes_reserved_bytes() {
        assert_eq!(form_encode("a b&c=d/é"), "a+b%26c%3Dd%2F%C3%A9");
    }
}
