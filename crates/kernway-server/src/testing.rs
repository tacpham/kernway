//! Test an application without a port: [`TestClient`] sends requests through
//! the same code a real connection runs.
//!
//! ```no_run
//! use kernway_server::{KernwayApp, Request, RequestScope, Response, StatusCode};
//! use kernway_server::testing::TestClient;
//!
//! let app = KernwayApp::builder()
//!     .get("/hello", |_req: Request, _s: &RequestScope| async {
//!         Response::new(StatusCode::OK).body(b"hi".to_vec())
//!     })
//!     .build();
//! let client = TestClient::new(app);
//! let res = client.get("/hello").send();
//! assert_eq!(res.status(), StatusCode::OK);
//! assert_eq!(res.text(), "hi");
//! ```
//!
//! Two modes:
//!
//! - [`TestClient::new`] — the request is encoded to HTTP/1.1 bytes and served
//!   by the real connection loop over an in-memory stream; the response is
//!   parsed back from the bytes that loop wrote. Framing, `Content-Length`,
//!   `HEAD`, the server's limits, middleware, static files and panics behave
//!   exactly as on a socket.
//! - [`TestClient::direct`] — skips the wire: the request goes straight to the
//!   router and the response comes back as the handler built it (no
//!   `Content-Length`, `Date` or `Connection` headers added). Faster; for unit
//!   tests of handlers and middleware.
//!
//! To swap a dependency for a fake, register it with
//! [`AppBuilder::override_bean`](crate::AppBuilder::override_bean) before
//! `build`.

use std::cell::RefCell;
use std::io;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;

use kernway_core::error::StatusCode;
use kernway_core::response::{Body, UpgradedRead, UpgradedWrite};
use kernway_http::{parse_head, ParsedHead};
use rt_core::Shutdown;

use crate::app::KernwayApp;
use crate::conn::h1::serve_connection;
use crate::conn::Transport;
use crate::dispatch::{dispatch, Dispatched};

impl KernwayApp {
    /// A [`TestClient`] for this app: requests go through the real connection
    /// loop over an in-memory stream ([`TestClient::new`]).
    #[must_use]
    pub fn test_client(self) -> TestClient {
        TestClient::new(self)
    }
}

/// Sends requests to a built [`KernwayApp`] in process. See the
/// [module docs](self).
pub struct TestClient {
    app: KernwayApp,
    direct: bool,
}

impl TestClient {
    /// A client whose requests go through the HTTP/1.1 codec and the real
    /// connection loop, over an in-memory stream.
    pub fn new(app: KernwayApp) -> Self {
        Self { app, direct: false }
    }

    /// A client that hands requests straight to the router, skipping the
    /// wire. The response is what the handler built.
    pub fn direct(app: KernwayApp) -> Self {
        Self { app, direct: true }
    }

    /// Start a `GET` request.
    pub fn get(&self, path: &str) -> TestRequest<'_> {
        self.request("GET", path)
    }

    /// Start a `HEAD` request.
    pub fn head(&self, path: &str) -> TestRequest<'_> {
        self.request("HEAD", path)
    }

    /// Start a `POST` request.
    pub fn post(&self, path: &str) -> TestRequest<'_> {
        self.request("POST", path)
    }

    /// Start a `PUT` request.
    pub fn put(&self, path: &str) -> TestRequest<'_> {
        self.request("PUT", path)
    }

    /// Start a `PATCH` request.
    pub fn patch(&self, path: &str) -> TestRequest<'_> {
        self.request("PATCH", path)
    }

    /// Start a `DELETE` request.
    pub fn delete(&self, path: &str) -> TestRequest<'_> {
        self.request("DELETE", path)
    }

    /// Start a request with any method. `path` may carry a query string.
    pub fn request(&self, method: &str, path: &str) -> TestRequest<'_> {
        TestRequest {
            client: self,
            method: method.to_string(),
            path: path.to_string(),
            headers: Vec::new(),
            body: Vec::new(),
        }
    }

    /// The application's bean context, to inspect a bean after a request.
    pub fn context(&self) -> &di_core::AppContext {
        &self.app.context
    }
}

/// A request being built; [`send`](Self::send) runs it.
#[must_use = "a request does nothing until it is sent"]
pub struct TestRequest<'a> {
    client: &'a TestClient,
    method: String,
    path: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl TestRequest<'_> {
    /// Add a header.
    pub fn header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.to_string(), value.to_string()));
        self
    }

    /// Set the body.
    pub fn body(mut self, body: impl Into<Vec<u8>>) -> Self {
        self.body = body.into();
        self
    }

    /// Set a JSON body and `Content-Type: application/json`.
    pub fn json<T: serde::Serialize>(self, value: &T) -> Self {
        let body = serde_json::to_vec(value).expect("the value serializes to JSON");
        self.header("content-type", "application/json").body(body)
    }

    /// Run the request and wait for the whole response.
    ///
    /// Runs its own executor, so call it from ordinary (non-async) test code.
    pub fn send(self) -> TestResponse {
        let wire = self.encode();
        let executor = rt_core::Executor::new().expect("an executor for the test request");
        let client = self.client;
        if client.direct {
            executor
                .block_on(send_direct(&client.app, &wire))
                .expect("the executor runs the request")
        } else {
            executor
                .block_on(send_wire(&client.app, wire, &self.method))
                .expect("the executor runs the request")
        }
    }

    /// The request as HTTP/1.1 bytes, closing the connection after one exchange.
    fn encode(&self) -> Vec<u8> {
        let mut head = format!("{} {} HTTP/1.1\r\n", self.method, self.path);
        let has = |name: &str| self.headers.iter().any(|(n, _)| n.eq_ignore_ascii_case(name));
        if !has("host") {
            head.push_str("host: localhost\r\n");
        }
        for (name, value) in &self.headers {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        if !self.body.is_empty() && !has("content-length") && !has("transfer-encoding") {
            head.push_str(&format!("content-length: {}\r\n", self.body.len()));
        }
        if !has("connection") {
            head.push_str("connection: close\r\n");
        }
        head.push_str("\r\n");
        let mut wire = head.into_bytes();
        wire.extend_from_slice(&self.body);
        wire
    }
}

/// Serve `wire` with the real HTTP/1 loop and parse what it wrote.
async fn send_wire(app: &KernwayApp, wire: Vec<u8>, method: &str) -> TestResponse {
    let written = Rc::new(RefCell::new(Vec::new()));
    let transport = MemoryTransport {
        input: wire,
        read: 0,
        written: Rc::clone(&written),
    };
    serve_connection(
        transport,
        Arc::clone(&app.router),
        Arc::clone(&app.context),
        Arc::clone(&app.middlewares),
        app.static_files.clone(),
        Arc::clone(&app.conn),
        Shutdown::new(),
    )
    .await;
    let bytes = written.borrow();
    TestResponse::parse(&bytes, method.eq_ignore_ascii_case("HEAD"))
        .unwrap_or_else(|why| panic!("the server's response is not valid HTTP/1.1 ({why}): {:?}", String::from_utf8_lossy(&bytes)))
}

/// Parse `wire` into a request and hand it to the router directly.
async fn send_direct(app: &KernwayApp, wire: &[u8]) -> TestResponse {
    let ParsedHead::Complete { mut request, head_end, .. } =
        parse_head(wire).unwrap_or_else(|e| panic!("the test request is not valid HTTP/1.1: {e}"))
    else {
        panic!("the test request head is incomplete");
    };
    request.body = wire[head_end..].to_vec();
    request.remote_addr = Some(test_peer());
    let Dispatched { response, is_head, .. } = dispatch(
        request,
        &app.router,
        &app.context,
        &app.middlewares,
        app.static_files.as_deref(),
        &app.conn.limits,
    )
    .await;
    let status = response.status;
    let headers = response
        .headers
        .iter()
        .map(|(n, v)| (n.to_string(), v.to_string()))
        .collect();
    let body = if is_head { Vec::new() } else { collect_body(response.body).await };
    TestResponse { status, headers, body }
}

/// Read a response body of any kind to the end.
async fn collect_body(body: Body) -> Vec<u8> {
    match body {
        Body::Empty | Body::Upgrade { .. } => Vec::new(),
        Body::Bytes(bytes) => bytes,
        Body::File { path, range, .. } => {
            let all = rt_core::spawn_blocking(move || std::fs::read(path))
                .await
                .and_then(Result::ok)
                .unwrap_or_default();
            match range {
                Some((start, end)) => all
                    .get(start as usize..(end as usize).min(all.len()))
                    .map(<[u8]>::to_vec)
                    .unwrap_or_default(),
                None => all,
            }
        }
        Body::Stream { mut source, .. } | Body::Chunked { mut source } => {
            let mut out = Vec::new();
            while let Ok(Some(chunk)) = source.next().await {
                out.extend_from_slice(&chunk);
            }
            out
        }
    }
}

fn test_peer() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 0))
}

/// The request bytes in, the response bytes out; end of stream once the
/// request has been read.
struct MemoryTransport {
    input: Vec<u8>,
    read: usize,
    written: Rc<RefCell<Vec<u8>>>,
}

impl Transport for MemoryTransport {
    async fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let rest = &self.input[self.read..];
        let n = rest.len().min(buf.len());
        buf[..n].copy_from_slice(&rest[..n]);
        self.read += n;
        Ok(n)
    }

    async fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        self.written.borrow_mut().extend_from_slice(buf);
        Ok(())
    }

    async fn write_head_body(&mut self, head: &[u8], body: &[u8]) -> io::Result<()> {
        let mut out = self.written.borrow_mut();
        out.extend_from_slice(head);
        out.extend_from_slice(body);
        Ok(())
    }

    fn shutdown_write(&mut self) {}

    fn peer_addr(&self) -> Option<SocketAddr> {
        Some(test_peer())
    }

    fn upgrade(self) -> Option<(Box<dyn UpgradedRead>, Box<dyn UpgradedWrite>)> {
        None
    }
}

/// A complete response: status, headers in the order sent, and body.
#[derive(Debug, Clone)]
pub struct TestResponse {
    status: StatusCode,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl TestResponse {
    /// The status code.
    pub fn status(&self) -> StatusCode {
        self.status
    }

    /// The first header named `name` (case-insensitive).
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    /// Every header, in the order sent.
    pub fn headers(&self) -> &[(String, String)] {
        &self.headers
    }

    /// The body bytes (decoded from chunked framing if it was chunked).
    pub fn body(&self) -> &[u8] {
        &self.body
    }

    /// The body as UTF-8 text (lossy).
    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    /// The body parsed as JSON.
    ///
    /// # Panics
    /// If the body is not JSON of that shape — a failed assertion, in a test.
    pub fn json<T: serde::de::DeserializeOwned>(&self) -> T {
        serde_json::from_slice(&self.body)
            .unwrap_or_else(|e| panic!("the response body is not the expected JSON ({e}): {}", self.text()))
    }

    /// Parse the first response in `wire`.
    fn parse(wire: &[u8], is_head: bool) -> Result<Self, String> {
        let head_end = wire
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .ok_or("no end of head")?
            + 4;
        let head = std::str::from_utf8(&wire[..head_end]).map_err(|_| "head is not UTF-8")?;
        let mut lines = head.split("\r\n");
        let status_line = lines.next().ok_or("no status line")?;
        let code = status_line
            .split(' ')
            .nth(1)
            .and_then(|c| c.parse::<u16>().ok())
            .ok_or("no status code")?;
        let headers: Vec<(String, String)> = lines
            .filter(|l| !l.is_empty())
            .filter_map(|l| l.split_once(':'))
            .map(|(n, v)| (n.trim().to_string(), v.trim().to_string()))
            .collect();
        let find = |name: &str| {
            headers
                .iter()
                .find(|(n, _)| n.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.as_str())
        };
        let rest = &wire[head_end..];
        let no_body = is_head || code == 204 || code == 304 || (100..200).contains(&code);
        let body = if no_body {
            Vec::new()
        } else if find("transfer-encoding").is_some_and(|v| v.eq_ignore_ascii_case("chunked")) {
            let mut decoder = kernway_http::chunked::ChunkDecoder::new();
            let mut input = rest.to_vec();
            let mut out = Vec::new();
            decoder.pull(&mut input, &mut out).map_err(|e| e.to_string())?;
            if !decoder.is_done() {
                return Err("chunked body did not end".into());
            }
            out
        } else if let Some(len) = find("content-length") {
            let len: usize = len.parse().map_err(|_| "bad content-length")?;
            rest.get(..len).ok_or("body shorter than its content-length")?.to_vec()
        } else {
            rest.to_vec()
        };
        Ok(Self {
            status: StatusCode(code),
            headers,
            body,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kernway_core::request::Request;
    use kernway_core::response::Response;
    use di_core::RequestScope;

    struct Greeting(&'static str);

    fn app() -> KernwayApp {
        builder().build()
    }

    fn builder() -> crate::AppBuilder {
        KernwayApp::builder()
            .config(kernway_config::Config::builder().build())
            .context({
                let mut ctx = di_core::AppContext::new();
                ctx.register_instance(Arc::new(Greeting("hello"))).unwrap();
                ctx
            })
            .get("/greet", |_req: Request, scope: &RequestScope| {
                let greeting = scope.get::<Greeting>().unwrap().0;
                async move { Response::new(StatusCode::OK).body(greeting.as_bytes().to_vec()) }
            })
            .post("/echo", |req: Request, _s: &RequestScope| async move {
                Response::new(StatusCode::OK).content_type("application/json").body(req.body)
            })
            .get("/boom", |_req: Request, _s: &RequestScope| async {
                if true {
                    panic!("kaboom");
                }
                Response::new(StatusCode::OK)
            })
    }

    #[test]
    fn the_wire_mode_returns_what_a_socket_would() {
        let client = TestClient::new(app());
        let res = client.get("/greet").send();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(res.text(), "hello");
        assert_eq!(res.header("content-length"), Some("5"), "framing added by the real loop");
        assert_eq!(res.header("connection"), Some("close"));
    }

    #[test]
    fn head_gets_the_get_headers_and_no_body() {
        let client = TestClient::new(app());
        let res = client.head("/greet").send();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(res.header("content-length"), Some("5"));
        assert!(res.body().is_empty());
    }

    #[test]
    fn json_round_trips_in_both_modes() {
        let value = serde_json::json!({"name": "kernway", "n": 3});
        for client in [TestClient::new(app()), TestClient::direct(app())] {
            let res = client.post("/echo").json(&value).send();
            assert_eq!(res.status(), StatusCode::OK);
            assert_eq!(res.json::<serde_json::Value>(), value);
        }
    }

    #[test]
    fn a_panicking_handler_is_a_500_like_in_production() {
        for client in [TestClient::new(app()), TestClient::direct(app())] {
            assert_eq!(client.get("/boom").send().status(), StatusCode::INTERNAL_SERVER_ERROR);
        }
    }

    #[test]
    fn an_unknown_path_is_a_404() {
        assert_eq!(TestClient::new(app()).get("/nope").send().status(), StatusCode::NOT_FOUND);
    }

    #[test]
    fn the_direct_mode_returns_the_response_as_built() {
        let res = TestClient::direct(app()).get("/greet").send();
        assert_eq!(res.text(), "hello");
        assert_eq!(res.header("content-length"), None, "no wire, no framing headers");
    }

    #[test]
    fn override_bean_swaps_a_dependency_for_a_fake() {
        let app = builder().override_bean(Arc::new(Greeting("fake"))).build();
        assert_eq!(TestClient::new(app).get("/greet").send().text(), "fake");
    }
}
