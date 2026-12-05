//! `Idempotency-Key`: run a write once, however often the client sends it.
//!
//! A card terminal that times out waiting for `POST /payments` cannot know whether
//! the payment went through; it sends the request again. With the same
//! `Idempotency-Key` header, the [`Idempotency`] middleware answers the second
//! request with the **first one's response** — status, headers and body — and
//! the handler runs once. The protocol is the one Stripe made common and the IETF
//! draft `draft-ietf-httpapi-idempotency-key-header` describes:
//!
//! | The request | The answer |
//! |---|---|
//! | a new key | the handler runs; its response is kept |
//! | a key seen before, same request | the kept response, with `Idempotent-Replayed: true` |
//! | a key seen before, another body, path or method | `422` — a key is for one request |
//! | a key whose first request is still running | `409`, `Retry-After: 1` |
//! | no key | the handler runs as usual (or `400` with [`required`](Idempotency::required)) |
//!
//! ```rust,ignore
//! KernwayApp::builder()
//!     .layer(Idempotency::new(SqlIdempotencyStore::new(move || MySqlConnect(cfg.clone()))))
//! ```
//!
//! A `5xx`, `408` or `429` is not kept: the client may try again for real. Nor is
//! a streamed or file body. Keys are scoped to the caller — the `Authorization`
//! and `Cookie` headers, or what [`scope_by`](Idempotency::scope_by) returns — so
//! one user's key never replays another user's response.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use di_core::RequestScope;
use kernway_core::error::StatusCode;
use kernway_core::idempotency::{Begin, IdempotencyStore, StoredResponse};
use kernway_core::layer::BoxFuture;
use kernway_core::request::Request;
use kernway_core::response::{Body, Response};
use kernway_codec::digest::sha256;
use kernway_codec::hex;

use crate::middleware::{Middleware, Next};

pub use kernway_core::idempotency;

/// The request header.
pub const HEADER: &str = "idempotency-key";
/// The response header on a replay.
pub const REPLAYED: &str = "idempotent-replayed";

/// Response headers that describe this connection or this moment, not the
/// result: never replayed.
const NOT_REPLAYED: &[&str] = &["connection", "content-length", "date", "keep-alive", "transfer-encoding", "x-request-id", "x-release"];

type ScopeFn = Arc<dyn Fn(&Request) -> Option<String> + Send + Sync>;

/// The middleware ([module docs](self)).
pub struct Idempotency {
    store: Arc<dyn IdempotencyStore>,
    methods: Vec<String>,
    required: bool,
    keep: Duration,
    lock: Duration,
    scope: Option<ScopeFn>,
}

impl Idempotency {
    /// Keys kept in `store`, for `POST` and `PATCH`, for a day.
    pub fn new(store: impl IdempotencyStore) -> Self {
        Self {
            store: Arc::new(store),
            methods: vec!["POST".to_string(), "PATCH".to_string()],
            required: false,
            keep: Duration::from_secs(24 * 3600),
            lock: Duration::from_secs(60),
            scope: None,
        }
    }

    /// The methods a key applies to (default `POST`, `PATCH`); others pass through.
    #[must_use]
    pub fn methods(mut self, methods: &[&str]) -> Self {
        self.methods = methods.iter().map(|m| m.to_ascii_uppercase()).collect();
        self
    }

    /// Refuse (`400`) a request of those methods that has no key.
    #[must_use]
    pub fn required(mut self) -> Self {
        self.required = true;
        self
    }

    /// How long a response is kept for replays (default 24 h).
    #[must_use]
    pub fn keep_for(mut self, keep: Duration) -> Self {
        self.keep = keep;
        self
    }

    /// How long a request may hold its key before a retry may take it over —
    /// longer than the slowest handler (default 60 s).
    #[must_use]
    pub fn lock_for(mut self, lock: Duration) -> Self {
        self.lock = lock;
        self
    }

    /// Scope keys to what `scope` returns for a request — the signed-in user, a
    /// tenant — instead of the `Authorization` and `Cookie` headers.
    #[must_use]
    pub fn scope_by(mut self, scope: impl Fn(&Request) -> Option<String> + Send + Sync + 'static) -> Self {
        self.scope = Some(Arc::new(scope));
        self
    }

    /// The store key: the caller's scope, the method, the path and the client's
    /// key, hashed (fixed length, nothing personal stored).
    fn store_key(&self, req: &Request, key: &str) -> String {
        let scope = match &self.scope {
            Some(f) => f(req).unwrap_or_default(),
            None => format!("{}\n{}", req.headers.get("authorization").unwrap_or(""), req.headers.get("cookie").unwrap_or("")),
        };
        let mut material = Vec::with_capacity(scope.len() + key.len() + 16);
        for part in [scope.as_bytes(), b"\0", key.as_bytes()] {
            material.extend_from_slice(part);
        }
        hex::encode(&sha256(&material))
    }
}

/// What identifies the request a key was first used for.
fn fingerprint(req: &Request) -> String {
    let body = req.body_bytes();
    let mut material = Vec::with_capacity(body.len() + req.path.len() + 64);
    material.extend_from_slice(req.method.as_bytes());
    material.push(b' ');
    material.extend_from_slice(req.path.as_bytes());
    material.push(b'?');
    let mut query: Vec<(&str, &str)> = req.query.iter().collect();
    query.sort_unstable();
    for (k, v) in query {
        material.extend_from_slice(k.as_bytes());
        material.push(b'=');
        material.extend_from_slice(v.as_bytes());
        material.push(b'&');
    }
    material.push(b'\n');
    material.extend_from_slice(&body);
    hex::encode(&sha256(&material))
}

/// A key a client may send: 1–255 visible ASCII characters.
fn valid_key(key: &str) -> bool {
    (1..=255).contains(&key.len()) && key.bytes().all(|b| (0x21..=0x7e).contains(&b))
}

impl Middleware for Idempotency {
    fn name(&self) -> &'static str {
        "Idempotency"
    }

    fn handle<'a>(&'a self, req: Request, scope: &'a RequestScope, next: Next<'a>) -> BoxFuture<'a, Response> {
        Box::pin(async move {
            if !self.methods.iter().any(|m| m.eq_ignore_ascii_case(&req.method)) {
                return next.run(req, scope).await;
            }
            let Some(key) = req.headers.get(HEADER).map(str::trim).map(str::to_string) else {
                if self.required {
                    return problem(StatusCode::BAD_REQUEST, "Bad Request", "this request needs an Idempotency-Key header");
                }
                return next.run(req, scope).await;
            };
            if !valid_key(&key) {
                return problem(StatusCode::BAD_REQUEST, "Bad Request", "an Idempotency-Key is 1 to 255 visible ASCII characters");
            }
            let store_key = self.store_key(&req, &key);
            let fingerprint = fingerprint(&req);
            match self.store.begin(&store_key, &fingerprint, self.lock).await {
                Err(e) => {
                    // Running the request without the key could run it twice:
                    // refuse, and let the client retry.
                    kernway_log::error!(target: "kernway_server", "idempotency store unavailable: {e}");
                    let mut r = problem(StatusCode::SERVICE_UNAVAILABLE, "Service Unavailable", "cannot check the Idempotency-Key now; try again");
                    r.headers.insert("retry-after", "1");
                    r
                }
                Ok(Begin::InProgress) => {
                    let mut r = problem(StatusCode(409), "Conflict", "a request with this Idempotency-Key is still being processed");
                    r.headers.insert("retry-after", "1");
                    r
                }
                Ok(Begin::Mismatch) => problem(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "Unprocessable Content",
                    "this Idempotency-Key was used for a different request",
                ),
                Ok(Begin::Replay(stored)) => replay(stored),
                Ok(Begin::Fresh) => {
                    // If this future is dropped (the client went away, a deadline
                    // fired) the key is given back, so a retry is not refused until
                    // the lock lapses.
                    let mut held = Held { store: Some(Arc::clone(&self.store)), key: store_key.clone() };
                    let response = next.run(req, scope).await;
                    let store = held.store.take().expect("held until here");
                    match keepable(&response) {
                        Some(stored) => {
                            if let Err(e) = store.complete(&store_key, &stored, self.keep).await {
                                kernway_log::warn!(target: "kernway_server", "idempotency: cannot keep the response: {e}");
                                let _ = store.abandon(&store_key).await;
                            }
                        }
                        None => {
                            if let Err(e) = store.abandon(&store_key).await {
                                kernway_log::warn!(target: "kernway_server", "idempotency: cannot release the key: {e}");
                            }
                        }
                    }
                    response
                }
            }
        })
    }
}

/// Gives a key back if the request holding it is dropped before it finishes.
struct Held {
    store: Option<Arc<dyn IdempotencyStore>>,
    key: String,
}

impl Drop for Held {
    fn drop(&mut self) {
        if let Some(store) = self.store.take() {
            let key = std::mem::take(&mut self.key);
            if rt_core::try_handle().is_some() {
                rt_core::spawn(async move {
                    let _ = store.abandon(&key).await;
                });
            }
        }
    }
}

/// The response to keep, if it is one a retry should get again.
fn keepable(response: &Response) -> Option<StoredResponse> {
    let status = response.status.0;
    if status >= 500 || status == 408 || status == 429 {
        return None;
    }
    let body = match &response.body {
        Body::Empty => Vec::new(),
        Body::Bytes(b) => b.clone(),
        _ => return None,
    };
    let headers = response
        .headers
        .iter()
        .filter(|(name, _)| !NOT_REPLAYED.iter().any(|n| name.eq_ignore_ascii_case(n)))
        .map(|(n, v)| (n.to_string(), v.to_string()))
        .collect();
    Some(StoredResponse { status, headers, body })
}

fn replay(stored: StoredResponse) -> Response {
    let mut response = Response::new(StatusCode(stored.status));
    for (name, value) in &stored.headers {
        response.headers.append(name, value);
    }
    response.headers.insert(REPLAYED, "true");
    response.body = if stored.body.is_empty() { Body::Empty } else { Body::Bytes(stored.body) };
    response
}

fn problem(status: StatusCode, title: &str, detail: &str) -> Response {
    let body = serde_json::json!({ "status": status.0, "title": title, "detail": detail });
    Response::new(status).content_type("application/problem+json").body(body.to_string().into_bytes())
}

/// Keys in this process's memory: for tests and a single instance. Every shard
/// shares it; a restart or a deploy forgets it — use a database store
/// (`kernway_orm_sql::SqlIdempotencyStore`) when retries may reach another
/// instance or the next release.
#[derive(Default)]
pub struct MemoryIdempotencyStore {
    entries: Mutex<std::collections::HashMap<String, Entry>>,
}

struct Entry {
    fingerprint: String,
    /// `None` while the request runs.
    response: Option<StoredResponse>,
    until: Instant,
}

impl MemoryIdempotencyStore {
    /// An empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn begin_now(&self, key: &str, fingerprint: &str, lock: Duration) -> Begin {
        let now = Instant::now();
        let mut entries = self.entries.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if entries.len() > 1024 {
            entries.retain(|_, e| e.until > now);
        }
        match entries.get(key) {
            Some(e) if e.until > now && e.fingerprint != fingerprint => Begin::Mismatch,
            Some(Entry { response: Some(r), until, .. }) if *until > now => Begin::Replay(r.clone()),
            Some(Entry { response: None, until, .. }) if *until > now => Begin::InProgress,
            _ => {
                entries.insert(key.to_string(), Entry { fingerprint: fingerprint.to_string(), response: None, until: now + lock });
                Begin::Fresh
            }
        }
    }
}

impl IdempotencyStore for MemoryIdempotencyStore {
    fn begin<'a>(&'a self, key: &'a str, fingerprint: &'a str, lock: Duration) -> BoxFuture<'a, Result<Begin, String>> {
        let begun = self.begin_now(key, fingerprint, lock);
        Box::pin(async move { Ok(begun) })
    }

    fn complete<'a>(&'a self, key: &'a str, response: &'a StoredResponse, keep: Duration) -> BoxFuture<'a, Result<(), String>> {
        let mut entries = self.entries.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(e) = entries.get_mut(key) {
            e.response = Some(response.clone());
            e.until = Instant::now() + keep;
        }
        Box::pin(async { Ok(()) })
    }

    fn abandon<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), String>> {
        let mut entries = self.entries.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if entries.get(key).is_some_and(|e| e.response.is_none()) {
            entries.remove(key);
        }
        Box::pin(async { Ok(()) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_are_visible_ascii_up_to_255() {
        assert!(valid_key("8e03978e-40d5-43e8-bc93-6894a57f9324"));
        assert!(!valid_key(""));
        assert!(!valid_key("has space"));
        assert!(!valid_key(&"x".repeat(256)));
    }

    #[test]
    fn a_failure_or_a_stream_is_not_kept_and_volatile_headers_are_dropped() {
        assert!(keepable(&Response::new(StatusCode(503))).is_none());
        assert!(keepable(&Response::new(StatusCode(429))).is_none());
        let mut ok = Response::new(StatusCode::CREATED).content_type("application/json").body(b"{}".to_vec());
        ok.headers.insert("date", "now");
        ok.headers.insert("location", "/payments/9");
        let kept = keepable(&ok).unwrap();
        assert_eq!(kept.status, 201);
        assert!(kept.headers.iter().any(|(n, _)| n == "location"));
        assert!(!kept.headers.iter().any(|(n, _)| n == "date"));
    }

    #[test]
    fn the_memory_store_replays_refuses_a_twin_and_forgets_an_abandoned_key() {
        let store = MemoryIdempotencyStore::new();
        let lock = Duration::from_secs(5);
        assert_eq!(store.begin_now("k", "f", lock), Begin::Fresh);
        assert_eq!(store.begin_now("k", "f", lock), Begin::InProgress);
        assert_eq!(store.begin_now("k", "other", lock), Begin::Mismatch);
        let r = StoredResponse { status: 201, headers: vec![], body: b"ok".to_vec() };
        drop(store.complete("k", &r, Duration::from_secs(60)));
        assert_eq!(store.begin_now("k", "f", lock), Begin::Replay(r));
        assert_eq!(store.begin_now("j", "f", lock), Begin::Fresh);
        drop(store.abandon("j"));
        assert_eq!(store.begin_now("j", "f", lock), Begin::Fresh, "given back");
        assert_eq!(store.begin_now("x", "f", Duration::ZERO), Begin::Fresh);
        assert_eq!(store.begin_now("x", "f", lock), Begin::Fresh, "a lapsed lock is taken over");
    }
}
