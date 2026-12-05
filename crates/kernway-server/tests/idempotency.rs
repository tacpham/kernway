//! `Idempotency-Key` through the real connection loop: a retried payment runs
//! once and gets the first answer; a reused key with another body is refused; a
//! failure is not kept; keys are per caller.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use kernway_server::testing::TestClient;
use kernway_server::{Idempotency, KernwayApp, MemoryIdempotencyStore, Request, RequestScope, Response, StatusCode};

fn app(charges: &Arc<AtomicUsize>, layer: Idempotency) -> TestClient {
    let c = Arc::clone(charges);
    let f = Arc::clone(charges);
    KernwayApp::builder()
        .layer(layer)
        .post("/payments", move |req: Request, _s: &RequestScope| {
            let n = c.fetch_add(1, Ordering::SeqCst) + 1;
            let body = String::from_utf8_lossy(&req.body).to_string();
            async move {
                let mut r = Response::new(StatusCode::CREATED)
                    .content_type("application/json")
                    .body(format!(r#"{{"charge":{n},"for":{body}}}"#).into_bytes());
                r.headers.insert("location", &format!("/payments/{n}"));
                r
            }
        })
        .post("/flaky", move |_req: Request, _s: &RequestScope| {
            let n = f.fetch_add(1, Ordering::SeqCst) + 1;
            async move { Response::new(StatusCode(503)).body(format!("try again ({n})").into_bytes()) }
        })
        .get("/payments", |_req: Request, _s: &RequestScope| async { Response::new(StatusCode::OK).body(b"list".to_vec()) })
        .build()
        .test_client()
}

#[test]
fn a_retried_request_runs_once_and_gets_the_first_response() {
    let charges = Arc::new(AtomicUsize::new(0));
    let client = app(&charges, Idempotency::new(MemoryIdempotencyStore::new()));
    let pay = || client.post("/payments").header("idempotency-key", "k-1").header("authorization", "Bearer alice").body(r#"{"amount":10}"#).send();

    let first = pay();
    assert_eq!(first.status(), StatusCode::CREATED);
    assert_eq!(first.header("idempotent-replayed"), None);
    let again = pay();
    assert_eq!(again.status(), StatusCode::CREATED);
    assert_eq!(again.text(), first.text(), "the same body");
    assert_eq!(again.header("location"), Some("/payments/1"));
    assert_eq!(again.header("content-type"), Some("application/json"));
    assert_eq!(again.header("idempotent-replayed"), Some("true"));
    assert_eq!(charges.load(Ordering::SeqCst), 1, "charged once");

    let other = client.post("/payments").header("idempotency-key", "k-2").header("authorization", "Bearer alice").body(r#"{"amount":10}"#).send();
    assert_eq!(other.text(), r#"{"charge":2,"for":{"amount":10}}"#, "a new key is a new payment");
}

#[test]
fn a_key_reused_for_another_request_is_refused() {
    let charges = Arc::new(AtomicUsize::new(0));
    let client = app(&charges, Idempotency::new(MemoryIdempotencyStore::new()));
    client.post("/payments").header("idempotency-key", "k").body(r#"{"amount":10}"#).send();
    let reused = client.post("/payments").header("idempotency-key", "k").body(r#"{"amount":99}"#).send();
    assert_eq!(reused.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(reused.header("content-type"), Some("application/problem+json"));
    assert_eq!(charges.load(Ordering::SeqCst), 1);
}

#[test]
fn keys_belong_to_their_caller() {
    let charges = Arc::new(AtomicUsize::new(0));
    let client = app(&charges, Idempotency::new(MemoryIdempotencyStore::new()));
    let alice = client.post("/payments").header("idempotency-key", "1").header("authorization", "Bearer alice").body("{}").send();
    let bob = client.post("/payments").header("idempotency-key", "1").header("authorization", "Bearer bob").body("{}").send();
    assert_eq!(bob.header("idempotent-replayed"), None, "bob never sees alice's response");
    assert_ne!(alice.text(), bob.text());
    assert_eq!(charges.load(Ordering::SeqCst), 2);
}

#[test]
fn a_server_error_is_not_kept_so_the_retry_runs_for_real() {
    let charges = Arc::new(AtomicUsize::new(0));
    let client = app(&charges, Idempotency::new(MemoryIdempotencyStore::new()));
    let send = || client.post("/flaky").header("idempotency-key", "k").body("{}").send();
    assert_eq!(send().text(), "try again (1)");
    assert_eq!(send().text(), "try again (2)");
}

#[test]
fn without_a_key_requests_pass_unless_it_is_required() {
    let charges = Arc::new(AtomicUsize::new(0));
    let client = app(&charges, Idempotency::new(MemoryIdempotencyStore::new()));
    client.post("/payments").body("{}").send();
    client.post("/payments").body("{}").send();
    assert_eq!(charges.load(Ordering::SeqCst), 2);

    let strict = app(&charges, Idempotency::new(MemoryIdempotencyStore::new()).required());
    assert_eq!(strict.post("/payments").body("{}").send().status(), StatusCode::BAD_REQUEST);
    assert_eq!(strict.get("/payments").send().status(), StatusCode::OK, "reads need no key");
    assert_eq!(strict.post("/payments").header("idempotency-key", "bad key").body("{}").send().status(), StatusCode::BAD_REQUEST);
}
