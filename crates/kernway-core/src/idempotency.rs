//! Where idempotency keys and the responses they stand for are kept.
//!
//! The `Idempotency` middleware (kernway-server) runs a write once per
//! `Idempotency-Key`: a client that retries — a payment terminal after a timeout,
//! a phone on a flaky network — gets the first response again instead of a second
//! charge. It keeps the keys in an [`IdempotencyStore`]: in memory for one
//! process (kernway-server's `MemoryIdempotencyStore`), or in the app's database
//! so every instance, and the next release after a deploy, sees them
//! (`kernway_orm_sql::SqlIdempotencyStore`).

use std::time::Duration;

use crate::layer::BoxFuture;

/// A response as kept for a replay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredResponse {
    /// The status code.
    pub status: u16,
    /// The headers worth replaying (`content-type`, `location`, the app's own).
    pub headers: Vec<(String, String)>,
    /// The body.
    pub body: Vec<u8>,
}

/// What [`IdempotencyStore::begin`] found for a key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Begin {
    /// Nobody has this key (or its last holder gave up): the caller holds it now
    /// and runs the request, then calls [`complete`](IdempotencyStore::complete)
    /// or [`abandon`](IdempotencyStore::abandon).
    Fresh,
    /// Another request with this key is running now.
    InProgress,
    /// It ran before: this is what it answered.
    Replay(StoredResponse),
    /// The key was used for a different request (another body, path or method).
    Mismatch,
}

/// Keeps idempotency keys and their responses. `key` is already scoped and
/// hashed by the caller (at most 64 bytes); `fingerprint` identifies the request
/// that first used it.
pub trait IdempotencyStore: Send + Sync + 'static {
    /// Take `key` for a request with `fingerprint`, for at most `lock` (a holder
    /// that never comes back loses it then), or say why not.
    fn begin<'a>(&'a self, key: &'a str, fingerprint: &'a str, lock: Duration) -> BoxFuture<'a, Result<Begin, String>>;

    /// Record the response for `key`, to be replayed for `keep`.
    fn complete<'a>(&'a self, key: &'a str, response: &'a StoredResponse, keep: Duration) -> BoxFuture<'a, Result<(), String>>;

    /// Give `key` up without a response: the request may be tried again.
    fn abandon<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), String>>;
}
