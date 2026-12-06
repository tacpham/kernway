---
kep: 0011
title: Request deadlines — cancel by drop, an explicit Deadline in the request scope
status: Draft
created: 2026-12-01
decided:
---

# KEP-0011: Request deadlines

## Summary

A handler may run for at most a configured time. `RequestTimeout` (a middleware) puts a
`Deadline` in the request scope and runs the rest of the chain under it; when the
deadline passes, the handler's future is **dropped** and the client gets `503`.
Dropping a future is Rust's cancellation: every query, HTTP call or Redis command the
handler was awaiting is dropped with it, and each releases what it held. A handler that
wants to bound one downstream call by the request's remaining time reads the `Deadline`
from the scope and calls `deadline.within(future)`. There is no ambient, implicitly
propagated deadline.

## Motivation

On a thread-per-core server a request that waits on a slow dependency is not "just one
thread blocked": it holds a pooled connection of its shard, memory, and a place in that
shard's queue, while new requests keep arriving on the same core. Without an upper bound
a wedged upstream turns into a slowly filling shard, then a connection pool exhausted,
then every request on that core timing out at the client. Until now Kernway bounded
connections (idle timeout, keep-alive) but not handlers.

Expected outcome: a deployment sets `kernway.server.request-timeout-secs` (or layers
`RequestTimeout::new(..)`), and no handler holds its shard's resources past it.

## Guide-level explanation

```rust
app.layer(RequestTimeout::new(Duration::from_secs(10)).except_prefix("/events"))
```

or from configuration:

```properties
kernway.server.request-timeout-secs   = 10
kernway.server.request-timeout-except = /events, /ws
```

- A request that finishes in time is untouched.
- One that does not is answered `503 Service Unavailable` (problem+json) at the
  deadline, the handler future is dropped, and a warning is logged with method and path.
- The deadline covers the time until the handler returns its `Response`. A streamed body
  (SSE, downloads) and an upgraded WebSocket run on afterwards under the connection's
  idle timeout; long-poll endpoints whose handler is meant to wait are listed in
  `except`.
- Nested `RequestTimeout`s keep the earliest deadline: an inner layer can shorten the
  time left, never extend it.

Inside a handler:

```rust
let deadline = scope.get::<Deadline>()?;
if deadline.remaining() < Duration::from_millis(50) { return cached_answer(); }
let user = deadline.within(http.get(url)).await.map_err(|_| too_slow())??;
```

## Reference-level explanation

- `Deadline { at: Instant }` — `after`, `at`, `remaining`, `is_expired`, `within(fut)`
  (= `rt_core::timeout(remaining, fut)`). `Copy`, `Send + Sync`, stored in the
  `RequestScope` (KEP-0005).
- `RequestTimeout` computes `min(existing deadline, now + timeout)`, sets it, and awaits
  `deadline.within(next.run(req, scope))`.
- Cancellation safety rests on what the drivers already guarantee, each covered by tests:
  - `SqlDb` poisons a connection when it is checked out and marks it healthy only when the
    operation finishes, so a future dropped mid-query never returns its connection to the
    pool (`cancelled_transactions_leave_the_pool_clean` in the SQL conformance suite, run
    for every SQL driver).
  - SQLite interrupts a running statement when its future is dropped
    (`a_cancelled_query_is_interrupted_and_the_connection_is_free_at_once`).
  - The Redis and HTTP client pools hand out connections by value; a dropped command
    drops its connection instead of checking it back in.
- Not specified: telling the *server* to stop a query whose client went away (MySQL
  `KILL QUERY`, PostgreSQL `CancelRequest`). Dropping the connection stops the client's
  work; the server notices the disconnect on its own schedule. See Future possibilities.

## Drawbacks

- **503 for a slow request may be the wrong answer** for endpoints doing non-idempotent
  work: the handler is cancelled at an arbitrary `await`, possibly after a write was sent.
  The same is true of a client-side timeout; handlers that must not stop half-way wrap
  their critical section in a transaction (rolled back when dropped) or are exempted.
- **No automatic propagation.** A handler that calls three services sequentially and wants
  each bounded by the remainder must pass the deadline itself.
- **Server-side work may outlive the request** until the database notices the disconnect.

## Rationale and alternatives

**Ambient propagation (Go's `context.Context`, gRPC deadlines, a task-local).** Every
outgoing call would silently pick up the remaining time. Go needs this because it cannot
cancel a goroutine from outside; Rust can — dropping the outer future cancels everything
inside it — so the main benefit already exists without any propagation. What remains
(bounding one call by less than the remainder) is rare enough to be explicit, and a
task-local is the "simulate a JVM/ThreadLocal mechanism" KEP-0001 warns against.

**Spring MVC's `spring.mvc.async.request-timeout`.** Spring times out only async
requests and cannot interrupt the worker thread of a blocking one; the work continues
after the client got its error. Kernway's handlers are all async (KEP-0006), so the
timeout applies uniformly and actually stops the work.

**504 instead of 503.** 504 means an upstream *gateway* timed out; here the server
itself gave up. 503 with a problem body is what Spring and most proxies emit for a
server-side request timeout.

## Prior art

- **Go `net/http` `TimeoutHandler`** (503 after a deadline) and `context.WithDeadline`.
- **tower `Timeout` layer** (axum) — drop-based cancellation like this one.
- **gRPC deadlines** — propagated on the wire; a possible future for Kernway's own
  clients.
- **Spring** `spring.mvc.async.request-timeout`, WebFlux `.timeout()` on a `Mono`.

## Unresolved questions

- ~~Whether `KernwayApp` should install `RequestTimeout` by default.~~ Decided: opt-in,
  as in the frameworks people come from — axum (tower `Timeout` is a layer you add),
  actix-web (no handler timeout, only `client_request_timeout` for the head) and Spring
  MVC (`spring.mvc.async.request-timeout` unset) bound no handler by default. An app
  turns it on with `RequestTimeout::from_config` (`DEFAULT_TIMEOUT_SECS` = 30 when the
  key is absent).

## Future possibilities

- Server-side cancellation on drop: MySQL `KILL QUERY` on a side connection, PostgreSQL
  `CancelRequest`, MSSQL attention packet — sent when a query future is dropped.
  PostgreSQL: done — a connection dropped with a request in flight sends `CancelRequest`
  (`a_statement_whose_future_is_dropped_is_cancelled_on_the_server`). MySQL: done — a
  connection dropped mid-command sends `KILL QUERY` from a side connection
  (`a_query_whose_future_is_dropped_is_killed_on_the_server`). MSSQL: nothing to
  send — SQL Server watches the socket for ATTENTION throughout a request and ends it
  the moment the connection closes (measured: gone within milliseconds, a CPU-bound
  join included; `a_statement_whose_future_is_dropped_stops_on_the_server`). An
  ATTENTION sent from `Drop` was tried and changed nothing measurable, so it is not
  shipped.
- ~~A `grpc-timeout`/`deadline` header on Kernway's HTTP client, set from a `Deadline`.~~
  Not adopted for HTTP: no common HTTP client sends one (reqwest, Spring `RestClient` /
  `WebClient`, OkHttp, Go `net/http`) and no HTTP server reads one; deadlines travel on
  the wire only in gRPC (`grpc-timeout`). A handler bounds a downstream call with
  `Deadline::within`, and dropping the request drops the call. Revisit with a gRPC
  client, where the header is the protocol's.
- Per-route timeouts once routes carry metadata.
