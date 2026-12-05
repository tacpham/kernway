# Idempotent Requests (`Idempotency-Key`)

A card terminal that times out waiting for `POST /payments` cannot tell whether
the payment went through, so it sends the request again. With an
`Idempotency-Key` header the second request gets the **first one's response**
and the handler runs once — no double charge.

```rust,ignore
use kernway_server::Idempotency;
use kernway_orm_sql::SqlIdempotencyStore; // feature "idempotency"

let store = SqlIdempotencyStore::new(move || MySqlConnect(cfg.clone()));
store.ensure_table().await?;

KernwayApp::builder()
    .layer(Idempotency::new(store))
```

The client sends a fresh random key per operation and the same key on every
retry of it:

```http
POST /payments
Idempotency-Key: 8e03978e-40d5-43e8-bc93-6894a57f9324
Content-Type: application/json

{"order": 42, "amount": 1000}
```

| The request | The answer |
|---|---|
| a new key | the handler runs; its response is kept (24 h) |
| the same key, the same request | the kept response, with `Idempotent-Replayed: true` |
| the same key, another body, path or method | `422`: a key is for one request |
| the same key while the first is still running | `409` with `Retry-After: 1` |
| no key | the handler runs as usual |

- A `5xx`, `408` or `429` is not kept: the retry runs for real. A streamed or
  file response is not kept either.
- Keys are scoped to the caller (the `Authorization` and `Cookie` headers), so
  one user's key never replays another user's response. Scope by something else
  with `.scope_by(|req| Some(user_id(req)))`.
- If the store cannot be reached the request is refused with `503` rather than
  run without protection.

| Option | Default | |
|---|---|---|
| `.methods(&["POST", "PUT"])` | `POST`, `PATCH` | which methods a key applies to |
| `.required()` | off | `400` for those methods without a key |
| `.keep_for(d)` | 24 h | how long a response is replayed |
| `.lock_for(d)` | 60 s | how long a running request holds its key; longer than the slowest handler |

## Which store

- `MemoryIdempotencyStore` — one process; forgotten on restart and on deploy.
  For tests and single-instance tools.
- `SqlIdempotencyStore` — the app's database: every instance and the next release
  see the same keys. Tested on SQLite, PostgreSQL and MySQL.
- Your own: implement `kernway_core::idempotency::IdempotencyStore` (three
  methods).

## With durable jobs

An idempotent request and a [background job](background-jobs.md) fit together:
the handler saves the payment and enqueues its settlement in one transaction,
and the key makes sure a retried request does neither twice.
