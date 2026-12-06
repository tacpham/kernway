---
kep: 0010
title: Shard-local state — no contended shared state on the request path
status: Draft
created: 2026-12-01
decided:
---

# KEP-0010: Shard-local state

## Summary

Kernway's runtime is thread-per-core: a request lives and dies on one shard. Its
framework crates, though, keep shared state the way a thread-pool framework does —
one `Mutex`/`RwLock` over a `HashMap`, touched by every shard on every request. Under
load that lock, not the work, sets the speed: measured, a rate-limit check goes from
10 ns on one core to 2.5 µs on twelve, and even a *read* lock on the session store
goes from 12 ns to 4–5 µs. This KEP makes one rule — **on the request path, no
memory written by more than one shard, and no lock taken just to read** — and adds the
primitives that make the rule easy to follow: `PerShard<T>` (each shard its own `T`),
`SharedMap<K, V>` (one globally consistent map whose reads are served from a per-shard
index, without a lock), and `Snapshot<T>` (a rarely-changing value every shard reads
for the cost of one atomic load). It then lists every shared lock in the framework
crates today and what each becomes.

## Motivation

`rt-core` promises "no atomic traffic on the polling hot path". The crates above it
break the promise without meaning to:

| Where | Shared state | Touched |
|---|---|---|
| `kernway-server` `RateLimit` | `RwLock<HashMap<IpAddr, Bucket>>`, **write** lock | every request |
| `kernway-security` `MemorySessionStore` | `RwLock<HashMap<String, SessionRecord>>`, read lock | every authenticated request |
| `kernway-security` `Bans` | `Arc<RwLock<BanList>>`, read lock | every request (`BanFilter`) |
| `kernway-security` activity / presence | `RwLock<HashMap>`, write lock | every request that records |
| `kernway-cache-memory` `InMemoryCache` | `Mutex<HashMap>` + shared `AtomicU64` hit/miss counters | every `get` |
| `kernway-http-client` pool | `Mutex<HashMap<(ThreadId, Origin), Vec<Idle>>>` | every outbound request, twice |
| `kernway-redis` pool | `Mutex<HashMap<ThreadId, Vec<Connection>>>` | every command, twice |
| `kernway-oauth2` JWKS cache | `Mutex<Option<Arc<Jwks>>>` | every token verification |
| `kernway-log` sink | `Mutex<Box<dyn Write>>` held across the write | every log line |

The two connection pools already key by `ThreadId` — they *are* per-shard — and still
take one global lock to find their shard's entry.

### Measured

Each pattern above, reproduced faithfully and run on N threads at once (Apple M-series,
12 cores, `--release`, mean ns per operation per thread, 2 M operations per thread):

| Pattern | 1 | 2 | 4 | 8 | 12 |
|---|---|---|---|---|---|
| Rate limit: global `RwLock` write | 10.7 | 32.6 | 126 | 1 100 | 2 519 |
| Rate limit: 64 padded stripes | 14.4 | 35.4 | 52.5 | 319 | 556 |
| Rate limit: thread-local | 11.2 | 10.6 | 12.4 | 12.2 | 13.4 |
| Cache `get`: `Mutex` + shared counter | 12.6 | 48.6 | 163 | 236 | 303 |
| Cache `get`: thread-local | 8.8 | 8.9 | 9.0 | 9.3 | 11.6 |
| Pool checkout+return: `Mutex<HashMap<ThreadId,_>>` | 28.9 | 101 | 351 | 447 | 705 |
| Pool checkout+return: thread-local | 3.9 | 4.3 | 4.6 | 4.5 | 5.6 |
| Session lookup: global `RwLock` **read** | 12.1 | 87.9 | 553 | 2 349 | 5 674 |
| Session lookup: per-thread snapshot + version | 10.4 | 10.7 | 10.4 | 11.6 | 13.3 |

Three things the numbers say:

1. **A read lock is not free.** `RwLock::read` writes the reader count, so every
   reader drags the lock's cache line to its own core. Twelve readers of a map that
   never changes are slower than one writer.
2. **Striping is not enough.** Sixty-four padded locks cut the rate-limit cost by
   4–5× and still leave it 40× off the thread-local version.
3. **The per-shard versions do not degrade at all**, which is the whole point of the
   runtime.

The same table for the primitives this KEP adds, measured with the real code
(`cargo bench -p rt-core --bench state`, same machine):

| Operation | 1 | 2 | 4 | 8 | 12 |
|---|---|---|---|---|---|
| keyed lookup: `RwLock<HashMap>` read | 11.8 | 75.2 | 340 | 3 349 | 6 796 |
| keyed lookup: `SharedMap::with` | 12.5 | 12.7 | 13.0 | 16.9 | 25.4 |
| per-key counter: `RwLock<HashMap>` write | 9.3 | 28.6 | 122 | 1 166 | 2 530 |
| per-key counter: `SharedMap` + atomic | 14.1 | 20.2 | 21.7 | 28.6 | 55.8 |
| pool checkout+return: `Mutex<HashMap<ThreadId,_>>` | 31.6 | 86.2 | 392 | 517 | 772 |
| pool checkout+return: `PerShard` | 5.6 | 7.0 | 16.3 | 18.6 | 30.8 |
| single value: `RwLock` read | 12.0 | 97.9 | 294 | 1 842 | 6 617 |
| single value: `Snapshot::with` | 5.2 | 8.8 | 7.6 | 9.7 | 18.6 |

(The 12-thread column includes the machine's efficiency cores, which is most of the
remaining rise.)

These are micro-benchmarks — 100% of the loop is the contended operation — so a real
request, which does microseconds of other work, sees less. But a few microseconds of
lock wait per middleware, times several middlewares, on every request of every core,
is precisely the tax thread-per-core exists to remove.

## Guide-level explanation

### The rule

> On the request path, a piece of memory is written by at most one shard, and reading
> shared data takes no lock.

"Request path" means anything run per request, per message, or per connection
checkout. Startup, configuration, a login, an admin action, a background sweep are off
it and may lock freely.

When you need state, ask which of four shapes it is:

| Shape | Example | Use |
|---|---|---|
| **Per-shard** — each shard can keep its own, nobody needs the total right now | connection pools, buffer pools, DNS cache, counters summed on scrape | `PerShard<T>` |
| **One owner** — operations must be serialised in one place | a game room, a document being co-edited, a queue | `CoreMesh` (exists): send the work to the owning shard |
| **Shared, read-mostly, keyed** — every shard must see the same truth | sessions, bans, cache entries, rate-limit buckets | `SharedMap<K, V>` |
| **Shared, single value, rarely changes** | JWKS keys, a reloaded config, a feature-flag set | `Snapshot<T>` |

### `PerShard<T>`

```rust
struct Client { idle: PerShard<RefCell<Vec<Conn>>>, … }
let client = Client { idle: PerShard::new(|| RefCell::new(Vec::new())), … };

let idle = client.idle.get();       // Rc<RefCell<Vec<Conn>>>, this shard's own
let conn = idle.borrow_mut().pop();
```

`PerShard<T>` is `Send + Sync`; the `T` inside is not shared and need not be — it is
built lazily on each thread that asks, by the factory, and only that thread ever sees
it. `get` returns an `Rc<T>`: cheap to clone, `!Send`, so it cannot leak to another
shard. Use a `RefCell`/`Cell` inside for mutation. `for_each_shard` is deliberately
absent: to aggregate (metrics), the shards publish into a `SharedMap` or atomics, as
`kernway-metrics` already does with its padded per-shard slots.

### `SharedMap<K, V>`

```rust
let sessions: SharedMap<String, SessionRecord> = SharedMap::new();

sessions.insert(sid.clone(), record);          // login: takes a stripe lock
sessions.with(&sid, |rec| rec.user.clone());    // every request: no lock
sessions.remove(&sid);                          // logout: stripe lock; every shard
                                                // stops seeing it immediately
```

One map, one truth. Writes go to a striped global map under a lock — fine, they are
off the request path. Each shard keeps its own index of `key → Arc<entry>`; a `get`
looks there first and, on a hit, checks one flag on the entry (`removed`) — no lock,
no write to shared memory. A miss falls back to the global map once and remembers the
entry for next time. Replacing or removing an entry marks the old one removed, so a
shard holding it re-reads on its next access: a removal is visible everywhere as soon
as `remove` returns.

Values are immutable once inserted (`insert` replaces the entry). A value that has to
change in place on the request path — a rate-limit bucket — holds its own atomics, and
then only shards actually serving that key ever touch its cache line.

### `Snapshot<T>`

```rust
let jwks: Snapshot<Jwks> = Snapshot::new(initial);
jwks.with(|keys| keys.find(kid));   // one atomic load while unchanged
jwks.set(fresh);                     // writer: swaps the value, bumps the version
```

Readers keep a per-shard copy of the `Arc<T>` and the version it came with; `get` loads
the shared version (a cache line that stays in every core's cache as long as nobody
writes it) and only re-reads when it moved.

## Reference-level explanation

### Where it lives

`rt_core::state` — next to `mailbox`, with no new dependency. The primitives work on
any thread (a test, the main thread, a blocking worker): "shard" here means "thread",
which on a shard thread is the same thing.

### `PerShard<T>`

- Each instance takes a slot id from a global allocator; ids are reused after drop,
  each with a fresh generation.
- Each thread has a `thread_local!` registry: `Vec<Option<(generation, Rc<dyn Any>)>>`
  indexed by slot id. `get` indexes it, checks the generation, and either clones the
  `Rc` (the hit path: an index, a compare, an `Rc` increment) or calls the factory.
- A stale slot (an id reused by a new `PerShard`) fails the generation check and is
  rebuilt; that is what keeps a dropped `PerShard` from leaking forever and from
  handing its old value to its successor. The old `T` on a thread is dropped the next
  time that thread touches the id, or when the thread exits.
- `get` holds the registry borrow only to clone the `Rc`, so `T`'s factory or the
  caller may use other `PerShard`s re-entrantly.
- No `unsafe`.

### `SharedMap<K, V>`

```rust
pub struct SharedMap<K, V> {
    stripes: Box<[Padded<Mutex<HashMap<K, Arc<Entry<V>>>>>]>,   // the truth
    index: PerShard<RefCell<HashMap<K, Arc<Entry<V>>>>>,       // each shard's view
}
pub struct Entry<V> { value: V, removed: AtomicBool }
```

- **with(key, f)**: look in this shard's index. Hit and not `removed` (an `Acquire`
  load) → run `f(&V)`. Hit but removed, or miss → lock the key's stripe, clone the
  `Arc` if present, run `f`, remember it in the index. Reads hand out `&V` inside a
  closure, never a cloned `Arc`: cloning would increment a shared reference count, the
  very cache-line write this design removes. `get_cloned` returns `V: Clone`;
  `with_or_insert(key, make, f)` inserts on absence under the stripe lock, so concurrent
  first callers agree on one value.
- **insert / remove**: lock the stripe, replace or remove, then mark the old entry
  `removed` (`Release`). A reader that loaded the old entry before the mark returns the
  value it would have returned had it run a moment earlier — the operation is
  linearisable at the mark.
- **Index hygiene**: a shard's index only holds entries that were once in the map.
  Removed ones are dropped when met, and whenever the index doubles in size it sweeps
  out every removed entry (amortised O(1)), so it cannot grow far past the keys the
  shard has seen that are still live.
- **Re-entrancy**: `f` runs with the index borrowed; reading the same map inside `f`
  works, and a key first seen there is served but not remembered (no panic).
- **Absent keys** always reach a stripe lock. A miss-heavy workload (a cache full of
  misses, a flood of forged session ids) therefore still contends; the stripes keep that
  bounded, and a negative index is listed under Future possibilities rather than built
  speculatively.
- `retain(pred)` walks the stripes one at a time (for TTL sweeps, idle eviction).
- Stripe count: `next_power_of_two(4 × available_parallelism)`, each padded to 128
  bytes like `kernway-metrics`' slots.

### `Snapshot<T>`

`Mutex<Arc<T>>` plus an `AtomicU64` version, padded apart. `set`/`update` store the new
`Arc` under the mutex and bump the version (`Release`). `with(f)` compares the shard's
cached version with the shared one (`Acquire`); equal → `f(&cached)`; different → lock,
clone, cache. Writers serialise; readers never lock while the value is stable. `load()`
returns an `Arc<T>` for code off the request path.

### What each existing lock becomes

| Component | Becomes | Behaviour change |
|---|---|---|
| `RateLimit` | `SharedMap<IpAddr, Bucket>`, bucket = GCRA state in one `AtomicU64` (+ an atomic violation count); idle sweep via `retain` | none: still one exact limit per client across all shards |
| `MemorySessionStore` | `SharedMap<String, SessionRecord>` | none |
| `Bans` | `Snapshot<BanList>` | none |
| activity / presence | `SharedMap`, per-key atomics for "last seen" | none |
| `InMemoryCache` | `SharedMap<K, CacheEntry<V>>`; hit/miss counters in per-shard padded slots, summed on read | none; capacity eviction stays global |
| http-client pool | `PerShard<RefCell<HashMap<Origin, Vec<Idle>>>>` | none — it was already per-thread |
| redis pool | `PerShard<RefCell<Vec<Connection>>>` | none — same |
| JWKS cache | `Snapshot<Option<Arc<Jwks>>>` | none |
| log sink | the line is formatted into a per-shard buffer and written with one `write` call; the sink lock is held only for that call | lines from different shards still never interleave |
| `di-core` `RequestScope` (`RwLock`) | unchanged | one request, one shard: the lock is never contended |
| lockout, singleflight, metrics registration | unchanged | off the request path (login failure, cache miss, startup) |

Each row is its own PR, with a before/after benchmark of the real component, not the
reproduction above.

### Enforcement

A rule nobody checks erodes. Two checks:

- **A contention bench per migrated component** (`rt-core`, `kernway-security`,
  `kernway-server` and `kernway-cache-memory` each have `benches/contention.rs` or
  `benches/state.rs`), printing ns/op at 1…N threads. Run before a release and on any PR
  touching that state; a row that climbs with threads is a regression. Not yet gated in
  CI — see Unresolved questions.
- **A checklist item in the pull-request template**: a new `Mutex`/`RwLock`/shared
  atomic in a framework crate's non-test code either says, in a comment next to it, why
  it is off the request path, or uses these primitives.

## Drawbacks

- **More memory.** Each shard's `SharedMap` index holds an `Arc` per key it has seen;
  `PerShard` pools hold idle connections per shard rather than one shared set. Bounded,
  but not zero.
- **Two concepts where there was one.** "Just put it behind a `Mutex`" is easy to teach;
  four shapes need a table. The table is the point, but it is a cost.
- **`SharedMap` values are immutable.** Updating one field means inserting a new entry,
  or designing the value around atomics. Ergonomically worse than `map.get_mut()`.
- **Absent-key lookups still lock.** A flood of misses is the one request-path case the
  design does not make lock-free.
- **`PerShard` slots outlive their owner briefly** on threads that never touch them
  again, until those threads exit.

## Rationale and alternatives

**Keep the locks, they are "fast enough".** Uncontended, they are (10–30 ns). The
measurements show what happens as soon as cores compete, and a framework that sells
itself on thread-per-core cannot have its own middleware be the bottleneck.

**Striped locks everywhere** (`DashMap` style). Simple and a real improvement (4–5×),
but still 40× off at 12 cores, because different keys share stripes and every access
still writes a lock word other cores read.

**Pure per-shard state everywhere** (each shard its own rate limit, its own sessions).
Fastest, and wrong for anything that must agree: a client spreading connections over
12 shards would get 12× its rate limit; a logout on one shard would leave the session
alive on the others. Per-shard is right only when nobody needs the total.

**Route everything to an owner shard** (`CoreMesh`). Exact and lock-free in the owner,
but every request pays a cross-shard message and a wake-up round trip — microseconds
of latency — for what is usually a read. Right for serialised operations, wrong for
lookups.

**`crossbeam`/`dashmap`/`arc-swap` crates.** Mature, and `arc-swap` is close to
`Snapshot`. KEP-0000 asks us to write the core ourselves when it is small; these
primitives are a few hundred lines without `unsafe`, and they encode the
`PerShard`-index trick none of the crates has.

## Prior art

- **Seastar / ScyllaDB** — thread-per-core with *no* shared memory at all: every
  cross-core interaction is a message. Kernway is less strict (it allows `SharedMap`'s
  locked write path) because its apps are not databases and writes like "log in" are
  rare.
- **Linux per-CPU variables and RCU** — the model for `PerShard` and `Snapshot`: readers
  run without locks or writes; writers publish a new version.
- **Envoy** — per-worker thread-local state, with "thread local slots" updated by posting
  to every worker; its global rate limit is a separate service.
- **nginx `limit_req`** — one shared-memory zone with a mutex across worker processes:
  the design this KEP measures and moves away from.
- **`arc-swap`**, **`dashmap`**, **`thread_local` (crate)** — the Rust building blocks
  closest to `Snapshot`, striped maps and `PerShard` respectively.

## Unresolved questions

- Bench thresholds in CI: CI runners have 2–4 cores, which hides contention. Possibly run
  the contention bench only on the macOS runner (more cores), or locally before a release.
- Whether `SharedMap` should offer an optional negative index (absent keys remembered
  per shard until a version moves), once a real miss-heavy workload shows it matters.

## Future possibilities

- A negative index for `SharedMap`.
- `PerShard` aggregation helpers (`sum over shards`) for counters, if more than metrics
  needs them.
- ~~A lint (clippy-style, in the repo's `xtask`) flagging `Mutex`/`RwLock` in framework
  crates without the justification comment.~~ Done as a test,
  `crates/kernway/tests/lock_comments.rs`: every lock declared (field, `static`, `type`)
  in non-test framework code carries a comment on or within three lines above it.
