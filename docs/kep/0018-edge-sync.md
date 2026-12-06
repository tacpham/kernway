---
kep: 0018
title: Edge ↔ cloud sync — an op log written in the transaction, applied once and in order, with writer fencing
status: Draft
created: 2026-12-05
decided:
---

# KEP-0018: Edge ↔ cloud sync

## Summary

`kernway-sync` lets an app run on an **edge** server (one per shop, branch or
site) that keeps working when the Internet is down, and on a **hub** (the cloud)
that sees every edge. Each change is described by an *op*, a typed value written
by `SyncLog::record(&tx, scope, &op)` **in the same transaction as the change**.
Ops travel edge → hub and hub → edge over two plain HTTP endpoints. A receiver
applies each op through the handler registered for its kind
(`.op("ticket-paid", |op: TicketPaid, tx, meta| …)`), **once, in its origin's
order**. Each scope has one writer and an *epoch*. When an edge is dead the hub
takes the scope over. The edge, once it hears of it, refuses new writes instead
of forking history. Ops it wrote before it heard are *late*, and a policy hook
decides what happens to them.

## Motivation

A point-of-sale, a clinic front desk or a warehouse terminal cannot stop when the
line drops. The usual answers each cost a lot:

- **CRDTs or a replicated database** (CouchDB/PouchDB, Electric, PowerSync,
  Litestream-style log shipping). These converge rows, but money is not a row
  merge. A sale, a refund or a stock movement is an *event* with business rules,
  and it must be applied by the app's code, once.
- **A broker on every edge.** This brings another server to run, back up and
  secure in each shop, and it is still outside the app's transaction.
- **Hand-written "sync jobs".** These are where ops get lost, duplicated or
  reordered. They are also where two writers silently fork a shop after a
  failover.

Kernway already writes ops in the transaction (the outbox in KEP-0013, the jobs
in KEP-0017). This KEP adds the remaining parts: numbering, shipping, exactly-once
apply and fencing, on every SQL database Kernway supports. It follows the model
Joy POS designed for its shops (`11-deployment-ha.md`).

## Guide-level explanation

```rust
let sync = SyncLog::new(move || SqliteConnect(cfg.clone()), "shop-17-edge")
    .token(&secret)
    .op("ticket-paid", |op: TicketPaid, tx, _meta| async move {
        tx.execute_with("INSERT INTO tickets (id, cents) VALUES (?, ?)", &[op.ticket.into(), op.cents.into()])
            .await.map(drop).map_err(|e| e.to_string())
    });
sync.ensure_tables().await?;

// a local change and its op: both or neither
db.transaction(|tx| Box::pin(async move {
    tx.execute_with("INSERT INTO tickets …", &[…]).await?;
    sync.record(&tx, "shop-17", &TicketPaid { ticket: 9, cents: 4500 }).await?;
    Ok(())
})).await?;

// hub: two endpoints
.post("/_sync/push", … s.handle_push(&req).await …)
.post("/_sync/pull", … s.handle_pull(&req).await …)
// edge: keep in step with the hub
.background("sync", { let p = sync.peer("https://hub.example/_sync", &["shop-17"]); move |stop| p.clone().run(stop) })
```

On the hub, `take_over("shop-17")` makes the hub the writer of the shop under a
new epoch. `assign_writer("shop-17", "shop-17-edge")` gives the shop back.
`on_late(|meta| …)` chooses whether late ops are applied (the default) or kept
aside. `authorize(|req, node, scope| …)` limits each node to its own scopes.

## Reference-level explanation

**Tables** (prefix `kernway_sync`, changed with `.table_prefix`):

| Table | Columns | Purpose |
|---|---|---|
| `_ops` | `op_key` unique (`origin#seq`), `origin`, `seq`, `scope`, `epoch`, `kind`, `payload` (JSON), `at`, `rejected` | Every op this node wrote or applied |
| `_applied` | `origin` PK, `seq` | Per origin, the highest seq held. For this node's own origin, it is the counter |
| `_epoch` | `scope` PK, `epoch`, `writer` | Who writes each scope |
| `_peer` | `peer` PK, `acked` | How far each hub has acknowledged this node's ops |
| `_puller` | `node` PK, `scopes`, `seen` | On a hub: each node that pulls, and its scopes |
| `_pulled` | `node`, `origin` (PK), `seq` | On a hub: how far each puller holds each origin |

**Numbering.** `record` increments this node's `_applied` row inside the caller's
transaction (`UPDATE … SET seq = seq + 1`) and reads the new value back. The row
lock serialises recorders. A rolled-back transaction also rolls back its number,
so seqs are **gapless and in commit order**.

**Fencing.** `record` reads the scope's writer first. If another node holds it,
the call fails with `SyncError::Fenced` and the caller's transaction rolls back.
The op carries the epoch it was written under.

**Applying** (`ingest`):

- An op from this node is ignored.
- `seq ≤ held` is a duplicate and is skipped.
- `seq > held + 1` is a gap: the op is not applied, and the sender is told the
  expected seq.
- Otherwise, one transaction advances the cursor (`UPDATE … WHERE seq = held`,
  so a concurrent ingest of the same op does nothing), stores the op, and runs
  its handler. A failing handler rolls all three back, so the op can be sent
  again.

An op whose epoch is older than the receiver's, from a node that is not the
writer, is *late*. `on_late` decides whether it is applied or stored with
`rejected = 1`. An op written under a newer epoch than the receiver knows makes
its origin the writer there.

**Wire** (JSON over HTTPS, `Authorization: Bearer`):

- `POST push {from, ops}` returns `{applied, writers, stopped?}`. Every op must
  be from `from`, and `from` must be allowed every scope in the batch. The hub
  answers with the highest seq of `from` it holds. The edge stores that as
  `acked`, so it resends after a hub restore or a partial batch.
- `POST pull {node, scopes, after: {origin: seq}, limit}` returns
  `{ops, writers}`: ops of those scopes from other origins, past what the puller
  holds, ordered by origin and seq.
- Both answers carry the scopes' writers. This is how a fence reaches an edge.

**The peer** (`Peer::run`) pushes, then pulls. It repeats every `every`
(default 1 s), and at once after a `record` (after a 25 ms debounce). While the
hub cannot be reached it backs off, doubling up to 30 s.

**Delivery.** Each op is applied exactly once per receiver, as long as handlers
only touch the receiver's database through the `tx` they are given. Side effects
outside the database belong in a job (KEP-0017) enqueued in that same `tx`.

## Drawbacks

- The topology is a star: edges sync through the hub, not with each other.
- A hole stops its origin. A handler that always fails (a bug, an op kind
  unknown to an older build) holds back that origin's later ops until it is
  fixed. This is deliberate, because applying out of order is worse. The error
  is logged and returned in `stopped`.
- Pruning (`prune(keep)`) deletes an op once every node that needs it holds it.
  A pruned op cannot be sent again: a node that joins after it starts from a
  copy of the database, and a hub restored from a backup older than `keep`
  cannot get those ops back from the edges.
- Payloads are JSON in a text column. Oracle limits that to 4000 bytes.

## Rationale and alternatives

- **Row-level replication / CRDTs.** Rejected. Business ops need the app's rules
  and exactly-once effects (see Motivation).
- **Vector clocks.** These are not needed in a star with one writer per scope.
  The epoch is the only clock that decides anything.
- **Hub-assigned global sequence.** This would need the hub online for every
  write, which defeats offline operation.

## Prior art

- Joy POS `11-deployment-ha.md`: the op log, `(origin, seq)` idempotency, epoch
  fencing.
- Kafka producer epochs and fencing tokens (Kleppmann).
- PowerSync and ElectricSQL, for offline-first sync in general.
- Event sourcing's "apply each event once, in order".

## Work, in order

1. `SyncLog` (record, ingest, take over/assign, late policy, auth), the
   push/pull handlers and `Peer`. SQLite tests over real HTTP. **Done.**
2. A hub on PostgreSQL and MySQL (edge on SQLite), in the drivers CI. **Done.**
   Pruning `_ops`: an own op once every hub has acked it, any op once every
   node pulling its scope has pulled it (the hub keeps each puller's cursor in
   `_puller` / `_pulled`), and only past a `keep` age. **Done.**
3. Metrics (`SyncLog::metrics`): ops not yet acknowledged per hub
   (`kernway_sync_unacked`), the time of the last op applied per origin
   (`kernway_sync_applied_timestamp_seconds`, lag = `time() - …`), rounds and
   ops per hub. **Done.** The dev dashboard panel (`sync.dev_panel()`) shows
   writers, cursors, hub acks and pullers. **Done.**
