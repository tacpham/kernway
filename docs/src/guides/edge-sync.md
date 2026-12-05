# Edge ↔ Cloud Sync

`kernway-sync` keeps an **edge** server (one per shop) and a **hub** (the cloud)
in step. The edge keeps working offline and catches up when the line is back.
The design is in [KEP-0018](https://github.com/tacpham/kernway/blob/main/docs/kep/0018-edge-sync.md).

## 1. Register the ops (same code on every node)

```rust
#[derive(Serialize, Deserialize)]
struct TicketPaid { ticket: i64, cents: i64 }

let sync = SyncLog::new(move || SqliteConnect(cfg.clone()), "shop-17-edge") // unique, stable node name
    .token(&std::env::var("SYNC_TOKEN")?)
    .op("ticket-paid", |op: TicketPaid, tx, _meta| async move {
        tx.execute_with("INSERT INTO tickets (id, cents) VALUES (?, ?)", &[op.ticket.into(), op.cents.into()])
            .await.map(drop).map_err(|e| e.to_string())
    });
sync.ensure_tables().await?;
```

The kind string (`"ticket-paid"`) is stored with every op. Keep it stable across
releases.

## 2. Record in the transaction

```rust
db.transaction(|tx| Box::pin(async move {
    tx.execute_with("INSERT INTO tickets (id, cents) VALUES (?, ?)", &[9.into(), 4500.into()]).await?;
    sync.record(&tx, "shop-17", &TicketPaid { ticket: 9, cents: 4500 }).await?;
    Ok(())
})).await?;
```

If the transaction rolls back, the op never existed and took no number.

## 3. Serve the hub, run the peer

```rust
// hub
.post("/_sync/push", { let s = sync.clone(); move |req: Request, _: &RequestScope| { let s = s.clone(); async move { s.handle_push(&req).await } } })
.post("/_sync/pull", { let s = sync.clone(); move |req: Request, _: &RequestScope| { let s = s.clone(); async move { s.handle_pull(&req).await } } })

// edge
.background("sync", { let p = sync.peer("https://hub.example/_sync", &["shop-17"]); move |stop| p.clone().run(stop) })
```

On a hub that serves many shops, use `.authorize(|req, node, scope| …)` to check
that each node touches only its own scope.

## 4. Failover

When an edge is gone, call `hub.take_over("shop-17")`. The hub now writes the
shop under a higher epoch. When the edge comes back:

- Its unsynced ops reach the hub marked *late*. `on_late(|meta| bool)` decides
  whether they are applied (the default) or stored with `rejected = 1` for
  review.
- It learns the new epoch. After that, `record` for that scope returns
  `SyncError::Fenced` until the hub hands the shop back with
  `assign_writer("shop-17", "shop-17-edge")`.

## Rules for handlers

- Touch the database **only through the `tx` you are given**. That is what makes
  apply exactly-once.
- External effects (email, printer, payment) go in a job (`Jobs::enqueue(&tx, …)`)
  in that same `tx`.
- A handler error rolls the op back. The op is retried, and that origin's later
  ops wait behind it.
