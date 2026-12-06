---
kep: 0013
title: Application events — typed listeners on the publisher's shard; after-commit is after the await
status: Draft
created: 2026-12-01
decided:
---

# KEP-0013: Application events

## Summary

`kernway-events` adds an `EventBus`: listeners registered at startup by event type
(`.on("receipt", |e: Rc<OrderPaid>| async { … })`), `publish(event).await` runs them in
order on the publisher's task, `publish_detached(event)` runs them as a task on the same
shard. Events never cross shards, so they need not be `Send`. A failing or panicking
listener does not stop the others; `publish` returns every failure. There are no
transactional listeners: in Kernway a transaction is a closure the caller awaits, so
"after commit" is the code after the `await`, and events raised inside a transaction are
held in `PendingEvents` and published there — or dropped on rollback.

## Motivation

Without events, the code that pays an order calls the receipt mailer, the loyalty
service and the audit log itself, and every new reaction edits the payment code. Spring
apps reach for `ApplicationEventPublisher` + `@EventListener` for this; Kernway apps had
nothing.

## Guide-level explanation

```rust
KernwayApp::builder()
    .on("receipt", |e: Rc<OrderPaid>| async move { mail_receipt(e.order_id).await })
    .on("loyalty", |e: Rc<OrderPaid>| async move { award(e.customer, e.total).await })
    …
// in a handler
let bus = scope.get::<EventBus>()?;
let mut pending = PendingEvents::new();
let order = db.transaction(|tx| Box::pin(async move {
    let order = pay(&tx).await?;
    pending.push(OrderPaid::from(&order));
    Ok(order)
})).await?;                        // committed (else `?` returned; pending dropped)
pending.publish(&bus).await.map_err(log_failures)?;
```

## Reference-level explanation

- `EventBusBuilder::on::<E>(name, Fn(Rc<E>) -> Future<Output = Result<(), String>>)`;
  `EventBus` holds `Arc<HashMap<TypeId, Vec<Listener>>>`, immutable, `Send + Sync`.
- `publish` wraps the event in an `Rc<dyn Any>`, runs each listener (panics caught),
  collects failures into `EventError { event, failures }`.
- `publish_detached` spawns `publish` on the current shard and logs failures.
- `PendingEvents` stores type-erased publish thunks in order.
- `kernway-server`: `AppBuilder::on` collects listeners; `build` registers the bus as a
  bean (always present, possibly empty).

## Drawbacks

- No cross-shard delivery. A listener that must update state every shard sees uses
  `rt_core::state` (KEP-0010); one that must run in one place sends to a `CoreMesh`.
- Detached listeners are fire-and-forget: a crash loses them. Durable reactions belong in
  a message bus (`kernway-messaging`) or an outbox table.
- `PendingEvents` is explicit: forgetting `publish` loses the events silently.

## Rationale and alternatives

**`@TransactionalEventListener` (Spring).** Spring needs it because publishing happens
deep inside a `@Transactional` method whose commit the code never sees. A Kernway
transaction is an explicit closure, so the commit point is visible; a transaction-bound
listener registry would add machinery to express what an `await` already does.

**Events across shards (broadcast to every shard).** Would require `Send` events and a
mailbox hop per listener per shard. The cases that want it are better served by shared
state or an owner shard.

**Async-by-default listeners.** Spring listeners are synchronous unless `@Async`; so are
these — the publisher usually wants to know the reactions happened.

## Prior art

Spring `ApplicationEventPublisher`, `@EventListener`, `@TransactionalEventListener`;
Guava `EventBus`; the transactional-outbox pattern (for durable events).

## Durable events: the outbox

`kernway_orm_sql::Outbox` (feature `outbox`) answers "a crash loses detached
listeners". `outbox.record(&tx, &event)` writes the event (serde JSON, under a stable
topic name registered with `.event::<E>("topic")`) in the caller's transaction, so it
exists if and only if the transaction committed. `outbox.relay(&bus)`, run as a
scheduled job, publishes due rows oldest first to the same `EventBus` listeners an
in-process `publish` reaches. Each row is claimed by a conditional `UPDATE` before it is
published, so instances relaying at once deliver it once per attempt; delivery is at
least once (a crash after the listener but before the row is marked repeats it), so
durable listeners are idempotent. Failures retry after 1 s, 2 s, 4 s … (capped at an
hour) and park after `max_attempts` with `last_error` kept. `AppBuilder::event_bus(bus)`
lets the app and the relay job share one bus built outside the builder.

## Unresolved questions

- ~~A dead-letter API (list / replay parked rows) beyond querying the table.~~ Done: `Outbox::parked`, `replay`, `discard`, and `Outbox::dev_panel` (feature `dev-panel`) on the dev dashboard.

## Future possibilities

- ~~`#[event_listener]` attribute registering through the same builder call.~~ Done: on a method of a `#[controller]` impl, `async fn name(&self, event: Rc<E>) -> Result<(), String>`, mounted by `controller(..)`.
- Listener ordering hints beyond registration order.
