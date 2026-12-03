//! # kernway-events
//!
//! Application events ([KEP-0013]): one part of an app announces that something
//! happened (`OrderPaid`), other parts react (send the receipt, award loyalty points),
//! and neither knows the other.
//!
//! ```rust,ignore
//! let bus = EventBus::builder()
//!     .on("receipt", |e: Rc<OrderPaid>| async move { send_receipt(e.order_id).await })
//!     .on("loyalty", |e: Rc<OrderPaid>| async move { award_points(e.customer, e.total).await })
//!     .build();
//!
//! bus.publish(OrderPaid { order_id, customer, total }).await?;   // listeners have run
//! bus.publish_detached(OrderPaid { .. });                         // they run after we move on
//! ```
//!
//! - **Typed, registered at startup.** Listeners are keyed by the event's type; the bus
//!   is immutable once built (no runtime scanning, no reflection — KEP-0001).
//! - **On the publisher's shard.** `publish` runs the listeners in registration order on
//!   the current task and returns when they are done; the event may hold `Rc`s.
//!   `publish_detached` spawns them as a task on the same shard. Nothing crosses shards
//!   — state every shard must see belongs in `rt_core::state`, work that must happen in
//!   one place goes through a `CoreMesh`.
//! - **A failing listener does not stop the others.** `publish` runs them all and
//!   returns every failure; detached failures are logged.
//! - **After a commit is just after the `await`.** A transaction in Kernway is a closure
//!   the code awaits, so "after commit" is the line after `db.transaction(..).await?`.
//!   Events raised *inside* the transaction are collected in [`PendingEvents`] and
//!   published there — and dropped, unpublished, if it rolled back.
//!
//! [KEP-0013]: https://github.com/tacpham/kernway/blob/main/docs/kep/0013-application-events.md

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;

type BoxFuture<T> = Pin<Box<dyn Future<Output = T>>>;
type ListenerFn = Arc<dyn Fn(Rc<dyn Any>) -> BoxFuture<Result<(), String>> + Send + Sync>;
/// A held event: publishes itself on the bus it is given.
type PendingPublish = Box<dyn FnOnce(EventBus) -> BoxFuture<Result<(), EventError>>>;

#[derive(Clone)]
struct Listener {
    name: String,
    run: ListenerFn,
}

/// Listeners that failed while handling one event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventError {
    /// The event type's name.
    pub event: &'static str,
    /// `(listener, error)` for each listener that failed (or panicked).
    pub failures: Vec<(String, String)>,
}

impl fmt::Display for EventError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} listener(s) of {} failed: ", self.failures.len(), self.event)?;
        let list: Vec<String> = self.failures.iter().map(|(l, e)| format!("{l}: {e}")).collect();
        f.write_str(&list.join("; "))
    }
}

impl std::error::Error for EventError {}

/// The event bus: listeners by event type, fixed at startup. `Send + Sync`, so one bus
/// serves every shard (each publish runs on the publisher's shard).
#[derive(Clone, Default)]
pub struct EventBus {
    listeners: Arc<HashMap<TypeId, Vec<Listener>>>,
}

impl fmt::Debug for EventBus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventBus").field("event_types", &self.listeners.len()).finish()
    }
}

/// Builds an [`EventBus`].
#[derive(Default)]
pub struct EventBusBuilder {
    listeners: HashMap<TypeId, Vec<Listener>>,
}

impl EventBusBuilder {
    /// Add a listener for events of type `E`, named for logs and errors. Listeners of one
    /// type run in the order they were added.
    #[must_use]
    pub fn on<E, F, Fut>(mut self, name: &str, listener: F) -> Self
    where
        E: 'static,
        F: Fn(Rc<E>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), String>> + 'static,
    {
        let run: ListenerFn = Arc::new(move |event: Rc<dyn Any>| match event.downcast::<E>() {
            Ok(e) => Box::pin(listener(e)) as BoxFuture<Result<(), String>>,
            Err(_) => Box::pin(async { Err("event of the wrong type".to_string()) }),
        });
        self.listeners.entry(TypeId::of::<E>()).or_default().push(Listener { name: name.to_string(), run });
        self
    }

    /// The bus.
    #[must_use]
    pub fn build(self) -> EventBus {
        EventBus { listeners: Arc::new(self.listeners) }
    }
}

impl EventBus {
    /// Start building a bus.
    #[must_use]
    pub fn builder() -> EventBusBuilder {
        EventBusBuilder::default()
    }

    /// How many listeners `E` has.
    #[must_use]
    pub fn listeners_of<E: 'static>(&self) -> usize {
        self.listeners.get(&TypeId::of::<E>()).map_or(0, Vec::len)
    }

    /// Whether no listener is registered at all.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.listeners.is_empty()
    }

    /// Run every listener of `E` on this task, in order, and return when all are done.
    /// Every listener runs even if an earlier one fails; the failures come back together.
    pub async fn publish<E: 'static>(&self, event: E) -> Result<(), EventError> {
        let Some(listeners) = self.listeners.get(&TypeId::of::<E>()) else { return Ok(()) };
        let event: Rc<dyn Any> = Rc::new(event);
        let mut failures = Vec::new();
        for l in listeners {
            match (CatchUnwind { inner: (l.run)(Rc::clone(&event)) }).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => failures.push((l.name.clone(), e)),
                Err(()) => failures.push((l.name.clone(), "panicked".to_string())),
            }
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(EventError { event: std::any::type_name::<E>(), failures })
        }
    }

    /// Run `E`'s listeners as a task on this shard, after the caller moves on. Failures
    /// are logged. Must be called on an rt-core executor.
    pub fn publish_detached<E: 'static>(&self, event: E) {
        if self.listeners_of::<E>() == 0 {
            return;
        }
        let bus = self.clone();
        rt_core::spawn(async move {
            if let Err(e) = bus.publish(event).await {
                kernway_log::warn!(target: "kernway_events", "{e}");
            }
        });
    }
}

/// Events raised while work is in progress (inside a transaction), published only once
/// it succeeded:
///
/// ```rust,ignore
/// let mut pending = PendingEvents::new();
/// let order = db.transaction(|tx| Box::pin(async move {
///     let order = pay(&tx).await?;
///     pending.push(OrderPaid { order_id: order.id });
///     Ok(order)
/// })).await?;              // committed — or `?` returned and `pending` is dropped unpublished
/// pending.publish(&bus).await?;
/// ```
#[derive(Default)]
pub struct PendingEvents {
    events: Vec<PendingPublish>,
}

impl PendingEvents {
    /// Nothing pending.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Hold `event` for later.
    pub fn push<E: 'static>(&mut self, event: E) {
        self.events.push(Box::new(move |bus: EventBus| Box::pin(async move { bus.publish(event).await })));
    }

    /// How many events are held.
    #[must_use]
    pub fn len(&self) -> usize {
        self.events.len()
    }

    /// Whether none are held.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }

    /// Publish every held event, in the order raised. All are published even if one's
    /// listeners fail; the failures come back together.
    pub async fn publish(self, bus: &EventBus) -> Result<(), Vec<EventError>> {
        let mut errors = Vec::new();
        for publish in self.events {
            if let Err(e) = publish(bus.clone()).await {
                errors.push(e);
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }
}

/// Turns a panic while polling into `Err(())`.
struct CatchUnwind<T> {
    inner: BoxFuture<T>,
}

impl<T> Future for CatchUnwind<T> {
    type Output = Result<T, ()>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output> {
        let inner = &mut self.inner;
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| inner.as_mut().poll(cx))) {
            Ok(std::task::Poll::Ready(v)) => std::task::Poll::Ready(Ok(v)),
            Ok(std::task::Poll::Pending) => std::task::Poll::Pending,
            Err(_) => std::task::Poll::Ready(Err(())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::sync::Mutex;
    use std::time::Duration;

    #[derive(Debug)]
    struct OrderPaid {
        id: u32,
        // An Rc: events stay on the publisher's shard, so they need not be Send.
        note: Rc<String>,
    }
    struct Other;

    fn block<T>(f: impl Future<Output = T>) -> T {
        rt_core::Executor::new().unwrap().block_on(f).unwrap()
    }

    fn recording_bus(log: Arc<Mutex<Vec<String>>>) -> EventBus {
        let (a, b, c) = (log.clone(), log.clone(), log);
        EventBus::builder()
            .on("first", move |e: Rc<OrderPaid>| {
                let log = a.clone();
                async move {
                    log.lock().unwrap().push(format!("first {} {}", e.id, e.note));
                    Ok(())
                }
            })
            .on("failing", move |e: Rc<OrderPaid>| {
                let log = b.clone();
                async move {
                    log.lock().unwrap().push(format!("failing {}", e.id));
                    Err("smtp down".to_string())
                }
            })
            .on("last", move |e: Rc<OrderPaid>| {
                let log = c.clone();
                async move {
                    rt_core::sleep(Duration::from_millis(5)).await;
                    log.lock().unwrap().push(format!("last {}", e.id));
                    Ok(())
                }
            })
            .build()
    }

    #[test]
    fn publish_runs_every_listener_in_order_and_reports_failures() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let bus = recording_bus(log.clone());
        let err = block(bus.publish(OrderPaid { id: 7, note: Rc::new("x".into()) })).unwrap_err();
        assert_eq!(*log.lock().unwrap(), ["first 7 x", "failing 7", "last 7"], "all ran, in order, before publish returned");
        assert_eq!(err.failures, [("failing".to_string(), "smtp down".to_string())]);
        assert!(err.to_string().contains("smtp down"));
        // A type nobody listens to is fine.
        assert_eq!(block(bus.publish(Other)), Ok(()));
        assert_eq!(bus.listeners_of::<OrderPaid>(), 3);
    }

    #[test]
    fn a_panicking_listener_is_reported_and_the_rest_still_run() {
        let ran = Arc::new(Mutex::new(false));
        let r = ran.clone();
        let bus = EventBus::builder()
            .on("boom", |_: Rc<Other>| async {
                if true {
                    panic!("listener panic");
                }
                Ok(())
            })
            .on("after", move |_: Rc<Other>| {
                let r = r.clone();
                async move {
                    *r.lock().unwrap() = true;
                    Ok(())
                }
            })
            .build();
        let err = block(bus.publish(Other)).unwrap_err();
        assert_eq!(err.failures[0], ("boom".to_string(), "panicked".to_string()));
        assert!(*ran.lock().unwrap());
    }

    #[test]
    fn detached_listeners_run_after_the_publisher_moves_on() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let bus = recording_bus(log.clone());
        block(async {
            bus.publish_detached(OrderPaid { id: 1, note: Rc::new("d".into()) });
            assert!(log.lock().unwrap().is_empty(), "nothing ran yet");
            rt_core::sleep(Duration::from_millis(50)).await;
        });
        assert_eq!(*log.lock().unwrap(), ["first 1 d", "failing 1", "last 1"]);
    }

    #[test]
    fn pending_events_publish_only_when_asked_and_vanish_when_dropped() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let bus = recording_bus(log.clone());
        let order = RefCell::new(Vec::new());
        block(async {
            // Rolled back: the pending events are simply dropped.
            let mut dropped = PendingEvents::new();
            dropped.push(OrderPaid { id: 1, note: Rc::new("r".into()) });
            drop(dropped);
            assert!(log.lock().unwrap().is_empty());
            // Committed: published in the order raised.
            let mut pending = PendingEvents::new();
            pending.push(OrderPaid { id: 2, note: Rc::new("a".into()) });
            pending.push(Other);
            pending.push(OrderPaid { id: 3, note: Rc::new("b".into()) });
            assert_eq!(pending.len(), 3);
            let errors = pending.publish(&bus).await.unwrap_err();
            assert_eq!(errors.len(), 2, "the failing listener failed once per OrderPaid");
            order.borrow_mut().extend(log.lock().unwrap().iter().filter(|l| l.starts_with("first")).cloned());
        });
        assert_eq!(*order.borrow(), ["first 2 a", "first 3 b"]);
    }
}
