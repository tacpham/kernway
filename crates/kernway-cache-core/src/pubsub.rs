//! Publish / subscribe — the message-bus abstraction, backend-agnostic.
//!
//! Where [`Cache`] is request/reply key-value, pub/sub is a
//! one-to-many **stream**: a publisher sends to a channel, every current
//! subscriber receives. It is the backbone of cross-instance fan-out — a POS
//! kiosk check-in on one backend node reaching the front-desk screen on another
//! goes through here (typically Redis), then out to clients over WebSocket/SSE.
//!
//! The surface is **async and `!Send`**, matching the thread-per-core runtime: a
//! subscription owns a live connection pinned to its shard, and a publisher is
//! created per shard from cheap config. Backends live in their own crates
//! (`kernway-redis` for Redis, `kernway-nats` for NATS); this crate defines the
//! contract and [`MemoryBroker`], an in-process broker for one instance's cores
//! (and tests).
//!
//! ```rust,ignore
//! // fan out a check-in to every node, then on to clients
//! bus.publish("location:42:queue", &json).await?;
//!
//! let mut sub = bus.subscribe(&["location:42:queue"]).await?;
//! while let Ok(msg) = sub.recv().await {
//!     push_to_websocket_clients(&msg.payload).await;
//! }
//! ```

use crate::error::CacheError;
use std::future::Future;
use std::pin::Pin;

/// Boxed future used by the pub/sub traits. **Not `Send`** — a subscription is
/// pinned to the shard that opened it (see the module docs).
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

/// A message delivered to a subscriber.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    /// The channel it arrived on (useful when subscribed to several).
    pub channel: String,
    /// The raw payload — bytes, so callers choose their own encoding.
    pub payload: Vec<u8>,
}

/// Send messages to channels.
///
/// A publisher holds cheap config (address/credentials/pool), not a live
/// subscription, so it can be recreated per shard. Backends may keep one
/// connection internally; concurrent publishes on a single handle are not
/// required to be supported — make another handle for that.
pub trait Publisher {
    /// Publish `payload` to `channel`. Returns how many subscribers received it
    /// (0 is normal — pub/sub is fire-and-forget and not durable).
    fn publish<'a>(&'a self, channel: &'a str, payload: &'a [u8]) -> BoxFuture<'a, Result<u64, CacheError>>;
}

/// A live subscription: await messages one at a time.
///
/// Dropping it unsubscribes (the backend closes its connection).
pub trait Subscription {
    /// Await the next message on the subscribed channels.
    fn recv(&mut self) -> BoxFuture<'_, Result<Message, CacheError>>;
}

/// Open subscriptions to one or more channels.
pub trait Subscriber {
    /// Subscribe to `channels` and return a stream of their messages. The
    /// returned subscription owns its own connection (a subscribed connection
    /// cannot issue other commands).
    fn subscribe<'a>(
        &'a self,
        channels: &'a [&'a str],
    ) -> BoxFuture<'a, Result<Box<dyn Subscription + 'a>, CacheError>>;
}

/// A full pub/sub backend — both ends. Blanket-implemented for any type that is
/// both a [`Publisher`] and a [`Subscriber`].
pub trait PubSub: Publisher + Subscriber {}
impl<T: Publisher + Subscriber> PubSub for T {}

// --- In-process broker -----------------------------------------------------

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::task::{Poll, Waker};

/// An in-process [`PubSub`]: every subscription in this process to a channel
/// receives what is published to it, whichever thread (core) either side is on.
/// For a single-instance deployment — fan-out across its cores without Redis —
/// and for tests. Cheap to clone (clones share the broker); `Send + Sync`.
///
/// Like any pub/sub it is not durable: a message published while nobody is
/// subscribed is gone. A subscriber more than [`MemoryBroker::with_capacity`]
/// messages behind (default 4096) loses the oldest, as a slow Redis subscriber
/// would be disconnected.
#[derive(Clone)]
pub struct MemoryBroker {
    inner: Arc<Mutex<BrokerState>>,
}

struct BrokerState {
    // Lock: the in-process broker for tests and single-node use; a publish
    // locks each subscriber's inbox once.
    channels: HashMap<String, Vec<Weak<Mutex<Inbox>>>>,
    capacity: usize,
}

struct Inbox {
    messages: VecDeque<Message>,
    waker: Option<Waker>,
}

impl Default for MemoryBroker {
    fn default() -> Self {
        Self::with_capacity(4096)
    }
}

impl MemoryBroker {
    /// An empty broker.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// An empty broker whose subscribers hold at most `capacity` unread messages.
    #[must_use]
    pub fn with_capacity(capacity: usize) -> Self {
        Self { inner: Arc::new(Mutex::new(BrokerState { channels: HashMap::new(), capacity: capacity.max(1) })) }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, BrokerState> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Publish without awaiting (the broker never blocks); returns the receivers.
    pub fn send(&self, channel: &str, payload: &[u8]) -> u64 {
        let mut state = self.state();
        let capacity = state.capacity;
        let Some(subs) = state.channels.get_mut(channel) else { return 0 };
        let mut delivered = 0;
        subs.retain(|inbox| {
            let Some(inbox) = inbox.upgrade() else { return false };
            let mut inbox = inbox.lock().unwrap_or_else(PoisonError::into_inner);
            if inbox.messages.len() >= capacity {
                inbox.messages.pop_front();
            }
            inbox.messages.push_back(Message { channel: channel.to_string(), payload: payload.to_vec() });
            if let Some(w) = inbox.waker.take() {
                w.wake();
            }
            delivered += 1;
            true
        });
        delivered
    }
}

impl Publisher for MemoryBroker {
    fn publish<'a>(&'a self, channel: &'a str, payload: &'a [u8]) -> BoxFuture<'a, Result<u64, CacheError>> {
        Box::pin(async move { Ok(self.send(channel, payload)) })
    }
}

impl Subscriber for MemoryBroker {
    fn subscribe<'a>(&'a self, channels: &'a [&'a str]) -> BoxFuture<'a, Result<Box<dyn Subscription + 'a>, CacheError>> {
        Box::pin(async move {
            let inbox = Arc::new(Mutex::new(Inbox { messages: VecDeque::new(), waker: None }));
            let mut state = self.state();
            for channel in channels {
                state.channels.entry((*channel).to_string()).or_default().push(Arc::downgrade(&inbox));
            }
            Ok(Box::new(MemorySubscription { inbox }) as Box<dyn Subscription>)
        })
    }
}

/// A [`MemoryBroker`] subscription; dropping it unsubscribes.
struct MemorySubscription {
    inbox: Arc<Mutex<Inbox>>,
}

impl Subscription for MemorySubscription {
    fn recv(&mut self) -> BoxFuture<'_, Result<Message, CacheError>> {
        Box::pin(std::future::poll_fn(|cx| {
            let mut inbox = self.inbox.lock().unwrap_or_else(PoisonError::into_inner);
            match inbox.messages.pop_front() {
                Some(m) => Poll::Ready(Ok(m)),
                None => {
                    inbox.waker = Some(cx.waker().clone());
                    Poll::Pending
                }
            }
        }))
    }
}

#[cfg(test)]
mod memory_tests {
    use super::*;

    fn block_on<F: Future>(f: F) -> F::Output {
        let waker = Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        let mut f = std::pin::pin!(f);
        loop {
            if let Poll::Ready(v) = f.as_mut().poll(&mut cx) {
                return v;
            }
            std::thread::yield_now();
        }
    }

    #[test]
    fn subscribers_on_other_threads_receive_what_is_published() {
        let broker = MemoryBroker::new();
        let b = broker.clone();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let t = std::thread::spawn(move || {
            block_on(async {
                let mut sub = b.subscribe(&["a", "b"]).await.unwrap();
                ready_tx.send(()).unwrap();
                let first = sub.recv().await.unwrap();
                let second = sub.recv().await.unwrap();
                (first, second)
            })
        });
        ready_rx.recv().unwrap();
        assert_eq!(broker.send("c", b"nobody"), 0);
        assert_eq!(broker.send("a", b"1"), 1);
        assert_eq!(block_on(broker.publish("b", b"2")).unwrap(), 1);
        let (first, second) = t.join().unwrap();
        assert_eq!((first.channel.as_str(), first.payload.as_slice()), ("a", &b"1"[..]));
        assert_eq!((second.channel.as_str(), second.payload.as_slice()), ("b", &b"2"[..]));
    }

    #[test]
    fn a_dropped_subscription_unsubscribes_and_a_slow_one_keeps_the_newest() {
        let broker = MemoryBroker::with_capacity(2);
        block_on(async {
            let sub = broker.subscribe(&["x"]).await.unwrap();
            drop(sub);
            assert_eq!(broker.send("x", b"gone"), 0);
            let mut slow = broker.subscribe(&["x"]).await.unwrap();
            for p in [b"1", b"2", b"3"] {
                broker.send("x", p);
            }
            assert_eq!(slow.recv().await.unwrap().payload, b"2");
            assert_eq!(slow.recv().await.unwrap().payload, b"3");
        });
    }
}
