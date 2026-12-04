//! [`NatsPubSub`]: core NATS as a [`kernway_cache_core::pubsub`] backend — the
//! fire-and-forget fan-out SSE / WebSocket push uses (`kernway_sse::SseHub`),
//! interchangeable with Redis. For durable delivery use JetStream
//! ([`NatsBroker`](crate::NatsBroker)) instead.

use std::cell::RefCell;
use std::future::Future;
use std::task::Poll;

use kernway_cache_core::pubsub::{BoxFuture, Message, Publisher, Subscriber, Subscription};
use kernway_cache_core::CacheError;

use crate::{Client, Options};

fn to_cache_err(e: impl std::fmt::Display) -> CacheError {
    CacheError::Connection(e.to_string())
}

/// Core-NATS pub/sub. `!Send` like every client here: make one per shard (it
/// holds options and connects on first use).
pub struct NatsPubSub {
    options: Options,
    client: RefCell<Option<Client>>,
}

impl NatsPubSub {
    /// A handle connecting with `options` on first use.
    #[must_use]
    pub fn new(options: Options) -> Self {
        Self { options, client: RefCell::new(None) }
    }

    /// A handle from a `nats://` URL.
    pub fn from_url(url: &str) -> Result<Self, CacheError> {
        Ok(Self::new(Options::parse(url).map_err(to_cache_err)?))
    }

    /// The connected client: the cached one while it stays connected, else a new one.
    async fn client(&self) -> Result<Client, CacheError> {
        let cached = self.client.borrow().clone();
        if let Some(c) = cached.filter(Client::is_connected) {
            return Ok(c);
        }
        let c = Client::connect(self.options.clone()).await.map_err(to_cache_err)?;
        *self.client.borrow_mut() = Some(c.clone());
        Ok(c)
    }
}

impl Publisher for NatsPubSub {
    /// Core NATS does not report receivers: `Ok(0)` means the server took it.
    fn publish<'a>(&'a self, channel: &'a str, payload: &'a [u8]) -> BoxFuture<'a, Result<u64, CacheError>> {
        Box::pin(async move {
            let client = self.client().await?;
            client.publish(channel, None, &[], payload).map_err(to_cache_err)?;
            client.flush().await.map_err(to_cache_err)?;
            Ok(0)
        })
    }
}

impl Subscriber for NatsPubSub {
    fn subscribe<'a>(&'a self, channels: &'a [&'a str]) -> BoxFuture<'a, Result<Box<dyn Subscription + 'a>, CacheError>> {
        Box::pin(async move {
            // Its own connection, so a slow subscriber never delays publishes.
            let client = Client::connect(self.options.clone()).await.map_err(to_cache_err)?;
            let subs = channels.iter().map(|c| client.subscribe(c, None)).collect::<Result<Vec<_>, _>>().map_err(to_cache_err)?;
            client.flush().await.map_err(to_cache_err)?;
            Ok(Box::new(NatsSubscription { _client: client, subs }) as Box<dyn Subscription>)
        })
    }
}

/// Subscriptions to one or more subjects on one connection.
struct NatsSubscription {
    _client: Client,
    subs: Vec<crate::Subscriber>,
}

impl Subscription for NatsSubscription {
    fn recv(&mut self) -> BoxFuture<'_, Result<Message, CacheError>> {
        Box::pin(async move {
            // Whichever subject has a message first. A `next` future that loses the
            // race is dropped without taking anything: messages wait in the client.
            let mut nexts: Vec<_> = self.subs.iter_mut().map(|s| Box::pin(s.next())).collect();
            let msg = std::future::poll_fn(|cx| {
                for next in &mut nexts {
                    if let Poll::Ready(r) = next.as_mut().poll(cx) {
                        return Poll::Ready(r);
                    }
                }
                Poll::Pending
            })
            .await
            .map_err(to_cache_err)?;
            Ok(Message { channel: msg.subject, payload: msg.payload })
        })
    }
}
