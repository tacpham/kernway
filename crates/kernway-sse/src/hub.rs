//! [`SseHub`]: Server-Sent Events across every instance and every core.
//!
//! A handler on any instance calls [`SseHub::publish`]; every browser listening
//! on that topic — on this instance or another, on any core — receives it. The
//! instances meet on a pub/sub bus (Redis, NATS, or anything implementing
//! [`PubSub`]), but **each core of each instance holds one bus subscription**,
//! not one per browser: a thousand screens cost a thousand local queues and a
//! handful of bus connections.
//!
//! ```rust,ignore
//! let hub = SseHub::new(move || Box::new(RedisPubSub::new(cfg.clone())) as Box<dyn PubSub>);
//! let h = hub.clone();
//! app.get("/ui-events", move |req: Request, _| {
//!     let topics: Vec<String> = req.query("resources").unwrap_or_default().split(',').map(str::to_string).collect();
//!     let last = req.header("last-event-id").map(str::to_string);
//!     let h = h.clone();
//!     async move { h.subscribe(&topics, last.as_deref()).into_response() }
//! })
//! // anywhere, on any instance
//! hub.publish("orders", SseEvent::named("change", r#"{"resource":"orders","op":"update","id":"a1"}"#)).await?;
//! ```
//!
//! What the hub adds over a raw subscription per client:
//!
//! - **Heartbeats** — a `: keep-alive` comment when nothing was sent for
//!   [`heartbeat`](SseHub::heartbeat) (default 15 s), so proxies and load
//!   balancers do not cut an idle stream.
//! - **Resume** — every event gets an `id`; a reconnecting browser sends
//!   `Last-Event-ID` and receives what it missed, from a per-core buffer of the
//!   last [`replay`](SseHub::replay) events (default 256).
//! - **Gaps are said, not hidden** — when the core cannot show it has every
//!   event after the client's id (too old, or a new process after a deploy,
//!   whose buffer starts empty), the stream opens with a `resync` event
//!   ([`resync_event`](SseHub::resync_event)): the client reloads what it
//!   shows. An app with a durable log replays from it instead
//!   ([`HubStream::replay`]), and nothing is missed.
//! - **Deploys hand clients over** — when the server starts to drain (a new
//!   build took over, KEP-0015), each stream ends cleanly with a short,
//!   jittered `retry:`, so browsers reconnect to the new build at once and
//!   resume, instead of waiting for the drain timeout to cut them.
//! - **Slow clients are cut, not buffered without bound** — a client more than
//!   [`client_queue`](SseHub::client_queue) events behind (default 1024) has its
//!   stream ended; the browser reconnects and resumes from its last id.
//! - **Bus outages heal** — a lost subscription is re-opened with backoff.
//!
//! Delivery is best effort, like the bus under it: an event published while an
//! instance is reconnecting to the bus does not reach that instance's clients.
//! Events that must not be lost go through a durable path (an outbox) and are
//! announced here.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::rc::{Rc, Weak};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::task::Waker;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use kernway_cache_core::pubsub::PubSub;
use kernway_cache_core::CacheError;
use kernway_core::error::StatusCode;
use kernway_core::layer::BoxFuture;
use kernway_core::response::{BodyStream, IntoResponse, Response};
use rt_core::state::PerShard;

use crate::SseEvent;

/// Default bus channel the instances meet on.
pub const DEFAULT_CHANNEL: &str = "kernway:sse";

type BusFactory = Arc<dyn Fn() -> Box<dyn PubSub> + Send + Sync>;

struct Config {
    bus: BusFactory,
    channel: String,
    heartbeat: Duration,
    replay: usize,
    client_queue: usize,
    resync: String,
    /// Distinguishes this process's ids from other instances'.
    origin: String,
    seq: AtomicU64,
}

/// Fan-out of SSE events across instances and cores ([module docs](self)).
/// Cheap to clone; `Send + Sync`.
#[derive(Clone)]
pub struct SseHub {
    config: Arc<Config>,
    shards: Arc<PerShard<RefCell<Option<Rc<ShardHub>>>>>,
}

impl SseHub {
    /// A hub over the bus `bus` makes — called once per core for its
    /// subscription, and again for publishing.
    pub fn new(bus: impl Fn() -> Box<dyn PubSub> + Send + Sync + 'static) -> Self {
        let nanos = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.subsec_nanos());
        Self {
            config: Arc::new(Config {
                bus: Arc::new(bus),
                channel: DEFAULT_CHANNEL.to_string(),
                heartbeat: Duration::from_secs(15),
                replay: 256,
                client_queue: 1024,
                resync: "resync".to_string(),
                origin: format!("{:x}{:x}", std::process::id(), nanos),
                seq: AtomicU64::new(0),
            }),
            shards: Arc::new(PerShard::new(|| RefCell::new(None))),
        }
    }

    fn configure(mut self, f: impl FnOnce(&mut Config)) -> Self {
        f(Arc::get_mut(&mut self.config).expect("configure the hub before cloning it"));
        self
    }

    /// Meet on `channel` instead of [`DEFAULT_CHANNEL`] (one per application on a
    /// shared bus).
    #[must_use]
    pub fn channel(self, channel: &str) -> Self {
        let channel = channel.to_string();
        self.configure(|c| c.channel = channel)
    }

    /// Send a keep-alive comment after this long without an event (default 15 s).
    #[must_use]
    pub fn heartbeat(self, every: Duration) -> Self {
        self.configure(|c| c.heartbeat = every)
    }

    /// Events kept per core for `Last-Event-ID` resume (default 256; 0 disables).
    #[must_use]
    pub fn replay(self, events: usize) -> Self {
        self.configure(|c| c.replay = events)
    }

    /// Events a client may fall behind before its stream is ended (default 1024).
    #[must_use]
    pub fn client_queue(self, events: usize) -> Self {
        self.configure(|c| c.client_queue = events.max(1))
    }

    /// Name of the event a stream opens with when the client's
    /// `Last-Event-ID` cannot be resumed from (default `resync`; its data is
    /// that id). The client reloads the state it shows.
    #[must_use]
    pub fn resync_event(self, name: &str) -> Self {
        let name = name.to_string();
        self.configure(|c| c.resync = name)
    }

    /// Send `event` to every client listening on `topic`, on every instance. An
    /// event without an `id` is given one (resume needs it). An app replaying
    /// from its own log ([`HubStream::replay`]) publishes with that log's ids
    /// (a sequence number), so a browser's `Last-Event-ID` points into it.
    pub async fn publish(&self, topic: &str, mut event: SseEvent) -> Result<(), CacheError> {
        if event.id.is_none() {
            let seq = self.config.seq.fetch_add(1, Ordering::Relaxed);
            event.id = Some(format!("{}-{seq}", self.config.origin));
        }
        let bus = (self.config.bus)();
        bus.publish(&self.config.channel, &encode(topic, &event)).await.map(drop)
    }

    /// A live SSE stream of the events published on any of `topics`, from now on —
    /// after replaying what followed `last_event_id` (the browser's
    /// `Last-Event-ID` header) if this core still has it. If it does not, the
    /// stream opens with the [`resync_event`](Self::resync_event) — or with
    /// what the app passes to [`HubStream::replay`].
    #[must_use]
    pub fn subscribe<S: AsRef<str>>(&self, topics: &[S], last_event_id: Option<&str>) -> HubStream {
        let shard = self.shard();
        let client = Rc::new(Client {
            topics: topics.iter().map(|t| t.as_ref().to_string()).collect(),
            queue: RefCell::new(VecDeque::new()),
            waker: RefCell::new(None),
            closed: Cell::new(false),
            limit: self.config.client_queue,
        });
        let mut gap = None;
        if let Some(last) = last_event_id {
            let ring = shard.ring.borrow();
            match ring.iter().position(|(_, w)| w.id.as_deref() == Some(last)) {
                Some(at) => {
                    for (topic, wire) in ring.iter().skip(at + 1) {
                        if client.wants(topic) {
                            client.push(Rc::clone(wire));
                        }
                    }
                }
                None => {
                    let resync = SseEvent::named(&self.config.resync, last);
                    client.push(Rc::new(Wire { id: None, text: resync.to_wire() }));
                    gap = Some(last.to_string());
                }
            }
        }
        shard.clients.borrow_mut().push(Rc::downgrade(&client));
        HubStream { client, heartbeat: self.config.heartbeat, ended: false, gap }
    }

    /// How many clients this core is streaming to.
    #[must_use]
    pub fn local_clients(&self) -> usize {
        let shard = self.shard();
        let mut clients = shard.clients.borrow_mut();
        clients.retain(|c| c.upgrade().is_some_and(|c| !c.closed.get()));
        clients.len()
    }

    /// This core's hub, created — and its bus subscription started — on first use.
    fn shard(&self) -> Rc<ShardHub> {
        if let Some(hub) = self.shards.get().borrow().as_ref() {
            return Rc::clone(hub);
        }
        let hub = Rc::new(ShardHub { clients: RefCell::new(Vec::new()), ring: RefCell::new(VecDeque::new()), replay: self.config.replay });
        *self.shards.get().borrow_mut() = Some(Rc::clone(&hub));
        rt_core::spawn(pump(Arc::clone(&self.config), Rc::downgrade(&hub)));
        hub
    }
}

/// One core's clients and recent events.
struct ShardHub {
    clients: RefCell<Vec<Weak<Client>>>,
    ring: RefCell<VecDeque<(String, Rc<Wire>)>>,
    replay: usize,
}

impl ShardHub {
    fn deliver(&self, topic: &str, event: SseEvent) {
        // Serialized once, shared by every client's queue and the ring.
        let wire = Rc::new(Wire { text: event.to_wire(), id: event.id });
        self.clients.borrow_mut().retain(|c| match c.upgrade() {
            Some(c) if !c.closed.get() => {
                if c.wants(topic) {
                    c.push(Rc::clone(&wire));
                }
                true
            }
            _ => false,
        });
        if self.replay > 0 {
            let mut ring = self.ring.borrow_mut();
            if ring.len() == self.replay {
                ring.pop_front();
            }
            ring.push_back((topic.to_string(), wire));
        }
    }
}

/// Receive from the bus for as long as this core's hub exists; reconnect on loss.
async fn pump(config: Arc<Config>, hub: Weak<ShardHub>) {
    let mut backoff = Duration::from_millis(100);
    while hub.strong_count() > 0 {
        let bus = (config.bus)();
        if let Ok(mut sub) = bus.subscribe(&[config.channel.as_str()]).await {
            backoff = Duration::from_millis(100);
            while let Ok(msg) = sub.recv().await {
                let Some(hub) = hub.upgrade() else { return };
                if let Some((topic, event)) = decode(&msg.payload) {
                    hub.deliver(&topic, event);
                }
            }
        }
        rt_core::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(5));
    }
}

/// One event as sent: its id (for resume and replay) and its wire text.
struct Wire {
    id: Option<String>,
    text: String,
}

/// One browser's queue.
struct Client {
    topics: Vec<String>,
    queue: RefCell<VecDeque<Rc<Wire>>>,
    waker: RefCell<Option<Waker>>,
    closed: Cell<bool>,
    limit: usize,
}

impl Client {
    fn wants(&self, topic: &str) -> bool {
        self.topics.iter().any(|t| t == topic)
    }

    fn push(&self, wire: Rc<Wire>) {
        let mut queue = self.queue.borrow_mut();
        if queue.len() >= self.limit {
            // Too far behind: end the stream; the browser resumes from its last id.
            self.closed.set(true);
            queue.clear();
        } else {
            queue.push_back(wire);
        }
        drop(queue);
        if let Some(w) = self.waker.borrow_mut().take() {
            w.wake();
        }
    }
}

/// A live SSE response from an [`SseHub`]. Dropping it (the browser went away)
/// unregisters the client.
pub struct HubStream {
    client: Rc<Client>,
    heartbeat: Duration,
    ended: bool,
    /// The client's `Last-Event-ID`, when this core could not resume from it.
    gap: Option<String>,
}

impl HubStream {
    /// The client's `Last-Event-ID` when this core could not replay what
    /// followed it (the id is older than its buffer, or this process started
    /// after the client's last event — a deploy). `None`: nothing was missed,
    /// or the client is new.
    #[must_use]
    pub fn missed_after(&self) -> Option<&str> {
        self.gap.as_deref()
    }

    /// Fill a [gap](Self::missed_after) from the app's durable log: `events`
    /// (what came after the client's id, oldest first) are sent before
    /// anything live, in place of the `resync` event, so the client misses
    /// nothing across a deploy. A live event that is also in `events` (it was
    /// published while the app read its log) is sent once. Call it before the
    /// stream is returned.
    ///
    /// ```rust,ignore
    /// let mut stream = hub.subscribe(&topics, last.as_deref());
    /// if let Some(after) = stream.missed_after() {
    ///     let seq: u64 = after.parse().unwrap_or(0);
    ///     stream.replay(op_log.since(seq).await?.into_iter().map(|op| op.into_event()));
    /// }
    /// stream.into_response()
    /// ```
    pub fn replay(&mut self, events: impl IntoIterator<Item = SseEvent>) {
        if self.gap.take().is_none() {
            return;
        }
        let mut queue = self.client.queue.borrow_mut();
        // The resync event subscribe queued first.
        queue.pop_front();
        let replayed: Vec<Rc<Wire>> = events.into_iter().map(|e| Rc::new(Wire { text: e.to_wire(), id: e.id })).collect();
        queue.retain(|live| live.id.is_none() || !replayed.iter().any(|r| r.id == live.id));
        for wire in replayed.into_iter().rev() {
            queue.push_front(wire);
        }
    }

    /// The next chunk to send: queued events, a heartbeat, or `None` to end.
    async fn next_chunk(&mut self) -> Option<Vec<u8>> {
        if self.ended {
            return None;
        }
        let client = Rc::clone(&self.client);
        let ready = std::future::poll_fn(|cx| {
            if client.closed.get() {
                return std::task::Poll::Ready(false);
            }
            if !client.queue.borrow().is_empty() {
                return std::task::Poll::Ready(true);
            }
            *client.waker.borrow_mut() = Some(cx.waker().clone());
            std::task::Poll::Pending
        });
        match rt_core::timeout(self.heartbeat, ready).await {
            Ok(true) => {
                // Everything queued goes out as one chunk.
                let mut out = String::new();
                for wire in self.client.queue.borrow_mut().drain(..) {
                    out.push_str(&wire.text);
                }
                Some(out.into_bytes())
            }
            Ok(false) => {
                self.ended = true;
                None
            }
            Err(_) => Some(b": keep-alive\n\n".to_vec()),
        }
    }
}

impl Drop for HubStream {
    fn drop(&mut self) {
        self.client.closed.set(true);
    }
}

impl BodyStream for HubStream {
    fn next(&mut self) -> BoxFuture<'_, std::io::Result<Option<Vec<u8>>>> {
        Box::pin(async move { Ok(self.next_chunk().await) })
    }

    /// Draining (a deploy): send what is queued and a jittered `retry:`, and
    /// end — the browser reconnects to the new build and resumes.
    fn on_shutdown(&mut self) -> Option<Vec<u8>> {
        self.ended = true;
        let mut out = String::new();
        for wire in self.client.queue.borrow_mut().drain(..) {
            out.push_str(&wire.text);
        }
        out.push_str(&crate::reconnect_soon());
        Some(out.into_bytes())
    }
}

impl IntoResponse for HubStream {
    fn into_response(self) -> Response {
        let mut resp = Response::new(StatusCode::OK).content_type("text/event-stream; charset=utf-8");
        resp.headers.insert("cache-control", "no-cache");
        // nginx buffers responses unless told not to.
        resp.headers.insert("x-accel-buffering", "no");
        resp.chunked(Box::new(self))
    }
}

/// `topic \n id \n event \n data` — data last, as it may hold newlines.
fn encode(topic: &str, event: &SseEvent) -> Vec<u8> {
    let line = |s: &str| s.replace(['\r', '\n'], " ");
    format!(
        "{}\n{}\n{}\n{}",
        line(topic),
        line(event.id.as_deref().unwrap_or("")),
        line(event.event.as_deref().unwrap_or("")),
        event.data
    )
    .into_bytes()
}

fn decode(payload: &[u8]) -> Option<(String, SseEvent)> {
    let text = std::str::from_utf8(payload).ok()?;
    let mut parts = text.splitn(4, '\n');
    let (topic, id, event, data) = (parts.next()?, parts.next()?, parts.next()?, parts.next()?);
    let opt = |s: &str| (!s.is_empty()).then(|| s.to_string());
    Some((topic.to_string(), SseEvent { id: opt(id), event: opt(event), data: data.to_string(), retry: None }))
}

#[cfg(test)]
mod tests {
    use super::{decode, encode};
    use crate::SseEvent;

    #[test]
    fn the_envelope_round_trips_multiline_data_and_flattens_header_newlines() {
        let e = SseEvent::with_id("7", "change", "line1\nline2");
        let (topic, back) = decode(&encode("orders", &e)).unwrap();
        assert_eq!(topic, "orders");
        assert_eq!((back.id.as_deref(), back.event.as_deref(), back.data.as_str()), (Some("7"), Some("change"), "line1\nline2"));
        let sneaky = SseEvent::named("x\ndata: forged", "d");
        let (_, back) = decode(&encode("t\nu", &sneaky)).unwrap();
        assert_eq!(back.event.as_deref(), Some("x data: forged"), "no field injection through a name");
    }
}
