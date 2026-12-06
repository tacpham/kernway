//! Shard bootstrap — one listener, one executor, one thread per core.

use std::cell::Cell;
use std::future::Future;
use std::io;
use std::net::{SocketAddr, TcpListener};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rt_core::{Executor, MailboxReceiver, Shutdown};

use crate::placement::{Handoff, Placement};

use crate::activity;
use crate::listener::{self, AsyncTcpListener};
use crate::stream::AsyncTcpStream;
use crate::sys;
use crate::upgrade::{self, Readiness, Upgrader};

/// How to spread a server across cores.
#[derive(Debug, Clone)]
pub struct ShardConfig {
    /// Address every shard binds.
    pub addr: SocketAddr,
    /// Number of shards. Defaults to one per CPU.
    pub shards: usize,
    /// `listen(2)` backlog per shard.
    pub backlog: i32,
    /// Pin each shard's thread to a core. Advisory — see
    /// [`rt_core::pin_current_thread_to_core`]. Off by default.
    ///
    /// A pinned shard cannot leave its core when something else wants it — the
    /// blocking pool's threads, another process, a neighbouring container.
    /// Measured: during a file download benchmark the scheduler put all 24
    /// blocking-pool threads on one shard's core; that shard's connections got
    /// a fifth of the others' throughput, p99 went to 0.6–0.8 s, and the server
    /// moved half the bytes it moved unpinned (9 vs 17 GB/s). Small requests
    /// were the same either way. Pin only on a box whose cores are Kernway's
    /// alone, and measure.
    pub pin_threads: bool,
    /// Place each new connection on the least-loaded shard (default on).
    ///
    /// The shard that accepts a connection hands it to another if that one
    /// holds fewer connections, before any task exists for it — see
    /// `placement.rs`. On Linux this evens out the kernel's `SO_REUSEPORT`
    /// hash; on macOS and Windows, which have one listener, it is what puts
    /// every core to work. Off: a connection is served where it was accepted
    /// (and macOS/Windows run one shard).
    pub place_connections: bool,
    /// Disable Nagle on accepted connections.
    pub nodelay: bool,
    /// How long a shard waits for in-flight connections after it stops
    /// accepting. See [`run_shards_with_shutdown`].
    pub drain_timeout: Duration,
    /// Most connections one shard holds open at once.
    ///
    /// At the limit the shard stops accepting until one closes; new connections
    /// wait in the kernel's listen backlog ([`backlog`](Self::backlog)) instead
    /// of costing a descriptor to refuse. A WebSocket counts for as long as it
    /// is open. See [`active_connections`](crate::active_connections).
    pub max_connections: usize,
    /// Lets [`Upgrader::upgrade`] hand this server's listening sockets to its
    /// successor (KEP-0015). Off unless set: see [`upgrades`](Self::upgrades).
    pub upgrader: Option<Upgrader>,
}

/// Default per-shard connection limit.
///
/// Comfortably above what a keep-alive web load needs per core, and low enough
/// that a flood of idle sockets meets this limit before it meets the process's
/// descriptor limit on a typical server.
pub const DEFAULT_MAX_CONNECTIONS: usize = 10_000;

/// First and longest pause after `accept` fails for lack of resources.
const EXHAUSTION_BACKOFF_MIN: Duration = Duration::from_millis(10);
const EXHAUSTION_BACKOFF_MAX: Duration = Duration::from_secs(1);

/// Default grace period for in-flight connections.
///
/// Long enough for a request that is already being served to finish, short
/// enough to stay inside the termination grace period orchestrators give a
/// container by default (Kubernetes: 30s, then `SIGKILL`) — a drain that
/// outlives that window is not a graceful shutdown, it is a kill with extra
/// steps.
pub const DEFAULT_DRAIN_TIMEOUT: Duration = Duration::from_secs(15);

impl ShardConfig {
    /// Config for `addr` with one shard per CPU.
    pub fn new(addr: SocketAddr) -> Self {
        Self {
            addr,
            shards: rt_core::default_shard_count(),
            backlog: 1024,
            pin_threads: false,
            place_connections: true,
            nodelay: true,
            drain_timeout: DEFAULT_DRAIN_TIMEOUT,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            upgrader: None,
        }
    }

    /// Let `upgrader` start a successor and hand it the listening sockets
    /// while this server runs (KEP-0015). It holds copies of the sockets from
    /// the first accept until the server stops accepting.
    pub fn upgrades(mut self, upgrader: Upgrader) -> Self {
        self.upgrader = Some(upgrader);
        self
    }

    /// Override the per-shard connection limit (at least 1).
    pub fn max_connections(mut self, max: usize) -> Self {
        self.max_connections = max.max(1);
        self
    }

    /// Override the shard count.
    pub fn shards(mut self, shards: usize) -> Self {
        self.shards = shards.max(1);
        self
    }

    /// Override the listen backlog.
    pub fn backlog(mut self, backlog: i32) -> Self {
        self.backlog = backlog;
        self
    }

    /// Turn thread pinning on or off (default off — see the field).
    pub fn pin_threads(mut self, pin: bool) -> Self {
        self.pin_threads = pin;
        self
    }

    /// Turn connection placement on or off (default on — see the field).
    pub fn place_connections(mut self, place: bool) -> Self {
        self.place_connections = place;
        self
    }

    /// How long to let in-flight connections finish after shutdown is signalled.
    pub fn drain_timeout(mut self, timeout: Duration) -> Self {
        self.drain_timeout = timeout;
        self
    }
}

thread_local! {
    /// This thread's shard index, set once when a shard thread starts.
    static SHARD_INDEX: Cell<Option<usize>> = const { Cell::new(None) };
}

/// The index of the shard running on this thread, or `None` off-shard (the
/// main thread, a `spawn_blocking` worker, a test).
///
/// Indexes are `0..shard_thread_count(&config)`, the same numbering
/// [`run_shards_with_init`]'s `init` receives — so it doubles as "which
/// [`CoreMesh`](crate::CoreMesh) receiver is mine".
pub fn shard_index() -> Option<usize> {
    SHARD_INDEX.with(Cell::get)
}

/// How many shard threads [`run_shards`] and friends will start for `config`.
///
/// `config.shards`, except where `SO_REUSEPORT` does not distribute
/// connections ([`sys::supports_reuseport`] is false: macOS, Windows) *and*
/// placement is off — then the one listener means one shard. Size anything
/// indexed by shard — a [`CoreMesh`](crate::CoreMesh) in particular — with
/// this, not with `config.shards`, or messages routed to a shard that never
/// started are never received.
pub fn shard_thread_count(config: &ShardConfig) -> usize {
    if sys::supports_reuseport() || config.place_connections {
        config.shards
    } else {
        1
    }
}

/// Create one listener per shard, all bound to the same address.
///
/// On Linux each gets its own `SO_REUSEPORT` socket, so the kernel hashes
/// incoming connections across them and no shared accept queue exists. Where
/// the kernel does not distribute ([`sys::balances_reuseport`] is false and
/// placement is on, or `SO_REUSEPORT` is missing) this returns a **single**
/// listener — the caller must not assume `len() == config.shards`.
pub fn bootstrap_shards(config: &ShardConfig) -> io::Result<Vec<TcpListener>> {
    // Where the kernel would not spread connections over several listeners
    // (macOS: the last one bound takes them all), one listener and placement
    // do it properly.
    let one = !sys::supports_reuseport() || (config.place_connections && !sys::balances_reuseport());
    if one {
        return Ok(vec![sys::bind_listener(
            config.addr,
            config.backlog,
            false,
        )?]);
    }

    let mut listeners = Vec::with_capacity(config.shards);
    // Bind the first socket explicitly so port 0 resolves to a concrete port
    // that the remaining shards can share.
    let first = sys::bind_listener(config.addr, config.backlog, true)?;
    let addr = first.local_addr()?;
    listeners.push(first);
    for _ in 1..config.shards {
        listeners.push(sys::bind_listener(addr, config.backlog, true)?);
    }
    Ok(listeners)
}

/// Run `handler` for every accepted connection, across all shards. Blocks until
/// every shard thread exits (i.e. normally forever).
///
/// `handler` is cloned into each shard thread; the futures it returns are polled
/// only on the shard that accepted the connection, so they need not be `Send`.
///
/// # Shutdown
/// This form never returns on its own — only the process ends it. Use
/// [`run_shards_with_shutdown`] to stop on a signal and drain in-flight
/// connections first.
pub fn run_shards<F, Fut>(config: ShardConfig, handler: F) -> io::Result<()>
where
    F: Fn(AsyncTcpStream) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = ()> + 'static,
{
    // A signal nobody holds a trigger for can never fire, so the accept loop
    // below is exactly the unconditional one, with no extra poll on the path.
    run_shards_with_shutdown(config, Shutdown::new(), handler)
}

/// Like [`run_shards`], but every shard stops when `shutdown` fires.
///
/// Shutdown happens in two steps, and the order is what makes it graceful:
///
/// 1. **Stop accepting.** Each shard drops its listener the moment the signal
///    arrives, which closes the socket and releases the port. Connections the
///    kernel had already queued but nobody accepted are reset — the client sees
///    a refused connection and retries, rather than a request that is accepted
///    and then abandoned half-served.
/// 2. **Drain.** Connections already accepted keep running, then background
///    work registered with [`track_background`](crate::track_background)
///    finishes, together within [`ShardConfig::drain_timeout`]. Other tasks on
///    the shard (a driver's connection actor) are not waited for. A shard that
///    reaches the deadline with work outstanding logs how much it abandoned and
///    exits anyway; the alternative — waiting on a client that never sends its next
///    byte — is a shutdown that never completes.
///
/// Returns once every shard has finished draining.
///
/// ```no_run
/// use rt_core::Shutdown;
/// use rt_net::{run_shards_with_shutdown, ShardConfig};
///
/// let shutdown = Shutdown::new();
/// rt_core::on_interrupt({
///     let shutdown = shutdown.clone();
///     move || shutdown.trigger()
/// })
/// .unwrap();
///
/// let config = ShardConfig::new("0.0.0.0:8080".parse().unwrap());
/// run_shards_with_shutdown(config, shutdown, |_stream| async {}).unwrap();
/// ```
pub fn run_shards_with_shutdown<F, Fut>(
    config: ShardConfig,
    shutdown: Shutdown,
    handler: F,
) -> io::Result<()>
where
    F: Fn(AsyncTcpStream) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = ()> + 'static,
{
    run_shards_with_init(config, shutdown, |_index| {}, handler)
}

/// Like [`run_shards_with_shutdown`], plus a per-shard `init` hook.
///
/// `init(index)` runs once on each shard thread, inside that shard's executor
/// and before its first `accept`, so it can [`rt_core::spawn`] shard-local
/// background tasks — the consumer of a [`CoreMesh`](crate::CoreMesh)
/// receiver, a per-core cache sweeper. `index` matches [`shard_index`].
///
/// Tasks spawned here do **not** hold the drain open: once connections are
/// closed, the shard exits and drops them. Work that must finish before the
/// shard exits (a write in progress) holds a
/// [`track_background`](crate::track_background) guard while it runs.
///
/// ```no_run
/// use std::sync::{Arc, Mutex};
/// use rt_core::Shutdown;
/// use rt_net::{run_shards_with_init, shard_thread_count, CoreMesh, ShardConfig};
///
/// let config = ShardConfig::new("0.0.0.0:8080".parse().unwrap());
/// let (mesh, receivers) = CoreMesh::<String>::new(shard_thread_count(&config), 1024);
/// // Each shard takes its own receiver out of the table at startup.
/// let slots = Arc::new(Mutex::new(receivers.into_iter().map(Some).collect::<Vec<_>>()));
/// let shutdown = Shutdown::new();
///
/// let init = {
///     let shutdown = shutdown.clone();
///     move |index: usize| {
///         let mut rx = slots.lock().unwrap()[index].take().expect("one receiver per shard");
///         let shutdown = shutdown.clone();
///         rt_core::spawn(async move {
///             while let Some(batch) = rt_core::until_shutdown(&shutdown, rx.recv_batch(64)).await {
///                 if batch.is_empty() {
///                     break; // every sender is gone
///                 }
///                 for msg in batch {
///                     let _ = msg; // handle it on this shard
///                 }
///             }
///         });
///     }
/// };
///
/// run_shards_with_init(config, shutdown, init, move |_stream| {
///     let mesh = mesh.clone();
///     async move {
///         let room = mesh.core_for(42);
///         let _ = mesh.send_to(room, "join".to_string());
///     }
/// })
/// .unwrap();
/// ```
pub fn run_shards_with_init<I, F, Fut>(
    config: ShardConfig,
    shutdown: Shutdown,
    init: I,
    handler: F,
) -> io::Result<()>
where
    I: Fn(usize) + Clone + Send + 'static,
    F: Fn(AsyncTcpStream) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = ()> + 'static,
{
    let shards = shard_thread_count(&config);
    // Sockets a predecessor or systemd handed this process, else fresh ones:
    // one per shard where the kernel distributes; else one, on shard 0.
    let mut inherited = upgrade::take_inherited()?;
    let listeners = match inherited.as_mut() {
        Some(inherited) => adopt_listeners(&config, std::mem::take(&mut inherited.listeners))?,
        None => bootstrap_shards(&config)?,
    };
    if let Some(upgrader) = &config.upgrader {
        // Copies of the same sockets, for a successor; dropped when the shards
        // stop accepting, so an ordinary shutdown still closes the port.
        upgrader.serving(listeners.iter().map(TcpListener::try_clone).collect::<io::Result<_>>()?);
    }
    let readiness = Readiness::new(shards, inherited.as_mut());
    let mut per_shard = distribute(listeners, shards).into_iter();
    let (placement, inboxes) = Placement::new(shards);
    let mut threads = Vec::with_capacity(shards);

    for (index, inbox) in inboxes.into_iter().enumerate() {
        let listeners = per_shard.next().unwrap_or_default();
        let handler = handler.clone();
        let init = init.clone();
        let config = config.clone();
        let shutdown = shutdown.clone();
        let placement = placement.clone();
        let readiness = Arc::clone(&readiness);
        threads.push(
            std::thread::Builder::new()
                .name(format!("kernway-shard-{index}"))
                .spawn(move || shard_main(index, listeners, placement, inbox, config, shutdown, readiness, init, handler))?,
        );
    }

    let mut result = Ok(());
    for thread in threads {
        let outcome = thread.join().unwrap_or_else(|_| Err(io::Error::other("a shard thread panicked")));
        if result.is_ok() {
            result = outcome;
        }
    }
    if let Some(upgrader) = &config.upgrader {
        upgrader.stopped();
    }
    result
}

/// Take the listeners handed to this process: they must be on the configured
/// port (port 0 takes whatever came), and there must be as many as this
/// platform wants — missing ones are bound beside them.
fn adopt_listeners(config: &ShardConfig, mut listeners: Vec<TcpListener>) -> io::Result<Vec<TcpListener>> {
    let addr = listeners[0].local_addr()?;
    for listener in &listeners {
        let port = listener.local_addr()?.port();
        if config.addr.port() != 0 && port != config.addr.port() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("the inherited socket listens on port {port}, but this server is configured for {}", config.addr),
            ));
        }
    }
    let wanted = if sys::supports_reuseport() && !(config.place_connections && !sys::balances_reuseport()) {
        config.shards
    } else {
        1
    };
    while listeners.len() < wanted {
        listeners.push(sys::bind_listener(addr, config.backlog, true)?);
    }
    Ok(listeners)
}

/// Deal `listeners` out to `shards` shards: the first to shard 0, and so on,
/// wrapping when there are more listeners than shards (a predecessor that ran
/// more) — every inherited socket must have a shard accepting from it, or the
/// connections the kernel queues on it wait forever.
fn distribute(listeners: Vec<TcpListener>, shards: usize) -> Vec<Vec<TcpListener>> {
    let mut out: Vec<Vec<TcpListener>> = (0..shards.max(1)).map(|_| Vec::new()).collect();
    let n = out.len();
    for (i, listener) in listeners.into_iter().enumerate() {
        out[i % n].push(listener);
    }
    out
}

/// The body of one shard thread: pin, build an executor, accept until told to
/// stop, then drain.
#[allow(clippy::too_many_arguments)]
fn shard_main<I, F, Fut>(
    index: usize,
    listeners: Vec<TcpListener>,
    placement: Placement,
    mut inbox: MailboxReceiver<Handoff>,
    config: ShardConfig,
    shutdown: Shutdown,
    readiness: Arc<Readiness>,
    init: I,
    handler: F,
) -> io::Result<()>
where
    I: Fn(usize),
    F: Fn(AsyncTcpStream) -> Fut + 'static,
    Fut: Future<Output = ()> + 'static,
{
    SHARD_INDEX.with(|slot| slot.set(Some(index)));
    if config.pin_threads {
        // Advisory: unpinned shards are correct, just less cache-friendly, so a
        // platform that cannot pin must not fail to start.
        if let Err(e) = rt_core::pin_current_thread_to_core(index) {
            // Expected on macOS/Windows (no affinity API) — advisory, not a problem.
            // Diagnostic, so debug: quiet in production, visible when you ask for it.
            kernway_log::debug!(target: "rt_net", "shard {index} runs unpinned: {e}");
        }
    }

    let executor = Executor::new()?;
    executor.block_on(async move {
        let mut listeners = listeners.into_iter().map(AsyncTcpListener::from_std).collect::<io::Result<Vec<_>>>()?;
        if index == 0 {
            log_io_driver();
        }
        // After the listener is registered (a bind failure surfaces first) and
        // before the first accept, so shard-local tasks exist by the time the
        // first connection could need them.
        init(index);
        let connections = activity::connections();
        let handler = Rc::new(handler);
        let serve = {
            let handler = Rc::clone(&handler);
            let nodelay = config.nodelay;
            move |mut stream: AsyncTcpStream| {
                if nodelay {
                    let _ = stream.set_nodelay(true);
                }
                stream.track_as_connection();
                // One task per connection, on this shard — never migrated.
                rt_core::spawn(handler(stream));
            }
        };
        let serve: Rc<dyn Fn(AsyncTcpStream)> = Rc::new(serve);
        // Connections other shards placed here.
        placement.publish(index, Arc::clone(&connections));
        // Dropped by the inbox task once it has served the last connection
        // handed here: the drain must not start before that.
        let (inbox_open, mut inbox_done) = rt_core::mailbox::mailbox::<()>(1);
        {
            let placement = placement.clone();
            let shutdown = shutdown.clone();
            let serve = Rc::clone(&serve);
            rt_core::spawn(async move {
                while let Some(Some(raw)) = rt_core::until_shutdown(&shutdown, inbox.recv()).await {
                    // Counted here before it stops counting as incoming, so
                    // the load others read never dips in between.
                    if let Ok(stream) = AsyncTcpStream::from_mio(raw) {
                        serve(stream);
                    }
                    placement.adopted(index);
                }
                // Closing the inbox: a shard handing us a connection from now
                // on gets it back and serves it itself. One handed over just
                // before the close is still served here, not dropped unanswered.
                inbox.close();
                while let Ok(raw) = inbox.try_recv() {
                    if let Ok(stream) = AsyncTcpStream::from_mio(raw) {
                        serve(stream);
                    }
                    placement.adopted(index);
                }
                drop(inbox_open);
            });
        }
        // Registered and about to accept: a predecessor waiting to step down
        // may, once every shard has got here.
        readiness.shard_accepting();
        if listeners.is_empty() {
            // No listener of our own (macOS/Windows: shard 0 accepts for all):
            // serve what is placed here until told to stop.
            let _ = rt_core::until_shutdown(&shutdown, std::future::pending::<()>()).await;
            let _ = inbox_done.recv().await;
            return finish(index, &config).await;
        }
        // More listeners than shards (inherited from a predecessor that ran
        // more): the extra ones accept in tasks of their own.
        let first = listeners.remove(0);
        for extra in listeners {
            let accepting = Accepting { index, config: config.clone(), shutdown: shutdown.clone(), placement: placement.clone(), serve: Rc::clone(&serve) };
            rt_core::spawn(async move {
                if let Err(e) = accepting.run(extra).await {
                    kernway_log::warn!(target: "rt_net", "shard {index} stopped accepting on an inherited socket: {e}");
                }
            });
        }
        let accepting = Accepting { index, config: config.clone(), shutdown: shutdown.clone(), placement, serve };
        accepting.run(first).await?;
        if let Some(upgrader) = &config.upgrader {
            // Not accepting any more: an upgrade from here on has nothing to
            // hand over, and the port closes with this shard's socket.
            upgrader.stopped();
        }
        let _ = inbox_done.recv().await;
        finish(index, &config).await
    })?
}

/// One listener's accept loop on a shard.
struct Accepting {
    index: usize,
    config: ShardConfig,
    shutdown: Shutdown,
    placement: Placement,
    serve: Rc<dyn Fn(AsyncTcpStream)>,
}

impl Accepting {
    /// Accept until shutdown, then close the listening socket.
    async fn run(self, mut listener: AsyncTcpListener) -> io::Result<()> {
        let Self { index, config, shutdown, placement, serve } = self;
        let connections = activity::connections();
        let mut backoff = EXHAUSTION_BACKOFF_MIN;
        let mut exhausted_since: Option<(Instant, u64)> = None;
        loop {
            // At the limit, with nowhere to place more: stop accepting until a
            // connection closes. Waiting here leaves new clients in the kernel's
            // backlog, which costs us nothing, rather than accepting them only
            // to refuse them.
            if connections.active() >= config.max_connections
                && !(config.place_connections && placement.choose(index, config.max_connections).is_some())
            {
                kernway_log::debug!(
                    target: "rt_net",
                    "shard {index} at its connection limit ({}); pausing accept",
                    config.max_connections
                );
                let below = connections.below(config.max_connections);
                if rt_core::until_shutdown(&shutdown, below).await.is_none() {
                    break;
                }
            }
            let Some(accepted) = rt_core::until_shutdown(&shutdown, listener.accept_raw()).await else {
                break;
            };
            let raw = match accepted {
                Ok((raw, _peer)) => raw,
                // Out of descriptors / buffers / memory: wait and try again.
                // Ending the loop instead would leave this shard's share of the
                // port unserved for the life of the process.
                Err(e) if listener::is_resource_exhaustion(&e) => {
                    let (_, failures) = exhausted_since.get_or_insert((Instant::now(), 0));
                    *failures += 1;
                    if *failures == 1 {
                        kernway_log::warn!(
                            target: "rt_net",
                            "shard {index} cannot accept: {e}; backing off ({} open here)",
                            connections.active()
                        );
                    }
                    let pause = rt_core::sleep(backoff);
                    if rt_core::until_shutdown(&shutdown, pause).await.is_none() {
                        break;
                    }
                    backoff = (backoff * 2).min(EXHAUSTION_BACKOFF_MAX);
                    continue;
                }
                Err(e) => return Err(e),
            };
            if let Some((since, failures)) = exhausted_since.take() {
                kernway_log::warn!(
                    target: "rt_net",
                    "shard {index} accepting again after {failures} failed accept(s) over {:?}",
                    since.elapsed()
                );
            }
            backoff = EXHAUSTION_BACKOFF_MIN;
            let raw = match config.place_connections.then(|| placement.choose(index, config.max_connections)).flatten() {
                Some(to) => match placement.hand_off(to, raw) {
                    Ok(()) => continue,
                    Err(raw) => raw, // that shard is behind or stopping: serve it here
                },
                None => raw,
            };
            match AsyncTcpStream::from_mio(raw) {
                Ok(stream) => serve(stream),
                Err(e) => kernway_log::warn!(target: "rt_net", "shard {index} could not register a connection: {e}"),
            }
        }
        // Close the listening socket before draining: a client that connects
        // now must be refused outright, not accepted by a server on its way out
        // (unless a successor holds the same socket and accepts it instead).
        drop(listener);
        Ok(())
    }
}

/// Stop: close the listening socket (the caller's), then drain this shard.
async fn finish(index: usize, config: &ShardConfig) -> io::Result<()> {
    {
        let left = drain(config.drain_timeout).await;
        if left.connections > 0 || left.background > 0 {
            kernway_log::warn!(
                target: "rt_net",
                "shard {index} gave up on {} connection(s) and {} background job(s) after {:?} of draining",
                left.connections,
                left.background,
                config.drain_timeout
            );
        }
        Ok(())
    }
}

/// What a drain left behind when its deadline passed.
struct Abandoned {
    connections: usize,
    background: usize,
}

/// Wait for this shard's connections to close, then for its registered
/// background work ([`track_background`](crate::track_background)), both within
/// one `timeout`.
///
/// Counts connections, not tasks: a driver's connection actor never finishes,
/// and counting it held every shutdown open for the whole timeout. Each wait is
/// woken by the guard that releases the last unit, so a drain costs no polling.
async fn drain(timeout: Duration) -> Abandoned {
    let deadline = Instant::now() + timeout;
    let connections = activity::connections();
    let background = activity::background();
    let remaining = || deadline.saturating_duration_since(Instant::now());
    let _ = rt_core::timeout(remaining(), connections.below(1)).await;
    let _ = rt_core::timeout(remaining(), background.below(1)).await;
    Abandoned {
        connections: connections.active(),
        background: background.active(),
    }
}

/// Say which I/O driver the shards run (KEP-0014). A fallback is a warning
/// with its reason; an explicit choice that was met is info; `auto` on the
/// readiness driver, the everyday case, stays at debug.
fn log_io_driver() {
    let Some(driver) = rt_core::io_driver() else { return };
    match &driver.fallback {
        Some(why) => kernway_log::warn!(
            target: "rt_net",
            "I/O driver: {} requested, running {} instead: {why}",
            driver.requested,
            driver.running
        ),
        None if driver.requested == rt_core::IoBackend::Auto => {
            kernway_log::debug!(target: "rt_net", "I/O driver: {} (auto)", driver.running)
        }
        None => match (driver.uring, driver.completion_io) {
            (Some(t), true) => kernway_log::info!(
                target: "rt_net",
                "I/O driver: {} (completion I/O, {} × {} B receive buffers per shard, {} B send budget)",
                driver.running,
                t.recv_buffers,
                t.recv_buffer_size,
                t.send_budget
            ),
            _ => kernway_log::info!(target: "rt_net", "I/O driver: {}", driver.running),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_uses_one_shard_per_cpu() {
        let config = ShardConfig::new("127.0.0.1:0".parse().unwrap());
        assert_eq!(config.shards, rt_core::default_shard_count());
        assert!(config.shards >= 1);
    }

    #[test]
    fn shard_count_is_clamped_to_at_least_one() {
        let config = ShardConfig::new("127.0.0.1:0".parse().unwrap()).shards(0);
        assert_eq!(config.shards, 1, "zero shards would accept nothing");
    }

    #[test]
    fn bootstrap_binds_every_shard_to_the_same_port() {
        let config = ShardConfig::new("127.0.0.1:0".parse().unwrap()).shards(4);
        let listeners = bootstrap_shards(&config).unwrap();

        if sys::balances_reuseport() {
            assert_eq!(listeners.len(), 4);
        } else {
            assert_eq!(listeners.len(), 1, "a kernel that does not balance → one listener, and placement");
        }

        let port = listeners[0].local_addr().unwrap().port();
        assert_ne!(port, 0);
        for listener in &listeners {
            assert_eq!(listener.local_addr().unwrap().port(), port);
        }
    }

    #[test]
    fn bootstrapped_listeners_accept_real_connections() {
        let config = ShardConfig::new("127.0.0.1:0".parse().unwrap()).shards(2);
        let listeners = bootstrap_shards(&config).unwrap();
        let addr = listeners[0].local_addr().unwrap();

        // Which shard the kernel picks is its business (and on macOS it does not
        // balance at all) — the guarantee under test is only that a connection
        // to the shared port lands on one of them.
        let client = std::thread::spawn(move || std::net::TcpStream::connect(addr));
        let mut accepted = false;
        for listener in &listeners {
            listener.set_nonblocking(true).unwrap();
        }
        for _ in 0..200 {
            for listener in &listeners {
                if listener.accept().is_ok() {
                    accepted = true;
                }
            }
            if accepted {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        client.join().unwrap().unwrap();
        assert!(accepted, "no shard accepted the connection");
    }

    /// A server on an ephemeral port, plus the address it ended up on.
    ///
    /// The port has to be read back from the bound listener *before* the shards
    /// take it, so the test can connect without guessing.
    fn spawn_server<F, Fut>(
        shutdown: Shutdown,
        drain_timeout: Duration,
        handler: F,
    ) -> (SocketAddr, std::thread::JoinHandle<io::Result<()>>)
    where
        F: Fn(AsyncTcpStream) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = ()> + 'static,
    {
        // One shard: the assertions are about the shutdown path, and a single
        // listener makes "the port is closed" unambiguous.
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = probe.local_addr().unwrap();
        drop(probe);

        let config = ShardConfig::new(addr)
            .shards(1)
            .pin_threads(false)
            .drain_timeout(drain_timeout);
        spawn_server_with(config, shutdown, handler)
    }

    fn spawn_server_with<F, Fut>(
        config: ShardConfig,
        shutdown: Shutdown,
        handler: F,
    ) -> (SocketAddr, std::thread::JoinHandle<io::Result<()>>)
    where
        F: Fn(AsyncTcpStream) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = ()> + 'static,
    {
        let addr = config.addr;
        let server =
            std::thread::spawn(move || run_shards_with_shutdown(config, shutdown, handler));

        // Wait for the bind to land before handing the address back.
        for _ in 0..500 {
            if std::net::TcpStream::connect(addr).is_ok() {
                return (addr, server);
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        panic!("server never came up on {addr}");
    }

    #[test]
    fn init_runs_once_per_shard_with_its_index_and_can_consume_a_mesh() {
        use crate::CoreMesh;
        use std::sync::{mpsc, Arc, Mutex};

        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = probe.local_addr().unwrap();
        drop(probe);
        let config = ShardConfig::new(addr).shards(2).pin_threads(false);
        let shards = shard_thread_count(&config);

        let (mesh, receivers) = CoreMesh::<usize>::new(shards, 16);
        let slots = Arc::new(Mutex::new(
            receivers.into_iter().map(Some).collect::<Vec<_>>(),
        ));
        // (shard that received, message) for every delivered message.
        let (seen_tx, seen_rx) = mpsc::channel::<(usize, usize)>();
        let (started_tx, started_rx) = mpsc::channel::<(usize, Option<usize>)>();
        let shutdown = Shutdown::new();

        let init = {
            let shutdown = shutdown.clone();
            move |index: usize| {
                let _ = started_tx.send((index, shard_index()));
                let mut rx = slots.lock().unwrap()[index]
                    .take()
                    .expect("init must run once per shard");
                let shutdown = shutdown.clone();
                let seen = seen_tx.clone();
                rt_core::spawn(async move {
                    while let Some(Some(msg)) = rt_core::until_shutdown(&shutdown, rx.recv()).await
                    {
                        let _ = seen.send((index, msg));
                    }
                });
            }
        };
        let server = {
            let shutdown = shutdown.clone();
            std::thread::spawn(move || {
                run_shards_with_init(config, shutdown, init, |_stream| async {})
            })
        };

        let mut started: Vec<_> = (0..shards)
            .map(|_| started_rx.recv_timeout(Duration::from_secs(10)).unwrap())
            .collect();
        started.sort();
        for (index, (got, from_thread_local)) in started.into_iter().enumerate() {
            assert_eq!(got, index);
            assert_eq!(
                from_thread_local,
                Some(index),
                "shard_index() disagrees with init"
            );
        }
        assert_eq!(shard_index(), None, "the test thread is not a shard");

        // Sent from this (non-shard) thread; each must surface on its own shard.
        for core in 0..shards {
            mesh.send_to(core, 100 + core).unwrap();
        }
        let mut seen: Vec<_> = (0..shards)
            .map(|_| seen_rx.recv_timeout(Duration::from_secs(10)).unwrap())
            .collect();
        seen.sort();
        let expected: Vec<_> = (0..shards).map(|core| (core, 100 + core)).collect();
        assert_eq!(seen, expected);

        shutdown.trigger();
        server.join().unwrap().unwrap();
    }

    #[test]
    fn a_triggered_shutdown_stops_every_shard() {
        let shutdown = Shutdown::new();
        let (_addr, server) =
            spawn_server(shutdown.clone(), Duration::from_secs(5), |_stream| async {});

        shutdown.trigger();
        // `run_shards_with_shutdown` joins its threads, so returning at all
        // means every shard left its accept loop.
        let started = Instant::now();
        server.join().unwrap().unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "the shard sat in accept() instead of observing the signal"
        );
    }

    #[test]
    fn the_port_is_released_once_the_server_stops() {
        let shutdown = Shutdown::new();
        let (addr, server) =
            spawn_server(shutdown.clone(), Duration::from_secs(5), |_stream| async {});

        shutdown.trigger();
        server.join().unwrap().unwrap();

        // Nothing is listening any more: a fresh bind must succeed, and it is
        // the same check a rolling restart makes when the next process starts.
        std::net::TcpListener::bind(addr).expect("the listening socket outlived the shutdown");
    }

    #[test]
    fn an_in_flight_connection_finishes_before_the_shard_exits() {
        use std::io::Read;

        let shutdown = Shutdown::new();
        // The handler is still working when the signal arrives; a shutdown that
        // dropped it here would cut a half-written response.
        let (addr, server) = spawn_server(
            shutdown.clone(),
            Duration::from_secs(5),
            |mut stream| async move {
                rt_core::sleep(Duration::from_millis(150)).await;
                let _ = stream.write_all(b"done").await;
            },
        );

        let mut client = std::net::TcpStream::connect(addr).unwrap();
        // Give the shard a moment to accept, so the connection is genuinely
        // in-flight rather than still queued in the kernel.
        std::thread::sleep(Duration::from_millis(30));
        shutdown.trigger();

        let mut got = String::new();
        client.read_to_string(&mut got).unwrap();
        assert_eq!(got, "done", "the drain cut an in-flight connection short");
        server.join().unwrap().unwrap();
    }

    #[test]
    fn the_drain_timeout_bounds_a_connection_that_never_ends() {
        let shutdown = Shutdown::new();
        let (addr, server) = spawn_server(
            shutdown.clone(),
            Duration::from_millis(100),
            |_stream| async {
                // A client holding a connection open forever must not be able to
                // hold the shutdown open forever with it.
                std::future::pending::<()>().await;
            },
        );

        let _client = std::net::TcpStream::connect(addr).unwrap();
        std::thread::sleep(Duration::from_millis(30));

        let started = Instant::now();
        shutdown.trigger();
        server.join().unwrap().unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "a stuck connection blocked the shutdown: {:?}",
            started.elapsed()
        );
    }

    /// A free loopback address for a one-shard server.
    fn free_addr() -> SocketAddr {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        probe.local_addr().unwrap()
    }

    /// Reads one byte, or `None` if nothing arrives within `wait`.
    fn read_one(client: &mut std::net::TcpStream, wait: Duration) -> Option<u8> {
        use std::io::Read;
        client.set_read_timeout(Some(wait)).unwrap();
        let mut byte = [0u8; 1];
        match client.read(&mut byte) {
            Ok(1) => Some(byte[0]),
            _ => None,
        }
    }

    #[test]
    fn at_the_connection_limit_the_shard_waits_until_one_closes() {
        // The handler hands the socket to its own task as split halves and
        // returns at once — the way a WebSocket leaves HTTP. The connection must
        // still count until those halves are dropped.
        let config = ShardConfig::new(free_addr())
            .shards(1)
            .pin_threads(false)
            .max_connections(1);
        let shutdown = Shutdown::new();
        let (addr, server) = spawn_server_with(config, shutdown.clone(), |stream| async move {
            let (mut reader, mut writer) = stream.into_split();
            rt_core::spawn(async move {
                let _ = writer.write_all(b"x").await;
                let mut buf = [0u8; 16];
                while matches!(reader.read(&mut buf).await, Ok(n) if n > 0) {}
            });
        });

        let mut first = std::net::TcpStream::connect(addr).unwrap();
        assert_eq!(read_one(&mut first, Duration::from_secs(2)), Some(b'x'));

        // The kernel completes the handshake, but the shard does not accept it.
        let mut second = std::net::TcpStream::connect(addr).unwrap();
        assert_eq!(
            read_one(&mut second, Duration::from_millis(300)),
            None,
            "a connection over the limit was served"
        );

        drop(first);
        assert_eq!(
            read_one(&mut second, Duration::from_secs(2)),
            Some(b'x'),
            "the shard did not resume accepting after a connection closed"
        );

        drop(second);
        shutdown.trigger();
        server.join().unwrap().unwrap();
    }

    #[test]
    fn the_drain_does_not_wait_for_tasks_that_are_not_connections() {
        // A driver actor, a cache sweeper: tasks that live as long as the
        // process. Counting them held every shutdown for the full timeout.
        let shutdown = Shutdown::new();
        let (addr, server) = spawn_server(shutdown.clone(), Duration::from_secs(10), |_stream| async {
            rt_core::spawn(std::future::pending::<()>());
        });
        drop(std::net::TcpStream::connect(addr).unwrap());
        std::thread::sleep(Duration::from_millis(30));

        let started = Instant::now();
        shutdown.trigger();
        server.join().unwrap().unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "an endless background task held the shutdown for {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn the_drain_waits_for_registered_background_work() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;

        let finished = Arc::new(AtomicBool::new(false));
        let shutdown = Shutdown::new();
        let (addr, server) = spawn_server(shutdown.clone(), Duration::from_secs(5), {
            let finished = Arc::clone(&finished);
            move |_stream| {
                let finished = Arc::clone(&finished);
                async move {
                    let guard = crate::track_background();
                    rt_core::spawn(async move {
                        rt_core::sleep(Duration::from_millis(200)).await;
                        finished.store(true, Ordering::SeqCst);
                        drop(guard);
                    });
                }
            }
        });
        drop(std::net::TcpStream::connect(addr).unwrap());
        std::thread::sleep(Duration::from_millis(30));

        shutdown.trigger();
        server.join().unwrap().unwrap();
        assert!(
            finished.load(Ordering::SeqCst),
            "the shard exited before registered background work finished"
        );
    }
}
