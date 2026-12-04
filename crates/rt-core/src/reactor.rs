//! Reactor: I/O readiness for one shard, from the driver the platform and
//! configuration allow (KEP-0014).
//!
//! One reactor per shard. It owns the readiness registry: a source registers
//! once and gets a [`Token`]; each time a future on that source returns
//! `Pending` it parks its [`Waker`] here, and [`Reactor::poll`] hands the waker
//! back when the OS reports readiness.
//!
//! Readiness comes from one of two drivers, chosen when the reactor is built:
//! `mio` (`epoll` / `kqueue` / AFD), or io_uring's multishot poll on Linux
//! (see `sys/uring.rs`). Both deliver the same edge-triggered events, and
//! everything above the driver (parking, remembered edges, drain counting) is
//! the same code.

use std::collections::HashMap;
use std::io;
use std::task::Waker;
use std::time::Duration;

use mio::{Events, Interest, Poll, Token};

use crate::driver::{requested_io_backend, IoBackend, IoDriver};
use crate::sys::{IoSource, UringDriver};
use crate::task::Unparker;

/// Reserved for the cross-thread unparker — never dispatched to a task waker.
pub(crate) const UNPARK_TOKEN: Token = Token(0);

/// Which half of a source a future is waiting on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    /// Readable / incoming connection.
    Read,
    /// Writable / connect completed.
    Write,
}

/// What [`Reactor::recv_pause`] found.
#[derive(Debug)]
pub enum RecvPause {
    /// No receive is in the kernel: the socket may be read directly.
    Paused,
    /// A receive is being cancelled: park for reading and ask again (its last
    /// completion may queue more bytes, which come first).
    Pending,
    /// The stream already ended: `Ok` for end of stream, else its error.
    Ended(io::Result<()>),
}

/// One readiness report, whichever driver produced it.
pub(crate) struct Ready {
    pub(crate) token: Token,
    pub(crate) readable: bool,
    pub(crate) writable: bool,
    pub(crate) error: bool,
    pub(crate) read_closed: bool,
    pub(crate) write_closed: bool,
}

impl Ready {
    fn from_mio(event: &mio::event::Event) -> Self {
        Self {
            token: event.token(),
            readable: event.is_readable(),
            writable: event.is_writable(),
            error: event.is_error(),
            read_closed: event.is_read_closed(),
            write_closed: event.is_write_closed(),
        }
    }
}

/// Wakers parked on one registered source.
#[derive(Default)]
struct Parked {
    read: Option<Waker>,
    write: Option<Waker>,
    /// A readiness edge that arrived while no waker was parked for that direction.
    /// Both drivers are edge-triggered, so the OS will NOT re-deliver it — we remember it
    /// and honour it at the next `park`, otherwise the waiter sleeps until its
    /// timeout even though the kernel already has the data. This closes a
    /// lost-wakeup that shows up under concurrent connect→read transitions (a
    /// readable/writable edge coalesced onto a slot whose waker isn't parked yet).
    read_ready: bool,
    write_ready: bool,
    /// Readable edges seen so far (wrapping). A reader that drained the socket
    /// remembers this number; while it has not moved, no new data has arrived
    /// and a read would only return `EAGAIN` — see [`Reactor::drained`].
    read_edges: u32,
    /// The peer closed its sending side, or the socket failed — sticky. A read
    /// then returns 0 or the error at once, whatever the edge count says: the
    /// close can arrive in the same edge as the last data, so a short read that
    /// took that data has *not* left nothing to read.
    read_closed: bool,
}

type ParkedMap = HashMap<Token, Parked, crate::fasthash::BuildIdHasher>;

/// Where readiness comes from. Static dispatch: no `dyn` on the hot path.
/// The ring's state is boxed: it is several times the size of `mio`'s, and
/// costs one pointer hop per wait.
enum Driver {
    Readiness { poll: Poll, events: Events },
    Uring(Box<UringDriver>),
}

/// I/O event demultiplexer for a single shard.
pub struct Reactor {
    driver: Driver,
    parked: ParkedMap,
    /// Token 0 is the unparker, so real sources start at 1.
    next_token: usize,
    report: IoDriver,
}

impl Reactor {
    /// Create a reactor with the given event-buffer capacity, on the driver
    /// [`requested_io_backend`] names.
    pub fn with_capacity(capacity: usize) -> io::Result<Self> {
        Self::with_backend(requested_io_backend(), capacity)
    }

    /// Create a reactor with a 1024-event buffer.
    pub fn new() -> io::Result<Self> {
        Self::with_capacity(1024)
    }

    /// Create a reactor on `backend`, whatever the process-wide choice says.
    /// A driver that cannot run here falls back to the readiness driver;
    /// [`driver`](Self::driver) says which runs and why.
    pub fn with_backend(backend: IoBackend, capacity: usize) -> io::Result<Self> {
        let readiness = || -> io::Result<Driver> {
            Ok(Driver::Readiness {
                poll: Poll::new()?,
                events: Events::with_capacity(capacity),
            })
        };
        let (driver, fallback) = match backend {
            // No completion driver has passed KEP-0014's gate yet.
            IoBackend::Auto | IoBackend::Readiness => (readiness()?, None),
            IoBackend::Uring => {
                let entries = (capacity.clamp(64, 4096) as u32).next_power_of_two();
                match UringDriver::new(entries, UNPARK_TOKEN.0) {
                    Ok(uring) => (Driver::Uring(Box::new(uring)), None),
                    Err(why) => (readiness()?, Some(why)),
                }
            }
            IoBackend::Iocp => (
                readiness()?,
                Some("the IOCP driver is not built yet (KEP-0014 phase 3)".to_owned()),
            ),
        };
        let (running, completion_io, uring) = match &driver {
            Driver::Readiness { .. } => (IoBackend::Readiness, false, None),
            Driver::Uring(uring) => (IoBackend::Uring, uring.completion_io(), Some(uring.tuning())),
        };
        Ok(Self {
            driver,
            parked: HashMap::default(),
            next_token: UNPARK_TOKEN.0 + 1,
            report: IoDriver {
                requested: backend,
                running,
                completion_io,
                uring,
                fallback,
            },
        })
    }

    /// Which driver this reactor runs, what was asked for, and why they differ.
    pub fn driver(&self) -> &IoDriver {
        &self.report
    }

    /// The cross-thread wake-up that interrupts exactly this reactor's wait.
    pub(crate) fn unparker(&self) -> io::Result<Unparker> {
        match &self.driver {
            Driver::Readiness { poll, .. } => Ok(Unparker::Readiness(mio::Waker::new(
                poll.registry(),
                UNPARK_TOKEN,
            )?)),
            Driver::Uring(uring) => Ok(Unparker::Uring(uring.unparker())),
        }
    }

    /// Register an I/O source and return the token identifying it.
    ///
    /// Registers for read **and** write readiness: a socket is typically read
    /// and written by the same task, and re-registering per direction costs an
    /// extra syscall per switch.
    pub fn register<S: IoSource + ?Sized>(&mut self, source: &mut S) -> io::Result<Token> {
        let token = Token(self.next_token);
        self.next_token += 1;
        match &mut self.driver {
            Driver::Readiness { poll, .. } => {
                poll.registry()
                    .register(source, token, Interest::READABLE | Interest::WRITABLE)?
            }
            Driver::Uring(uring) => uring.register(token.0, source)?,
        }
        self.parked.insert(token, Parked::default());
        Ok(token)
    }

    /// Register a TCP stream. Returns its token, and whether it does
    /// completion I/O: reads through [`recv`](Self::recv) and friends, writes
    /// through [`send`](Self::send). Only the io_uring driver with a buffer
    /// ring says yes.
    pub fn register_stream<S: IoSource + ?Sized>(&mut self, source: &mut S) -> io::Result<(Token, bool)> {
        let token = Token(self.next_token);
        self.next_token += 1;
        let completion = match &mut self.driver {
            Driver::Readiness { poll, .. } => {
                poll.registry()
                    .register(source, token, Interest::READABLE | Interest::WRITABLE)?;
                false
            }
            Driver::Uring(uring) => uring.register_stream(token.0, source)?,
        };
        self.parked.insert(token, Parked::default());
        Ok((token, completion))
    }

    /// Copy what a completion-read stream has received into `buf`.
    ///
    /// `Some(Ok(n))`, `n > 0`: bytes read. `Some(Ok(0))` / `Some(Err)`: end of
    /// stream or its error, once every byte before it was read. `None`:
    /// nothing yet. With `arm`, a receive is armed if none is, and the caller
    /// parks for [`Direction::Read`]. `None` too for a stream read by readiness.
    pub fn recv(&mut self, token: Token, buf: &mut [u8], arm: bool) -> Option<io::Result<usize>> {
        match &mut self.driver {
            Driver::Readiness { .. } => None,
            Driver::Uring(uring) => uring.recv(token.0, buf, arm),
        }
    }

    /// Whether the kernel holds a receive for `token`. While it does, the
    /// socket must not be read directly: bytes could come out of order.
    pub fn recv_busy(&self, token: Token) -> bool {
        match &self.driver {
            Driver::Readiness { .. } => false,
            Driver::Uring(uring) => uring.recv_busy(token.0),
        }
    }

    /// Hand the oldest received bytes of `token` to `f`, which returns how many
    /// it took (`splice` puts them in its pipe). `None` when nothing is queued.
    pub fn drain_queued(&mut self, token: Token, f: &mut dyn FnMut(&[u8]) -> io::Result<usize>) -> Option<io::Result<usize>> {
        match &mut self.driver {
            Driver::Readiness { .. } => None,
            Driver::Uring(uring) => uring.drain_queued(token.0, f),
        }
    }

    /// Stop receiving on `token` so its socket can be read directly. Call once
    /// [`drain_queued`](Self::drain_queued) finds nothing. The next
    /// [`recv`](Self::recv) with `arm` resumes.
    pub fn recv_pause(&mut self, token: Token) -> RecvPause {
        match &mut self.driver {
            Driver::Readiness { .. } => RecvPause::Paused,
            Driver::Uring(uring) => uring.recv_pause(token.0),
        }
    }

    /// Queue `parts` to send on a completion stream (see
    /// [`register_stream`](Self::register_stream)), up to a per-connection
    /// limit. They go out with the shard's next wait. `Some(Ok(n))`: `n` bytes
    /// taken. `Some(Err)` of kind `WouldBlock`: the queue is full, park for
    /// [`Direction::Write`]. `Some(Err)` otherwise: an earlier send failed.
    /// `None`: not a completion stream, write the socket directly.
    pub fn send(&mut self, token: Token, parts: &[io::IoSlice<'_>]) -> Option<io::Result<usize>> {
        match &mut self.driver {
            Driver::Readiness { .. } => None,
            Driver::Uring(uring) => uring.send(token.0, parts),
        }
    }

    /// Whether everything sent on `token` has left: `Some(Ok)` yes (always,
    /// for a stream that is not a completion stream), `Some(Err)` a send
    /// failed, `None` not yet (park for [`Direction::Write`]). The socket may
    /// be written directly only once this says yes.
    pub fn send_flushed(&self, token: Token) -> Option<io::Result<()>> {
        match &self.driver {
            Driver::Readiness { .. } => Some(Ok(())),
            Driver::Uring(uring) => uring.send_flushed(token.0),
        }
    }

    /// Shut `token`'s socket down once its queued sends are done. `false`
    /// when nothing is queued: shut it down now.
    pub fn shutdown_after_send(&mut self, token: Token, how: std::net::Shutdown) -> bool {
        match &mut self.driver {
            Driver::Readiness { .. } => false,
            Driver::Uring(uring) => uring.shutdown_after_send(token.0, how),
        }
    }

    /// Ask once for read readiness on a paused completion-read stream, before
    /// parking for [`Direction::Read`]. A no-op on the readiness driver, which
    /// always reports it.
    pub fn arm_readable(&mut self, token: Token) -> io::Result<()> {
        match &mut self.driver {
            Driver::Readiness { .. } => Ok(()),
            Driver::Uring(uring) => uring.arm_readable(token.0),
        }
    }

    /// Re-arm an already-registered source's interest.
    ///
    /// Both drivers are edge-triggered: a readiness edge is delivered once and never
    /// repeated. If it is consumed while no waker is parked (a busy shard polling
    /// the reactor between a socket's read attempts, or the connect→read handoff),
    /// the waiter would sleep on an edge that will never come again. Re-registering
    /// re-evaluates the fd (`EPOLL_CTL_MOD`, or a one-shot io_uring poll) and
    /// re-delivers current readiness as a fresh edge, so a `park` that follows a
    /// lost edge still gets woken.
    pub fn reregister<S: IoSource + ?Sized>(
        &mut self,
        source: &mut S,
        token: Token,
    ) -> io::Result<()> {
        match &mut self.driver {
            Driver::Readiness { poll, .. } => {
                poll.registry()
                    .reregister(source, token, Interest::READABLE | Interest::WRITABLE)
            }
            Driver::Uring(uring) => uring.reregister(token.0, source),
        }
    }

    /// Drop a source's registration and any wakers parked on it.
    ///
    /// The token is not recycled — `next_token` only moves forward, so a stale
    /// event can never be delivered to a later source that reused the number.
    pub fn deregister<S: IoSource + ?Sized>(
        &mut self,
        source: &mut S,
        token: Token,
    ) -> io::Result<()> {
        self.parked.remove(&token);
        match &mut self.driver {
            Driver::Readiness { poll, .. } => poll.registry().deregister(source),
            Driver::Uring(uring) => uring.deregister(token.0),
        }
    }
    /// Park `waker` until `token` is ready in `direction`.
    ///
    /// Replacing an existing waker is correct and expected: only the most recent
    /// poll of a given direction matters, and `Waker::will_wake` lets callers
    /// skip the store when nothing changed.
    pub fn park(&mut self, token: Token, direction: Direction, waker: Waker) {
        let slot = self.parked.entry(token).or_default();
        let (target, ready) = match direction {
            Direction::Read => (&mut slot.read, &mut slot.read_ready),
            Direction::Write => (&mut slot.write, &mut slot.write_ready),
        };
        // A readiness edge already fired while nothing was parked here. Edge-triggered
        // epoll won't re-deliver it, so consume the remembered edge and wake now: the
        // task re-polls and retries its syscall (a stale flag just costs one retry).
        if *ready {
            *ready = false;
            *target = None;
            waker.wake();
            return;
        }
        match target {
            Some(existing) if existing.will_wake(&waker) => {}
            _ => *target = Some(waker),
        }
    }

    /// The caller just drained `token`'s receive queue (a read returned fewer
    /// bytes than it asked for, so the kernel had no more). Returns the
    /// readable-edge count to pass to [`readable_since`](Self::readable_since)
    /// before the next read: if nothing arrived since, the reader can park
    /// without first paying for a `recv` that returns `EAGAIN`.
    ///
    /// A remembered edge (`read_ready`) is dropped too: it announced data the
    /// drain has just consumed. Data arriving after the drain raises a fresh
    /// edge — epoll and kqueue are edge-triggered on new arrivals — which bumps
    /// the count and wakes or is remembered as usual.
    pub fn drained(&mut self, token: Token) -> u32 {
        match self.parked.get_mut(&token) {
            Some(slot) => {
                slot.read_ready = false;
                slot.read_edges
            }
            None => 0,
        }
    }

    /// Whether a read on `token` may find something since [`drained`](Self::drained)
    /// returned `seen`: a new readable edge arrived, or the read side is closed
    /// (end of stream and errors stay readable — they are never "drained").
    pub fn readable_since(&self, token: Token, seen: u32) -> bool {
        self.parked
            .get(&token)
            .map_or(true, |slot| slot.read_closed || slot.read_edges != seen)
    }

    /// Number of sources currently registered — the executor uses this to tell
    /// "waiting for I/O" apart from "nothing can ever wake us".
    pub fn source_count(&self) -> usize {
        self.parked.len()
    }

    /// Wait for readiness (until `timeout`, or indefinitely if `None`) and wake
    /// every task whose source became ready.
    ///
    /// A `WouldBlock`/`Interrupted` return from the OS is normal (a signal, or a
    /// spurious wakeup) and is reported as success with nothing woken.
    pub fn poll(&mut self, timeout: Option<Duration>) -> io::Result<usize> {
        self.poll_then(timeout, || {})
    }

    /// [`poll`](Self::poll), running `woke` after the wait returns and before
    /// any task is woken. The executor clears its "parked" flag there: a wake
    /// sent while the flag is still up is taken for a cross-thread wake and
    /// costs an unpark syscall, though this thread is already awake to see it.
    pub fn poll_then(&mut self, timeout: Option<Duration>, woke: impl FnOnce()) -> io::Result<usize> {
        let parked = &mut self.parked;
        let mut woken = 0;
        match &mut self.driver {
            Driver::Readiness { poll, events } => {
                let waited = poll.poll(events, timeout);
                woke();
                match waited {
                    Ok(()) => {}
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => return Ok(0),
                    Err(e) => return Err(e),
                }
                for event in events.iter() {
                    woken += dispatch(parked, Ready::from_mio(event));
                }
            }
            Driver::Uring(uring) => {
                uring.wait(timeout, woke, |ready| woken += dispatch(parked, ready))?;
            }
        }
        Ok(woken)
    }
}

/// Hand one readiness report to the wakers parked on its source; returns how
/// many were woken.
fn dispatch(parked: &mut ParkedMap, event: Ready) -> usize {
    if event.token == UNPARK_TOKEN {
        return 0; // the cross-thread unparker; the queue drain handles it
    }
    let Some(slot) = parked.get_mut(&event.token) else {
        return 0; // source deregistered between poll and dispatch
    };
    let mut woken = 0;
    // An error/HUP wakes both halves so the task observes the failure on
    // whichever side it happens to be waiting.
    let failed = event.error || event.read_closed || event.write_closed;
    if event.error || event.read_closed {
        slot.read_closed = true;
    }
    if event.readable || failed {
        // Counted even when a waker takes the edge: a stale waker (left by
        // a cancelled read) must not hide new data from a drained reader.
        slot.read_edges = slot.read_edges.wrapping_add(1);
        match slot.read.take() {
            Some(w) => {
                w.wake();
                woken += 1;
            }
            // No waiter yet — remember the edge so the next `park` honours it
            // instead of sleeping on an edge that will never be re-delivered.
            None => slot.read_ready = true,
        }
    }
    if event.writable || failed {
        match slot.write.take() {
            Some(w) => {
                w.wake();
                woken += 1;
            }
            None => slot.write_ready = true,
        }
    }
    woken
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    /// Counts how many times it was woken.
    fn counting_waker(hits: Arc<AtomicUsize>) -> Waker {
        use std::task::{RawWaker, RawWakerVTable};

        unsafe fn clone(ptr: *const ()) -> RawWaker {
            // SAFETY: `ptr` is a live `Arc<AtomicUsize>` pointer from `into_raw`.
            unsafe { Arc::increment_strong_count(ptr as *const AtomicUsize) };
            RawWaker::new(ptr, &VT)
        }
        unsafe fn wake(ptr: *const ()) {
            // SAFETY: as above; consumes the reference this waker owned.
            let hits = unsafe { Arc::from_raw(ptr as *const AtomicUsize) };
            hits.fetch_add(1, Ordering::SeqCst);
        }
        unsafe fn wake_by_ref(ptr: *const ()) {
            // SAFETY: as above; borrowed, so the count is left untouched.
            let hits = unsafe { &*(ptr as *const AtomicUsize) };
            hits.fetch_add(1, Ordering::SeqCst);
        }
        unsafe fn drop_it(ptr: *const ()) {
            // SAFETY: as above; releases this waker's reference.
            drop(unsafe { Arc::from_raw(ptr as *const AtomicUsize) });
        }
        static VT: RawWakerVTable = RawWakerVTable::new(clone, wake, wake_by_ref, drop_it);

        let ptr = Arc::into_raw(hits) as *const ();
        // SAFETY: `ptr` is a fresh `Arc<AtomicUsize>` leak matching VT above.
        unsafe { Waker::from_raw(RawWaker::new(ptr, &VT)) }
    }

    /// One reactor per driver this host can run. A run that asked for
    /// io_uring (`KW_SERVER_IO_BACKEND=uring`, as CI's io_uring job does) fails
    /// when it cannot run, instead of passing on `epoll` alone.
    fn reactors() -> Vec<Reactor> {
        let mut all = vec![Reactor::with_backend(IoBackend::Readiness, 64).unwrap()];
        let uring = Reactor::with_backend(IoBackend::Uring, 64).unwrap();
        if uring.driver().running == IoBackend::Uring {
            all.push(uring);
        } else if requested_io_backend() == IoBackend::Uring {
            panic!("io_uring was requested but cannot run: {:?}", uring.driver().fallback);
        }
        all
    }

    /// A connected pair: a blocking client and a registered non-blocking server end.
    fn pair(reactor: &mut Reactor) -> (std::net::TcpStream, mio::net::TcpStream, Token) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        server.set_nonblocking(true).unwrap();
        let mut server = mio::net::TcpStream::from_std(server);
        let token = reactor.register(&mut server).unwrap();
        (client, server, token)
    }

    /// Poll until `hits` reaches `want` or two seconds pass.
    fn poll_until(reactor: &mut Reactor, hits: &AtomicUsize, want: usize) {
        for _ in 0..200 {
            if hits.load(Ordering::SeqCst) >= want {
                return;
            }
            reactor.poll(Some(Duration::from_millis(10))).unwrap();
        }
    }

    fn name(reactor: &Reactor) -> IoBackend {
        reactor.driver().running
    }

    #[test]
    fn tokens_start_after_the_unparker_and_never_repeat() {
        for mut reactor in reactors() {
        let mut a = mio::net::TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let mut b = mio::net::TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let ta = reactor.register(&mut a).unwrap();
        let tb = reactor.register(&mut b).unwrap();
        assert_ne!(ta, UNPARK_TOKEN);
        assert_ne!(ta, tb);

        // Deregistering must not recycle the token — a stale event would then be
        // delivered to whichever source got the number next.
        reactor.deregister(&mut a, ta).unwrap();
        let mut c = mio::net::TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        assert_ne!(reactor.register(&mut c).unwrap(), ta);
        }
    }

    #[test]
    fn re_parking_keeps_one_waker_and_the_newest_wins() {
        let mut reactor = Reactor::new().unwrap();
        let token = Token(1);
        let first = Arc::new(AtomicUsize::new(0));
        let second = Arc::new(AtomicUsize::new(0));

        // Same waker twice → the stored one is left in place (the `will_wake`
        // fast path), and only ever one waker is held per direction.
        let waker = counting_waker(Arc::clone(&first));
        reactor.park(token, Direction::Read, waker.clone());
        reactor.park(token, Direction::Read, waker.clone());
        assert!(reactor.parked[&token]
            .read
            .as_ref()
            .unwrap()
            .will_wake(&waker));

        // A different waker replaces it: the task re-polled, and only the most
        // recent poll's waker may be woken.
        reactor.park(token, Direction::Read, counting_waker(Arc::clone(&second)));
        reactor
            .parked
            .get_mut(&token)
            .unwrap()
            .read
            .take()
            .unwrap()
            .wake();
        assert_eq!(
            first.load(Ordering::SeqCst),
            0,
            "the stale waker must not fire"
        );
        assert_eq!(second.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn read_and_write_wakers_are_tracked_separately() {
        let mut reactor = Reactor::new().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let token = Token(1);
        reactor.park(token, Direction::Read, counting_waker(Arc::clone(&hits)));
        reactor.park(token, Direction::Write, counting_waker(Arc::clone(&hits)));
        let slot = &reactor.parked[&token];
        assert!(slot.read.is_some() && slot.write.is_some());
    }

    #[test]
    fn readable_source_wakes_its_parked_task() {
        use std::io::Write;

        for mut reactor in reactors() {
            let (mut client, _server, token) = pair(&mut reactor);
            let hits = Arc::new(AtomicUsize::new(0));
            reactor.park(token, Direction::Read, counting_waker(Arc::clone(&hits)));

            client.write_all(b"ping").unwrap();
            poll_until(&mut reactor, &hits, 1);
            assert_eq!(hits.load(Ordering::SeqCst), 1, "{}: incoming data must wake the reader", name(&reactor));
        }
    }

    #[test]
    fn readiness_keeps_coming_after_the_first_edge() {
        // io_uring's poll is multishot: one arm must report every later arrival,
        // as epoll's edge-triggered registration does.
        use std::io::{Read, Write};

        for mut reactor in reactors() {
            let (mut client, mut server, token) = pair(&mut reactor);
            for round in 1..=3 {
                let hits = Arc::new(AtomicUsize::new(0));
                reactor.park(token, Direction::Read, counting_waker(Arc::clone(&hits)));
                client.write_all(b"ping").unwrap();
                poll_until(&mut reactor, &hits, 1);
                assert_eq!(hits.load(Ordering::SeqCst), 1, "{}: round {round}", name(&reactor));
                let mut buf = [0u8; 16];
                while server.read(&mut buf).is_ok() {}
                reactor.drained(token);
            }
        }
    }

    #[test]
    fn a_closed_peer_closes_the_read_side() {
        for mut reactor in reactors() {
            let (client, _server, token) = pair(&mut reactor);
            let hits = Arc::new(AtomicUsize::new(0));
            reactor.park(token, Direction::Read, counting_waker(Arc::clone(&hits)));
            drop(client);
            poll_until(&mut reactor, &hits, 1);
            assert_eq!(hits.load(Ordering::SeqCst), 1, "{}", name(&reactor));
            assert!(reactor.parked[&token].read_closed, "{}: end of stream is sticky", name(&reactor));
        }
    }

    #[test]
    fn reregister_delivers_current_readiness_again() {
        for mut reactor in reactors() {
            let (_client, mut server, token) = pair(&mut reactor);
            // The registration's writable edge, consumed with no waiter parked.
            let first = Arc::new(AtomicUsize::new(0));
            reactor.park(token, Direction::Write, counting_waker(Arc::clone(&first)));
            poll_until(&mut reactor, &first, 1);
            assert_eq!(first.load(Ordering::SeqCst), 1, "{}: initial edge", name(&reactor));

            // No new edge: a parked writer sleeps...
            let second = Arc::new(AtomicUsize::new(0));
            reactor.park(token, Direction::Write, counting_waker(Arc::clone(&second)));
            reactor.poll(Some(Duration::from_millis(20))).unwrap();
            assert_eq!(second.load(Ordering::SeqCst), 0, "{}: no edge, no wake", name(&reactor));
            // ...until reregister reports the socket's state afresh.
            reactor.reregister(&mut server, token).unwrap();
            poll_until(&mut reactor, &second, 1);
            assert_eq!(second.load(Ordering::SeqCst), 1, "{}: re-delivered", name(&reactor));
        }
    }

    #[test]
    fn a_deregistered_socket_closes_at_once() {
        // The io_uring poll holds a reference to the socket: if deregistering
        // left it armed (POLL_REMOVE refuses a poll that just fired), closing
        // the fd would not close the socket and the port would stay bound.
        for mut reactor in reactors() {
            for settle in [false, true] {
                let mut socket = mio::net::UdpSocket::bind("127.0.0.1:0".parse().unwrap()).unwrap();
                let addr = socket.local_addr().unwrap();
                let token = reactor.register(&mut socket).unwrap();
                if settle {
                    reactor.poll(Some(Duration::from_millis(5))).unwrap();
                }
                reactor.deregister(&mut socket, token).unwrap();
                drop(socket);
                assert!(
                    std::net::UdpSocket::bind(addr).is_ok(),
                    "{}: the port outlived the socket (settled: {settle})",
                    name(&reactor)
                );
            }
        }
    }

    #[test]
    fn the_unparker_interrupts_an_unbounded_wait() {
        for mut reactor in reactors() {
            let unparker = reactor.unparker().unwrap();
            for _ in 0..3 {
                let started = std::time::Instant::now();
                std::thread::scope(|s| {
                    s.spawn(|| {
                        std::thread::sleep(Duration::from_millis(20));
                        unparker.wake().unwrap();
                    });
                    // `None` would hang the test on a lost wake; ten seconds
                    // stands in for "forever" and fails loudly instead.
                    while started.elapsed() < Duration::from_millis(20) {
                        reactor.poll(Some(Duration::from_secs(10))).unwrap();
                    }
                });
                assert!(started.elapsed() < Duration::from_secs(5), "{}: the wake was lost", name(&reactor));
            }
        }
    }

    #[test]
    fn a_driver_that_cannot_run_falls_back_and_says_why() {
        let iocp = Reactor::with_backend(IoBackend::Iocp, 64).unwrap();
        assert_eq!(iocp.driver().running, IoBackend::Readiness);
        assert_eq!(iocp.driver().requested, IoBackend::Iocp);
        assert!(iocp.driver().fallback.as_deref().unwrap().contains("IOCP"));

        let auto = Reactor::with_backend(IoBackend::Auto, 64).unwrap();
        assert_eq!(auto.driver().running, IoBackend::Readiness);
        assert_eq!(auto.driver().fallback, None, "auto choosing readiness is not a fallback");

        let uring = Reactor::with_backend(IoBackend::Uring, 64).unwrap();
        match uring.driver().running {
            IoBackend::Uring => assert_eq!(uring.driver().fallback, None),
            _ => assert!(uring.driver().fallback.is_some(), "a fallback always carries its reason"),
        }
    }

    #[test]
    fn poll_with_no_sources_times_out_cleanly() {
        for mut reactor in reactors() {
            assert_eq!(reactor.poll(Some(Duration::from_millis(1))).unwrap(), 0);
            assert_eq!(reactor.poll(Some(Duration::ZERO)).unwrap(), 0);
        }
    }

    #[test]
    fn events_for_an_unknown_token_are_ignored() {
        // Deregistered mid-flight: dispatch must skip it, not panic.
        for mut reactor in reactors() {
            let mut listener = mio::net::TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
            let token = reactor.register(&mut listener).unwrap();
            reactor.deregister(&mut listener, token).unwrap();
            assert_eq!(reactor.source_count(), 0);
            assert_eq!(reactor.poll(Some(Duration::from_millis(1))).unwrap(), 0);
        }
    }
}
