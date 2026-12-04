//! The io_uring driver (KEP-0014).
//!
//! **Readiness (phase 1).** Every registered fd gets one multishot `POLL_ADD`,
//! which posts a completion each time the socket's wait queue is woken. That
//! gives the same edge-triggered readiness `epoll` gives, and the
//! [`Reactor`](crate::Reactor) dispatches it through the same code. New polls
//! and cancellations queue in the submission ring and go to the kernel in the
//! same `io_uring_enter` that waits for completions. Registering a connection
//! therefore costs no syscall of its own; under `epoll` it costs an
//! `epoll_ctl`.
//!
//! **Receives (phase 2).** A TCP stream registered with
//! [`register_stream`](UringDriver::register_stream) is not read with `recv`.
//! A read that finds nothing received arms one `RECV` with buffer select and
//! parks. The submission goes to the kernel in the `io_uring_enter` the shard
//! waits in anyway. The kernel copies the next arrival into a buffer from this
//! shard's provided-buffer ring and posts it as a completion. The read then
//! copies from that buffer and hands it back to the ring. The `recv` syscall
//! per request is gone. The stream's standing poll asks only for `POLLOUT`, so
//! data arrival does not also post a poll completion.
//!
//! Each receive is single-shot, so a connection holds at most one filled
//! buffer, and only between its completion and the read it wakes. A
//! connection that does not read takes none: what it has not read stays in
//! the kernel's socket buffer, under TCP flow control as with `epoll`. A
//! multishot receive was tried first. It kept receiving for dozens of buffers
//! after being cancelled, so a body meant for `splice` came through user space
//! instead. If the ring runs dry (`ENOBUFS`), the receive ends, and it is armed
//! again as buffers come back. Large reads skip all this (see `rt-net`): with
//! nothing queued and no receive armed, they read the socket directly, into
//! the caller's buffer, which copies once instead of twice.
//!
//! **Sends (phase 2).** A write to such a stream is copied into a buffer the
//! driver owns and returns at once. The writes a connection makes before the
//! shard next waits go out as one `SEND`, in the `io_uring_enter` the shard
//! waits in. The `writev` syscall per response is gone too, so a keep-alive
//! request costs no syscall of its own. While a send is in the kernel, later
//! writes collect behind it and go out when it completes, so order holds. A
//! connection may have `send_budget` bytes queued
//! ([`UringConfig`](crate::UringConfig)); past that, writers wait.
//! A send error is sticky: the next write or flush reports it. Large writes
//! with nothing queued go to the socket directly (one copy, no buffer), and so
//! does everything else that writes the socket itself (`sendfile`, a write
//! larger than the limit), but only once the queue has drained. A stream
//! dropped with bytes still queued hands them to the driver, which keeps a
//! duplicate of its fd until they are sent (at most [`ORPHAN_GRACE`]), the way
//! the kernel keeps sending what a closed socket left in its buffer.
//!
//! **What the kernel may touch.** Polls and cancellations name only an fd and a
//! number. Receives write into ring buffers and sends read from the driver's
//! own buffers, never a caller's memory, so dropping a future cannot leave the
//! kernel using freed memory. A send buffer lives until its completion.
//! The ring's memory is freed only once it is unregistered and no receive is
//! in flight. If that cannot be confirmed, it is leaked rather than freed.
//!
//! The ring is set up `SINGLE_ISSUER | DEFER_TASKRUN | COOP_TASKRUN |
//! TASKRUN_FLAG`: one ring per shard, used only by that shard's thread.
//! Completion work runs only when the shard enters the kernel to wait.
//! `TASKRUN_FLAG` tells a non-blocking poll whether any such work is pending,
//! so a busy shard that finds nothing queued skips the syscall altogether.

use std::alloc::{alloc, alloc_zeroed, dealloc, Layout};
use std::collections::{HashMap, VecDeque};
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::ptr::NonNull;
use std::sync::Arc;
use std::time::Duration;

use io_uring::types::BufRingEntry;
use io_uring::{cqueue, opcode, squeue, types, IoUring, Probe};

use super::IoSource;
use crate::fasthash::BuildIdHasher;
use crate::reactor::{Ready, RecvPause};

/// `user_data` = kind in the top three bits, token below.
const KIND_SHIFT: u32 = 61;
const TOKEN_MASK: u64 = (1 << KIND_SHIFT) - 1;
/// The source's standing multishot poll.
const MULTI: u64 = 0;
/// A one-shot poll: `reregister`, or a stream asking for read readiness.
const ONESHOT: u64 = 1 << KIND_SHIFT;
/// Our own bookkeeping operations (cancellations): their completions carry
/// nothing to dispatch.
const INTERNAL: u64 = 2 << KIND_SHIFT;
/// A stream's receive.
const RECV: u64 = 3 << KIND_SHIFT;
/// A stream's send.
const SEND: u64 = 4 << KIND_SHIFT;

/// What a plain source is polled for: the readiness `mio` registers
/// (`READABLE | WRITABLE`). `POLLERR`/`POLLHUP` are always reported.
const INTEREST: u32 = (libc::POLLIN | libc::POLLOUT | libc::POLLRDHUP) as u32;
/// What a stream with completion receives is polled for: its reads come from
/// the receive, so only room to write is asked for.
const STREAM_INTEREST: u32 = libc::POLLOUT as u32;
/// A stream's one-shot read readiness (for `splice`, which reads the socket
/// itself once its receive is paused).
const READ_INTEREST: u32 = (libc::POLLIN | libc::POLLRDHUP) as u32;

/// Failed arms in a row after which the driver stops re-arming a source and
/// reports it failed. Its tasks then retry their syscalls and see the real error.
const MAX_ARM_FAILURES: u8 = 3;

/// The provided-buffer group every receive selects from.
const BGID: u16 = 0;
/// A send buffer larger than this is not kept for reuse.
const SEND_BUFFER_KEEP: usize = 64 * 1024;
/// How long bytes a dropped stream left queued may take to go out before they
/// are given up (a peer that stopped reading).
pub(crate) const ORPHAN_GRACE: Duration = Duration::from_secs(10);

/// One registered fd.
struct Armed {
    fd: RawFd,
    /// What its standing poll asks for.
    interest: u32,
    /// Consecutive polls that ended with an error; reset by any good one.
    failures: u8,
    /// Set for a stream whose reads come from completion receives.
    recv: Option<Box<Recv>>,
    /// Set for a stream whose writes go out as completion sends.
    send: Option<Box<Sending>>,
}

/// A stream's send side.
#[derive(Default)]
struct Sending {
    /// The buffer handed to the kernel; its bytes from `sent` on are still to
    /// go. Never touched while `armed`: the kernel reads it.
    in_flight: Option<Vec<u8>>,
    sent: usize,
    /// A `SEND` for `in_flight` is in the kernel.
    armed: bool,
    /// Written since, waiting for `in_flight` to finish.
    pending: Vec<u8>,
    /// An emptied buffer kept for the next batch.
    spare: Vec<u8>,
    /// The first send error (an errno). Every later write and flush reports it.
    error: Option<i32>,
    /// A `shutdown` asked for while bytes were queued: done once they are sent.
    shutdown_after: Option<std::net::Shutdown>,
}

impl Sending {
    fn queued(&self) -> usize {
        self.in_flight.as_ref().map_or(0, |b| b.len() - self.sent) + self.pending.len()
    }

    fn idle(&self) -> bool {
        self.in_flight.is_none() && self.pending.is_empty()
    }

    /// Apply a send's completion: `res` bytes sent, or its error.
    fn completed(&mut self, res: i32) {
        self.armed = false;
        if res > 0 {
            self.sent += res as usize;
            if self.in_flight.as_ref().is_some_and(|b| self.sent >= b.len()) {
                if let Some(mut buf) = self.in_flight.take() {
                    buf.clear();
                    if buf.capacity() <= SEND_BUFFER_KEEP && self.spare.capacity() == 0 {
                        self.spare = buf;
                    }
                }
            }
        } else {
            // A send that moved nothing: the peer is gone.
            self.error.get_or_insert(if res == 0 { libc::EPIPE } else { -res });
            self.in_flight = None;
            self.pending = Vec::new();
        }
    }

    /// Write what is queued straight to the socket, without waiting, as far
    /// as its send buffer takes it. Only when no send is in the kernel.
    fn write_direct(&mut self, fd: RawFd) {
        debug_assert!(!self.armed);
        loop {
            let (ptr, len) = match self.in_flight.as_ref() {
                Some(buf) => (buf[self.sent..].as_ptr(), buf.len() - self.sent),
                None if !self.pending.is_empty() => {
                    let next = std::mem::take(&mut self.spare);
                    self.in_flight = Some(std::mem::replace(&mut self.pending, next));
                    self.sent = 0;
                    continue;
                }
                None => return,
            };
            // SAFETY: `ptr` is `len` readable bytes of a buffer we own; the
            // kernel holds no send on it (`!armed`).
            let n = unsafe { libc::send(fd, ptr.cast(), len, libc::MSG_NOSIGNAL | libc::MSG_DONTWAIT) };
            if n > 0 {
                self.completed(n as i32);
                continue;
            }
            let e = io::Error::last_os_error();
            match e.raw_os_error() {
                Some(libc::EINTR) => {}
                Some(libc::EAGAIN) => return,
                Some(code) => {
                    self.completed(-code);
                    return;
                }
                None => return,
            }
        }
    }
}

/// The send side of a stream that was dropped with bytes still queued.
struct Orphan {
    /// A duplicate of the stream's fd, so the socket outlives its `close`
    /// until the bytes are sent. `None` if `dup` failed: then only the send
    /// already in the kernel finishes.
    fd: Option<OwnedFd>,
    send: Box<Sending>,
    since: std::time::Instant,
}

/// The fd and send side of `token`, registered or orphaned.
fn sending<'a>(
    sources: &'a mut HashMap<usize, Armed, BuildIdHasher>,
    orphans: &'a mut HashMap<usize, Orphan, BuildIdHasher>,
    token: usize,
) -> Option<(Option<RawFd>, &'a mut Sending)> {
    if let Some(armed) = sources.get_mut(&token) {
        let fd = armed.fd;
        return armed.send.as_deref_mut().map(|s| (Some(fd), s));
    }
    orphans.get_mut(&token).map(|o| (o.fd.as_ref().map(AsRawFd::as_raw_fd), &mut *o.send))
}

/// A stream's receive side.
#[derive(Default)]
struct Recv {
    /// Filled buffers, oldest first (at most one, in practice).
    queue: VecDeque<Chunk>,
    state: RecvState,
    /// The end of the stream once received: 0 for EOF, else the errno. Sticky,
    /// and reported only once the queue is empty.
    end: Option<i32>,
    /// The ring ran dry and ended the receive; armed again when buffers return.
    starved: bool,
    /// The last arrival filled what it was read into (a whole ring buffer, or
    /// the caller's buffer on a direct read): more is likely waiting in the
    /// socket. The next read with nothing queued then reads the socket
    /// directly instead of arming a receive and waiting a shard round for it.
    hot: bool,
}

#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
enum RecvState {
    /// No receive in the kernel: reads go to the socket, or arm one.
    #[default]
    Idle,
    Armed,
    /// Cancelled (a pause), its completion not yet seen. Never armed again
    /// before that completion: two receives on one socket could interleave
    /// its bytes.
    Cancelling,
}

/// The unread part of one filled ring buffer.
struct Chunk {
    bid: u16,
    start: u32,
    end: u32,
}

/// The per-shard io_uring driver.
pub(crate) struct UringDriver {
    ring: IoUring,
    sources: HashMap<usize, Armed, BuildIdHasher>,
    /// Multishot polls the kernel ended (a completion without `F_MORE`, e.g.
    /// after the completion queue overflowed) for sources still registered:
    /// armed again once the completion pass is done. Arming reports current
    /// readiness, so no edge is lost in between.
    rearm: Vec<usize>,
    /// Streams whose receive ended with `ENOBUFS`, to arm again when buffers return.
    starved: Vec<usize>,
    /// The receive buffers; `None` when the kernel refused them, and then
    /// streams are read by readiness, as in phase 1.
    bufs: Option<BufRing>,
    /// Receives the kernel holds (armed, or cancelled and not yet finished).
    recvs_in_flight: usize,
    /// Streams with bytes to send and no send in the kernel: their `SEND`
    /// goes in just before the next wait, so a tick's writes go as one.
    to_send: Vec<usize>,
    /// Sends the kernel holds.
    sends_in_flight: usize,
    /// Bytes one connection may have queued to send before writers wait.
    send_budget: usize,
    tuning: crate::UringConfig,
    /// Dropped streams whose queued bytes are still going out.
    orphans: HashMap<usize, Orphan, BuildIdHasher>,
    /// Completions taken off the queue outside [`wait`](Self::wait) (by a
    /// deregistration), handled first by the next wait.
    backlog: Vec<(u64, i32, u32)>,
    /// When orphans were last checked against [`ORPHAN_GRACE`].
    orphans_checked: Option<std::time::Instant>,
    unparker: Arc<EventFd>,
}

impl UringDriver {
    /// Set up a ring of `entries` submissions and probe what the driver
    /// needs. `Err` carries the reason the shard falls back to `epoll`.
    pub(crate) fn new(entries: u32, unpark_token: usize) -> Result<Self, String> {
        let tuning = crate::uring_config();
        let ring = IoUring::builder()
            .setup_single_issuer()
            .setup_defer_taskrun()
            .setup_coop_taskrun()
            .setup_taskrun_flag()
            // Room for a burst of wake-ups across many connections. An overflow
            // is not fatal: the kernel ends the affected multishot operations,
            // and they are armed again.
            .setup_cqsize(entries.saturating_mul(4))
            .build(entries)
            .map_err(|e| setup_failure(&e))?;

        let mut probe = Probe::new();
        ring.submitter()
            .register_probe(&mut probe)
            .map_err(|e| format!("IORING_REGISTER_PROBE failed: {e}"))?;
        for (code, name) in [
            (opcode::PollAdd::CODE, "POLL_ADD"),
            (opcode::AsyncCancel::CODE, "ASYNC_CANCEL"),
        ] {
            if !probe.is_supported(code) {
                return Err(format!("the kernel's io_uring has no {name}"));
            }
        }
        // Completion receives are an addition: without them streams are read
        // by readiness, which is still correct. Buffer rings need 5.19, so
        // well within the 6.1 that DEFER_TASKRUN already requires.
        let bufs = if probe.is_supported(opcode::Recv::CODE) {
            BufRing::new(&ring, tuning.recv_buffers, tuning.recv_buffer_size).ok()
        } else {
            None
        };

        let unparker = Arc::new(EventFd::new().map_err(|e| format!("eventfd: {e}"))?);
        let mut driver = Self {
            ring,
            sources: HashMap::default(),
            rearm: Vec::new(),
            starved: Vec::new(),
            bufs,
            recvs_in_flight: 0,
            to_send: Vec::new(),
            sends_in_flight: 0,
            send_budget: tuning.send_budget,
            tuning,
            orphans: HashMap::default(),
            orphans_checked: None,
            backlog: Vec::new(),
            unparker,
        };
        // The unparker is a source like any other, but the reactor never
        // dispatches its token to a task.
        let fd = driver.unparker.0.as_raw_fd();
        driver
            .register_fd(unpark_token, fd, INTEREST, false)
            .map_err(|e| format!("arming the unparker: {e}"))?;
        Ok(driver)
    }

    /// The tuning this ring was built with.
    pub(crate) fn tuning(&self) -> crate::UringConfig {
        self.tuning
    }

    /// Whether streams get completion receives and sends on this ring.
    pub(crate) fn completion_io(&self) -> bool {
        self.bufs.is_some()
    }

    /// The eventfd that interrupts this ring's wait from another thread.
    pub(crate) fn unparker(&self) -> Arc<EventFd> {
        Arc::clone(&self.unparker)
    }

    pub(crate) fn register<S: IoSource + ?Sized>(&mut self, token: usize, source: &S) -> io::Result<()> {
        self.register_fd(token, source.as_raw_fd(), INTEREST, false)
    }

    /// Register a TCP stream. Returns whether it does completion I/O: reads
    /// from [`recv`](Self::recv), writes through [`send`](Self::send).
    pub(crate) fn register_stream<S: IoSource + ?Sized>(&mut self, token: usize, source: &S) -> io::Result<bool> {
        let completion = self.bufs.is_some();
        let interest = if completion { STREAM_INTEREST } else { INTEREST };
        self.register_fd(token, source.as_raw_fd(), interest, completion)?;
        Ok(completion)
    }

    fn register_fd(&mut self, token: usize, fd: RawFd, interest: u32, completion: bool) -> io::Result<()> {
        self.arm(token, fd, MULTI, interest)?;
        let recv = completion.then(Box::default);
        let send = completion.then(Box::default);
        self.sources.insert(token, Armed { fd, interest, failures: 0, recv, send });
        Ok(())
    }

    /// Report `token`'s current readiness once more: the counterpart of
    /// `epoll_ctl(MOD)`, which re-delivers it as a fresh edge.
    pub(crate) fn reregister<S: IoSource + ?Sized>(&mut self, token: usize, source: &S) -> io::Result<()> {
        let interest = self.sources.get(&token).map_or(INTEREST, |a| a.interest);
        self.arm(token, source.as_raw_fd(), ONESHOT, interest)
    }

    /// Stop polling `token` (and receiving on it), before this returns.
    ///
    /// An armed poll holds a reference to the socket. If the removal only
    /// queued, the caller's `close` would release the fd but not the socket:
    /// no FIN, and a listener's port stays bound. Waiting for one completion
    /// runs the deferred cancellation, the same one syscall `epoll_ctl(DEL)`
    /// costs. Tokens never repeat, so a completion still in flight finds no
    /// source and is dropped (its buffer, if any, goes back to the ring).
    ///
    /// Bytes still queued to send are not lost: the socket's fd is duplicated
    /// and the sends carry on as an orphan (see [`ORPHAN_GRACE`]).
    pub(crate) fn deregister(&mut self, token: usize) -> io::Result<()> {
        let Some(armed) = self.sources.remove(&token) else {
            return Ok(());
        };
        if let Some(recv) = armed.recv {
            if recv.state == RecvState::Armed {
                self.cancel(token as u64 | RECV)?;
            }
            if let Some(bufs) = self.bufs.as_mut() {
                for chunk in &recv.queue {
                    bufs.give(chunk.bid);
                }
                bufs.publish();
            }
        }
        self.cancel(token as u64 | MULTI)?;
        // The cancel always posts a completion of its own, so this returns.
        self.ring.submit_and_wait(1)?;
        if let Some(send) = armed.send {
            self.finish_sends(token, armed.fd, send)?;
        }
        Ok(())
    }

    /// The send side of a stream being deregistered: what it queued must still
    /// reach the peer, as what a closed socket left in its buffer does, even
    /// if the shard never waits again (a `block_on` that returns).
    ///
    /// A send already in the kernel has often completed by now (sends run
    /// inline at submission): its completion is taken from the queue, and the
    /// others found with it are kept for the next [`wait`](Self::wait). Then
    /// the rest is written straight to the socket, as far as it takes it.
    /// Only what does not fit (a peer that is not reading) is left to an
    /// orphan, sent as the shard keeps running, for at most [`ORPHAN_GRACE`].
    fn finish_sends(&mut self, token: usize, fd: RawFd, mut send: Box<Sending>) -> io::Result<()> {
        if send.armed {
            let target = token as u64 | SEND;
            self.backlog.extend(self.ring.completion().map(|c| (c.user_data(), c.result(), c.flags())));
            if let Some(i) = self.backlog.iter().position(|e| e.0 == target) {
                let (_, res, _) = self.backlog.remove(i);
                self.sends_in_flight = self.sends_in_flight.saturating_sub(1);
                send.completed(res);
            }
        }
        if !send.armed && send.error.is_none() {
            send.write_direct(fd);
        }
        if send.error.is_none() && !send.idle() {
            // SAFETY: a plain syscall on an fd that is open (the caller
            // closes it only after this returns).
            let dup = unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 0) };
            // SAFETY: a fresh fd that nothing else owns.
            let dup = (dup >= 0).then(|| unsafe { OwnedFd::from_raw_fd(dup) });
            if dup.is_none() {
                send.pending.clear();
            }
            let waiting = !send.armed;
            self.orphans.insert(token, Orphan { fd: dup, send, since: std::time::Instant::now() });
            if waiting {
                self.start_send(token)?;
            }
        } else if send.armed {
            // The kernel still holds its buffer until it completes.
            self.orphans.insert(token, Orphan { fd: None, send, since: std::time::Instant::now() });
        }
        Ok(())
    }

    fn cancel(&mut self, target: u64) -> io::Result<()> {
        // ASYNC_CANCEL, not POLL_REMOVE: a poll whose completion work is
        // already queued (it fired just now) refuses POLL_REMOVE with
        // `EALREADY` and stays armed, while a cancel marks it and lets that
        // queued work end it. Found by the UDP rebind test.
        let cancel = opcode::AsyncCancel::new(target).build().user_data(INTERNAL);
        self.push(&cancel)
    }

    fn arm(&mut self, token: usize, fd: RawFd, kind: u64, interest: u32) -> io::Result<()> {
        let poll = opcode::PollAdd::new(types::Fd(fd), interest)
            .multi(kind == MULTI)
            .build()
            .user_data(token as u64 | kind);
        self.push(&poll)
    }

    /// Queue `parts` to send on `token`, up to `send_budget` queued bytes.
    ///
    /// `Some(Ok(n))`: `n` bytes taken (short when the queue is near its
    /// limit). `Some(Err)` of kind `WouldBlock`: the queue is full; the
    /// stream's writers wake as sends complete. `Some(Err)` otherwise: an
    /// earlier send failed. `None`: not a completion stream.
    pub(crate) fn send(&mut self, token: usize, parts: &[io::IoSlice<'_>]) -> Option<io::Result<usize>> {
        let s = self.sources.get_mut(&token)?.send.as_deref_mut()?;
        if let Some(code) = s.error {
            return Some(Err(io::Error::from_raw_os_error(code)));
        }
        // Shut for writing (the shutdown waits for the queue): as a socket would.
        if matches!(s.shutdown_after, Some(std::net::Shutdown::Write | std::net::Shutdown::Both)) {
            return Some(Err(io::Error::from_raw_os_error(libc::EPIPE)));
        }
        let room = self.send_budget.saturating_sub(s.queued());
        let total: usize = parts.iter().map(|p| p.len()).sum();
        if room == 0 && total > 0 {
            return Some(Err(io::ErrorKind::WouldBlock.into()));
        }
        let start = s.idle();
        let mut took = 0;
        for part in parts {
            let n = part.len().min(room - took);
            s.pending.extend_from_slice(&part[..n]);
            took += n;
            if took == room {
                break;
            }
        }
        if start && took > 0 {
            self.to_send.push(token);
        }
        Some(Ok(took))
    }

    /// Whether everything written to `token` has been sent: `Some(Ok)` yes
    /// (or not a completion stream), `Some(Err)` a send failed, `None` not yet.
    pub(crate) fn send_flushed(&self, token: usize) -> Option<io::Result<()>> {
        match self.sources.get(&token).and_then(|a| a.send.as_deref()) {
            None => Some(Ok(())),
            Some(s) => match s.error {
                Some(code) => Some(Err(io::Error::from_raw_os_error(code))),
                None if s.idle() => Some(Ok(())),
                None => None,
            },
        }
    }

    /// Shut `token`'s socket down once its queued bytes are sent. `false`
    /// when nothing is queued: the caller shuts it down now.
    pub(crate) fn shutdown_after_send(&mut self, token: usize, how: std::net::Shutdown) -> bool {
        match self.sources.get_mut(&token).and_then(|a| a.send.as_deref_mut()) {
            Some(s) if !s.idle() && s.error.is_none() => {
                s.shutdown_after = Some(how);
                true
            }
            _ => false,
        }
    }

    /// Hand `token`'s next bytes to the kernel, unless a send is already there.
    fn start_send(&mut self, token: usize) -> io::Result<()> {
        let Some((Some(fd), s)) = sending(&mut self.sources, &mut self.orphans, token) else {
            return Ok(());
        };
        if s.armed || s.error.is_some() {
            return Ok(());
        }
        if s.in_flight.is_none() {
            if s.pending.is_empty() {
                return Ok(());
            }
            let next = std::mem::take(&mut s.spare);
            s.in_flight = Some(std::mem::replace(&mut s.pending, next));
            s.sent = 0;
        }
        let Some(buf) = s.in_flight.as_ref() else { return Ok(()) };
        let rest = &buf[s.sent..];
        // At most u32::MAX at once; the rest goes after the completion.
        let len = u32::try_from(rest.len()).unwrap_or(u32::MAX);
        let entry = opcode::Send::new(types::Fd(fd), rest.as_ptr(), len)
            .build()
            .user_data(token as u64 | SEND);
        s.armed = true;
        self.sends_in_flight += 1;
        self.push(&entry)
    }

    /// Hand every waiting stream's bytes to the kernel (before a wait).
    fn start_sends(&mut self) -> io::Result<()> {
        if self.to_send.is_empty() {
            return Ok(());
        }
        let mut tokens = std::mem::take(&mut self.to_send);
        for token in tokens.drain(..) {
            self.start_send(token)?;
        }
        if self.to_send.is_empty() {
            self.to_send = tokens; // keep the allocation
        }
        Ok(())
    }

    /// Give up on orphans older than [`ORPHAN_GRACE`] (checked once a second).
    fn sweep_orphans(&mut self) -> io::Result<()> {
        if self.orphans.is_empty() {
            return Ok(());
        }
        let now = std::time::Instant::now();
        if self.orphans_checked.is_some_and(|t| now.duration_since(t) < Duration::from_secs(1)) {
            return Ok(());
        }
        self.orphans_checked = Some(now);
        let mut expired = Vec::new();
        self.orphans.retain(|token, o| {
            if now.duration_since(o.since) < ORPHAN_GRACE {
                return true;
            }
            o.send.pending.clear();
            if o.send.armed {
                expired.push(*token);
                true // its buffer lives until the cancelled send completes
            } else {
                false
            }
        });
        for token in expired {
            self.cancel(token as u64 | SEND)?;
        }
        Ok(())
    }

    fn arm_recv(&mut self, token: usize) -> io::Result<()> {
        let Some(armed) = self.sources.get_mut(&token) else { return Ok(()) };
        let fd = armed.fd;
        let Some(recv) = armed.recv.as_deref_mut() else { return Ok(()) };
        if recv.state != RecvState::Idle || recv.end.is_some() {
            return Ok(());
        }
        recv.state = RecvState::Armed;
        recv.starved = false;
        // While the kernel holds a receive the socket is never read directly.
        recv.hot = false;
        self.recvs_in_flight += 1;
        let entry = opcode::Recv::new(types::Fd(fd), std::ptr::null_mut(), 0)
            .buf_group(BGID)
            .build()
            .flags(squeue::Flags::BUFFER_SELECT)
            .user_data(token as u64 | RECV);
        self.push(&entry)
    }

    fn push(&mut self, entry: &squeue::Entry) -> io::Result<()> {
        loop {
            // SAFETY: polls and cancels reference no memory, only an fd and a
            // number. A receive names a buffer group, whose memory lives as long
            // as the driver and is freed only once no receive is in flight
            // (see `Drop`). A send reads a buffer the driver keeps, unmoved,
            // until its completion (or leaks).
            if unsafe { self.ring.submission().push(entry) }.is_ok() {
                return Ok(());
            }
            // Ring full: hand the batch to the kernel now and queue again.
            self.ring.submit()?;
        }
    }

    /// Copy what `token` has received into `buf`.
    ///
    /// `Some(Ok(n))` with `n > 0`: bytes read. `Some(Ok(0))` / `Some(Err)`:
    /// end of stream or its error, once every byte before it was read.
    /// `None`: nothing yet. With `arm`, a receive is then armed if none is,
    /// and the caller parks for reading; without, nothing changes (see
    /// [`recv_busy`](Self::recv_busy)).
    pub(crate) fn recv(&mut self, token: usize, buf: &mut [u8], arm: bool) -> Option<io::Result<usize>> {
        let n = {
            let Self { sources, bufs, .. } = self;
            let bufs = bufs.as_mut()?;
            let recv = sources.get_mut(&token)?.recv.as_deref_mut()?;
            if buf.is_empty() {
                return Some(Ok(0));
            }
            let mut n = 0;
            let mut gave = false;
            while n < buf.len() {
                let Some(chunk) = recv.queue.front_mut() else { break };
                let data = bufs.data(chunk);
                let take = data.len().min(buf.len() - n);
                buf[n..n + take].copy_from_slice(&data[..take]);
                n += take;
                chunk.start += take as u32;
                if chunk.start == chunk.end {
                    bufs.give(chunk.bid);
                    gave = true;
                    recv.queue.pop_front();
                }
            }
            if gave {
                bufs.publish();
            }
            if n == 0 {
                if let Some(code) = recv.end {
                    return Some(if code == 0 { Ok(0) } else { Err(io::Error::from_raw_os_error(code)) });
                }
            }
            n
        };
        self.feed_starved();
        if n > 0 {
            return Some(Ok(n));
        }
        if arm {
            if let Some(got) = self.recv_hot(token, buf) {
                return Some(got);
            }
            if let Err(e) = self.arm_recv(token) {
                return Some(Err(e));
            }
        }
        None
    }

    /// A read with nothing queued on a stream that is streaming (see
    /// [`Recv::hot`]): read the socket directly, as epoll would. A bulk
    /// transfer then costs one `recv` per buffer, not a receive plus a trip
    /// through the shard's wait for each 16 KiB. TLS uploads (rustls reads
    /// record by record) were 37% slower without this. A read that does not
    /// fill `buf` means the socket is drained: the next read arms a receive,
    /// with no `recv` that would return `EAGAIN`. `None`: arm a receive.
    fn recv_hot(&mut self, token: usize, buf: &mut [u8]) -> Option<io::Result<usize>> {
        let armed = self.sources.get_mut(&token)?;
        let fd = armed.fd;
        let recv = armed.recv.as_deref_mut()?;
        if !recv.hot || recv.state != RecvState::Idle || recv.end.is_some() || !recv.queue.is_empty() {
            return None;
        }
        loop {
            // SAFETY: `buf` is writable for its length, and no receive is in
            // the kernel (`Idle`), so nothing else reads this socket.
            let n = unsafe { libc::recv(fd, buf.as_mut_ptr().cast(), buf.len(), libc::MSG_DONTWAIT) };
            if let Ok(n) = usize::try_from(n) {
                recv.hot = n == buf.len();
                if n == 0 {
                    recv.end = Some(0);
                }
                return Some(Ok(n));
            }
            let e = io::Error::last_os_error();
            match e.raw_os_error() {
                Some(libc::EINTR) => {}
                Some(libc::EAGAIN) => {
                    recv.hot = false;
                    return None;
                }
                _ => return Some(Err(e)),
            }
        }
    }

    /// Whether the kernel holds a receive for `token`. While it does, reading
    /// the socket directly could take bytes out of order.
    pub(crate) fn recv_busy(&self, token: usize) -> bool {
        self.sources
            .get(&token)
            .and_then(|a| a.recv.as_deref())
            .is_some_and(|r| r.state != RecvState::Idle)
    }

    /// Hand the oldest received bytes of `token` to `f`, which returns how
    /// many it took. `None` when nothing is queued.
    pub(crate) fn drain_queued(&mut self, token: usize, f: &mut dyn FnMut(&[u8]) -> io::Result<usize>) -> Option<io::Result<usize>> {
        let Self { sources, bufs, .. } = self;
        let bufs = bufs.as_mut()?;
        let recv = sources.get_mut(&token)?.recv.as_deref_mut()?;
        let chunk = recv.queue.front_mut()?;
        let result = f(bufs.data(chunk));
        if let Ok(took) = result {
            chunk.start += took.min((chunk.end - chunk.start) as usize) as u32;
            if chunk.start == chunk.end {
                bufs.give(chunk.bid);
                bufs.publish();
                recv.queue.pop_front();
            }
        }
        Some(result)
    }

    /// Stop receiving on `token` so its socket can be read directly
    /// (`splice`). Call only once the queue is drained.
    pub(crate) fn recv_pause(&mut self, token: usize) -> RecvPause {
        let Some(recv) = self.sources.get_mut(&token).and_then(|a| a.recv.as_deref_mut()) else {
            return RecvPause::Paused;
        };
        if let Some(code) = recv.end {
            return RecvPause::Ended(if code == 0 { Ok(()) } else { Err(io::Error::from_raw_os_error(code)) });
        }
        match recv.state {
            RecvState::Idle => RecvPause::Paused,
            RecvState::Cancelling => RecvPause::Pending,
            RecvState::Armed => {
                recv.state = RecvState::Cancelling;
                match self.cancel(token as u64 | RECV) {
                    Ok(()) => RecvPause::Pending,
                    Err(e) => RecvPause::Ended(Err(e)),
                }
            }
        }
    }

    /// Ask once for read readiness on `token` (a paused stream about to be
    /// read directly).
    pub(crate) fn arm_readable(&mut self, token: usize) -> io::Result<()> {
        match self.sources.get(&token).map(|a| a.fd) {
            Some(fd) => self.arm(token, fd, ONESHOT, READ_INTEREST),
            None => Ok(()),
        }
    }

    /// Arm the receives that ran out of buffers, now that some are back.
    fn feed_starved(&mut self) {
        if self.starved.is_empty() || !self.bufs.as_ref().is_some_and(|b| b.available > 0) {
            return;
        }
        for token in std::mem::take(&mut self.starved) {
            let _ = self.arm_recv(token);
        }
    }

    /// Submit what is queued, wait for completions (until `timeout`, forever
    /// if `None`, not at all if zero), run `woke`, then pass each readiness
    /// report to `on_ready`.
    pub(crate) fn wait(
        &mut self,
        timeout: Option<Duration>,
        woke: impl FnOnce(),
        mut on_ready: impl FnMut(Ready),
    ) -> io::Result<()> {
        self.start_sends()?;
        self.sweep_orphans()?;
        // Completions already in hand: report them now rather than block.
        let timeout = if self.backlog.is_empty() { timeout } else { Some(Duration::ZERO) };
        let waited = match timeout {
            None => self.ring.submit_and_wait(1),
            Some(d) if d.is_zero() => {
                let idle = {
                    let sq = self.ring.submission();
                    sq.is_empty() && !sq.taskrun()
                };
                // Nothing to submit and no completion work pending: what the
                // kernel has already posted is all a syscall would show.
                if idle {
                    Ok(0)
                } else {
                    self.ring.submit_and_wait(0)
                }
            }
            Some(d) => {
                let ts = types::Timespec::from(d);
                let args = types::SubmitArgs::new().timespec(&ts);
                self.ring.submitter().submit_with_args(1, &args)
            }
        };
        woke();
        match waited {
            Ok(_) => {}
            // Timed out, interrupted, or completions waiting to be reaped
            // first: all mean "look at the completion queue".
            Err(e) if matches!(e.raw_os_error(), Some(libc::ETIME | libc::EINTR | libc::EBUSY | libc::EAGAIN)) => {}
            Err(e) => return Err(e),
        }

        let backlog = std::mem::take(&mut self.backlog);
        let Self { ring, sources, rearm, starved, bufs, recvs_in_flight, to_send, sends_in_flight, orphans, .. } = self;
        let mut gave = false;
        let completions = backlog.into_iter().chain(ring.completion().map(|c| (c.user_data(), c.result(), c.flags())));
        for (data, res, flags) in completions {
            let kind = data & !TOKEN_MASK;
            if kind == INTERNAL {
                continue;
            }
            let token = (data & TOKEN_MASK) as usize;
            let more = cqueue::more(flags);

            if kind == SEND {
                *sends_in_flight = sends_in_flight.saturating_sub(1);
                let registered = sources.contains_key(&token);
                let Some((fd, s)) = sending(sources, orphans, token) else { continue };
                s.completed(res);
                if s.error.is_none() && !s.idle() {
                    to_send.push(token);
                } else if s.idle() {
                    if let (Some(how), Some(fd)) = (s.shutdown_after.take(), fd) {
                        let how = match how {
                            std::net::Shutdown::Read => libc::SHUT_RD,
                            std::net::Shutdown::Write => libc::SHUT_WR,
                            std::net::Shutdown::Both => libc::SHUT_RDWR,
                        };
                        // SAFETY: a plain syscall on our open fd.
                        unsafe { libc::shutdown(fd, how) };
                    }
                }
                if registered {
                    // Writers waiting for room, or for a flush.
                    on_ready(Ready {
                        token: mio::Token(token),
                        readable: false,
                        writable: true,
                        error: false,
                        read_closed: false,
                        write_closed: false,
                    });
                } else if !s.armed && (s.idle() || s.error.is_some() || fd.is_none()) {
                    orphans.remove(&token); // closes its fd
                }
                continue;
            }

            if kind == RECV {
                if !more {
                    *recvs_in_flight = recvs_in_flight.saturating_sub(1);
                }
                let bid = cqueue::buffer_select(flags);
                if let (Some(_), Some(bufs)) = (bid, bufs.as_mut()) {
                    bufs.available = bufs.available.saturating_sub(1);
                }
                let recv = sources.get_mut(&token).and_then(|a| a.recv.as_deref_mut());
                let (Some(recv), Some(bufs)) = (recv, bufs.as_mut()) else {
                    // Deregistered while in flight: the buffer goes back.
                    if let (Some(b), Some(bufs)) = (bid, bufs.as_mut()) {
                        bufs.give(b);
                        gave = true;
                    }
                    continue;
                };
                let mut wake = false;
                let mut closed = false;
                match (res, bid) {
                    (n, Some(b)) if n > 0 && bufs.owns(b) => {
                        recv.hot = n as u32 == bufs.size;
                        recv.queue.push_back(Chunk { bid: b, start: 0, end: n as u32 });
                        wake = true;
                    }
                    (0, _) => {
                        recv.end.get_or_insert(0);
                        (wake, closed) = (true, true);
                    }
                    (e, _) if e == -libc::ENOBUFS => {
                        recv.starved = true;
                        starved.push(token);
                    }
                    (e, _) if e == -libc::ECANCELED => {}
                    (e, _) if e < 0 => {
                        recv.end.get_or_insert(-e);
                        (wake, closed) = (true, true);
                    }
                    _ => {}
                }
                if res <= 0 {
                    if let Some(b) = bid {
                        bufs.give(b);
                        gave = true;
                    }
                }
                if !more {
                    // A pause waits for exactly this.
                    wake |= recv.state == RecvState::Cancelling;
                    recv.state = RecvState::Idle;
                }
                if wake {
                    on_ready(Ready {
                        token: mio::Token(token),
                        readable: true,
                        writable: false,
                        error: false,
                        read_closed: closed,
                        write_closed: false,
                    });
                }
                continue;
            }

            let Some(armed) = sources.get_mut(&token) else {
                continue; // deregistered while the completion was in flight
            };
            let ended = kind == MULTI && !more;
            if res >= 0 {
                armed.failures = 0;
                if ended {
                    rearm.push(token);
                }
                on_ready(Ready::from_poll_mask(token, res as u32));
            } else {
                // A failed poll says nothing certain about the socket. Wake both
                // halves, so its tasks retry their syscalls and meet the real
                // state. Give up re-arming only after repeated failures.
                armed.failures = armed.failures.saturating_add(1);
                let given_up = armed.failures >= MAX_ARM_FAILURES;
                if ended && !given_up {
                    rearm.push(token);
                }
                on_ready(Ready::failed(token, given_up));
            }
        }
        if gave {
            if let Some(bufs) = self.bufs.as_ref() {
                bufs.publish();
            }
        }

        let mut again = std::mem::take(&mut self.rearm);
        for token in again.drain(..) {
            if let Some((fd, interest)) = self.sources.get(&token).map(|a| (a.fd, a.interest)) {
                self.arm(token, fd, MULTI, interest)?;
            }
        }
        self.rearm = again;
        self.feed_starved();
        Ok(())
    }
}

impl Drop for UringDriver {
    /// Closing a ring cancels its operations asynchronously, so sockets still
    /// registered would stay open for a while after the shard is gone (and a
    /// listener's port bound), and a receive could still be writing into the
    /// buffer ring. Cancel everything and wait for it first. Then unregister
    /// the ring, and free its memory only if that is certain to be safe.
    fn drop(&mut self) {
        let tokens: Vec<(usize, bool, bool)> = self
            .sources
            .iter()
            .map(|(t, a)| {
                let receiving = a.recv.as_deref().is_some_and(|r| r.state != RecvState::Idle);
                let sending = a.send.as_deref().is_some_and(|s| s.armed);
                (*t, receiving, sending)
            })
            .chain(self.orphans.iter().map(|(t, o)| (*t, false, o.send.armed)))
            .collect();
        for (token, receiving, sending) in tokens {
            let ok = (!self.sources.contains_key(&token) || self.cancel(token as u64 | MULTI).is_ok())
                && (!receiving || self.cancel(token as u64 | RECV).is_ok())
                && (!sending || self.cancel(token as u64 | SEND).is_ok());
            if !ok {
                self.leak_send_buffers();
                return; // leaks the buffer ring, which is safe
            }
        }
        for (data, _, flags) in std::mem::take(&mut self.backlog) {
            let kind = data & !TOKEN_MASK;
            if kind == RECV && !cqueue::more(flags) {
                self.recvs_in_flight = self.recvs_in_flight.saturating_sub(1);
            } else if kind == SEND {
                self.sends_in_flight = self.sends_in_flight.saturating_sub(1);
            }
        }
        let _ = self.ring.submit_and_wait(1);
        // Wait (boundedly) for every receive's and send's last completion.
        for _ in 0..50 {
            for cqe in self.ring.completion() {
                let kind = cqe.user_data() & !TOKEN_MASK;
                if kind == RECV && !cqueue::more(cqe.flags()) {
                    self.recvs_in_flight = self.recvs_in_flight.saturating_sub(1);
                } else if kind == SEND {
                    self.sends_in_flight = self.sends_in_flight.saturating_sub(1);
                }
            }
            if self.recvs_in_flight == 0 && self.sends_in_flight == 0 {
                break;
            }
            let ts = types::Timespec::from(Duration::from_millis(20));
            let args = types::SubmitArgs::new().timespec(&ts);
            let _ = self.ring.submitter().submit_with_args(1, &args);
        }
        if self.sends_in_flight > 0 {
            self.leak_send_buffers();
        }
        if let Some(bufs) = self.bufs.as_mut() {
            if self.recvs_in_flight == 0 && self.ring.submitter().unregister_buf_ring(BGID).is_ok() {
                bufs.releasable = true;
            }
        }
    }
}

impl UringDriver {
    /// Leak every send buffer the kernel may still read: never free memory
    /// under it.
    fn leak_send_buffers(&mut self) {
        let sends = self
            .sources
            .values_mut()
            .filter_map(|a| a.send.as_deref_mut())
            .chain(self.orphans.values_mut().map(|o| &mut *o.send));
        for s in sends {
            if s.armed {
                std::mem::forget(s.in_flight.take());
            }
        }
    }
}

/// A shard's provided-buffer ring: `count` buffers of `size` bytes, which the
/// kernel picks from for every receive.
struct BufRing {
    entries: NonNull<BufRingEntry>,
    entries_layout: Layout,
    memory: NonNull<u8>,
    memory_layout: Layout,
    count: u16,
    size: u32,
    /// Our copy of the ring's tail: entries before it are the kernel's.
    tail: u16,
    /// Buffers the kernel may fill right now.
    available: u32,
    /// Whether the memory may be freed: never registered, or unregistered
    /// with no receive in flight. Otherwise it is leaked on drop.
    releasable: bool,
}

impl BufRing {
    fn new(ring: &IoUring, count: u16, size: u32) -> io::Result<Self> {
        let invalid = |_| io::Error::from(io::ErrorKind::InvalidInput);
        // The kernel wants the entry array page-aligned.
        let entries_layout =
            Layout::from_size_align(usize::from(count) * std::mem::size_of::<BufRingEntry>(), 4096).map_err(invalid)?;
        let memory_layout = Layout::from_size_align(usize::from(count) * size as usize, 4096).map_err(invalid)?;
        // SAFETY: both layouts have a non-zero size.
        let entries = NonNull::new(unsafe { alloc_zeroed(entries_layout) }.cast::<BufRingEntry>())
            .ok_or_else(|| io::Error::from(io::ErrorKind::OutOfMemory))?;
        // SAFETY: as above.
        let Some(memory) = NonNull::new(unsafe { alloc(memory_layout) }) else {
            // SAFETY: allocated just above with this layout.
            unsafe { dealloc(entries.as_ptr().cast(), entries_layout) };
            return Err(io::ErrorKind::OutOfMemory.into());
        };
        let mut bufs = Self {
            entries,
            entries_layout,
            memory,
            memory_layout,
            count,
            size,
            tail: 0,
            available: 0,
            releasable: true,
        };
        // SAFETY: `entries` is page-aligned, holds `count` (a power of two)
        // entries, and stays allocated until it is unregistered: `releasable`
        // turns false here and true again only after unregistering.
        unsafe { ring.submitter().register_buf_ring_with_flags(entries.as_ptr() as u64, count, BGID, 0) }?;
        bufs.releasable = false;
        for bid in 0..count {
            bufs.give(bid);
        }
        bufs.publish();
        Ok(bufs)
    }

    /// Whether `bid` names one of our buffers (a defence against a bad id).
    fn owns(&self, bid: u16) -> bool {
        bid < self.count
    }

    /// Put buffer `bid` back on the ring, for the kernel once published.
    fn give(&mut self, bid: u16) {
        if !self.owns(bid) {
            return;
        }
        let index = usize::from(self.tail & (self.count - 1));
        // SAFETY: `index < count`. The entry is past the published tail, so the
        // kernel does not read it until `publish`.
        let entry = unsafe { &mut *self.entries.as_ptr().add(index) };
        entry.set_addr(self.memory.as_ptr() as u64 + u64::from(bid) * u64::from(self.size));
        entry.set_len(self.size);
        entry.set_bid(bid);
        self.tail = self.tail.wrapping_add(1);
        self.available += 1;
    }

    /// Hand the buffers given since the last publish to the kernel.
    fn publish(&self) {
        // SAFETY: `entries` is the registered ring; the tail store is the
        // release that makes the entries written before it visible.
        unsafe { BufRingEntry::publish_tail(self.entries.as_ptr(), self.tail) };
    }

    /// The unread bytes of `chunk`.
    fn data(&self, chunk: &Chunk) -> &[u8] {
        let offset = usize::from(chunk.bid) * self.size as usize + chunk.start as usize;
        let len = (chunk.end - chunk.start) as usize;
        debug_assert!(chunk.bid < self.count && chunk.end <= self.size);
        // SAFETY: the buffer was filled by the completion that queued it and
        // is not on the ring (so the kernel does not write it) until `give`.
        unsafe { std::slice::from_raw_parts(self.memory.as_ptr().add(offset), len) }
    }
}

impl Drop for BufRing {
    fn drop(&mut self) {
        if self.releasable {
            // SAFETY: allocated in `new` with these layouts, and the kernel no
            // longer references them (`releasable`).
            unsafe {
                dealloc(self.entries.as_ptr().cast(), self.entries_layout);
                dealloc(self.memory.as_ptr(), self.memory_layout);
            }
        }
        // Otherwise leaked: the kernel may still hold the ring.
    }
}

impl Ready {
    /// Translate a poll mask with the rules `mio` applies to an epoll event,
    /// so both drivers report the same thing for the same socket state.
    fn from_poll_mask(token: usize, mask: u32) -> Self {
        let has = |bit: libc::c_short| mask & bit as u32 != 0;
        Self {
            token: mio::Token(token),
            readable: has(libc::POLLIN) || has(libc::POLLPRI),
            writable: has(libc::POLLOUT),
            error: has(libc::POLLERR),
            read_closed: has(libc::POLLHUP) || (has(libc::POLLIN) && has(libc::POLLRDHUP)),
            write_closed: has(libc::POLLHUP)
                || (has(libc::POLLOUT) && has(libc::POLLERR))
                || mask == libc::POLLERR as u32,
        }
    }

    fn failed(token: usize, given_up: bool) -> Self {
        Self {
            token: mio::Token(token),
            readable: true,
            writable: true,
            error: given_up,
            read_closed: given_up,
            write_closed: given_up,
        }
    }
}

/// Why `io_uring_setup` refused, worded for the startup log.
fn setup_failure(e: &io::Error) -> String {
    let why = match e.raw_os_error() {
        Some(libc::EPERM) | Some(libc::EACCES) => {
            "refused: a seccomp profile (Docker's default, Kubernetes' RuntimeDefault) \
             or the kernel.io_uring_disabled sysctl"
        }
        Some(libc::ENOSYS) => "the kernel has no io_uring (or a sandbox such as gVisor hides it)",
        Some(libc::EINVAL) => "the kernel does not know SINGLE_ISSUER/DEFER_TASKRUN (needs Linux 6.1 or later)",
        Some(libc::ENOMEM) => "out of locked memory (RLIMIT_MEMLOCK) for the rings",
        _ => "unexpected error",
    };
    format!("io_uring_setup failed: {why} ({e})")
}

/// A non-blocking eventfd: the cross-thread wake-up for an io_uring shard.
pub(crate) struct EventFd(OwnedFd);

impl EventFd {
    fn new() -> io::Result<Self> {
        // SAFETY: a plain syscall with no pointer arguments.
        let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `fd` was just created and is owned by nothing else.
        Ok(Self(unsafe { OwnedFd::from_raw_fd(fd) }))
    }

    /// Wake the ring that polls this eventfd. Every write wakes the poll; the
    /// counter is never read except to reset it when it is full, as `mio`'s
    /// eventfd waker does.
    pub(crate) fn wake(&self) -> io::Result<()> {
        let fd = self.0.as_raw_fd();
        let one = 1u64.to_ne_bytes();
        loop {
            // SAFETY: `one` is 8 readable bytes and `fd` is open for our lifetime.
            let n = unsafe { libc::write(fd, one.as_ptr().cast(), one.len()) };
            if n == one.len() as isize {
                return Ok(());
            }
            let e = io::Error::last_os_error();
            match e.kind() {
                io::ErrorKind::WouldBlock => {
                    let mut drain = [0u8; 8];
                    // SAFETY: `drain` is 8 writable bytes. The result is
                    // ignored: either the counter is now empty, or another
                    // thread emptied it first.
                    let _ = unsafe { libc::read(fd, drain.as_mut_ptr().cast(), drain.len()) };
                }
                io::ErrorKind::Interrupted => {}
                _ => return Err(e),
            }
        }
    }
}
