//! The io_uring driver, phase 1 of KEP-0014: io_uring as a **readiness
//! source**.
//!
//! Every registered fd gets one multishot `POLL_ADD`, which posts a completion
//! each time the socket's wait queue is woken. That gives the same
//! edge-triggered readiness `epoll` gives, and the [`Reactor`](crate::Reactor)
//! dispatches it through the same code. Reads and writes stay direct syscalls
//! on the fd. What changes is how the shard waits. New polls and removals queue
//! in the submission ring and go to the kernel in the same `io_uring_enter`
//! that waits for completions. Registering a connection therefore costs no
//! syscall of its own; under `epoll` it costs an `epoll_ctl`.
//!
//! The ring is set up `SINGLE_ISSUER | DEFER_TASKRUN | COOP_TASKRUN |
//! TASKRUN_FLAG`: one ring per shard, used only by that shard's thread.
//! Completion work runs only when the shard enters the kernel to wait.
//! `TASKRUN_FLAG` tells a non-blocking poll whether any such work is pending,
//! so a busy shard that finds nothing queued skips the syscall altogether.
//!
//! Every submission only ever names an fd and a number (`user_data`), never
//! memory, so nothing the kernel holds can outlive what it points at.

use std::collections::HashMap;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::sync::Arc;
use std::time::Duration;

use io_uring::{cqueue, opcode, squeue, types, IoUring, Probe};

use super::IoSource;
use crate::fasthash::BuildIdHasher;
use crate::reactor::Ready;

/// `user_data` = kind in the top two bits, token below.
const KIND_SHIFT: u32 = 62;
const TOKEN_MASK: u64 = (1 << KIND_SHIFT) - 1;
/// The source's standing multishot poll.
const MULTI: u64 = 0;
/// A one-shot poll asked for by `reregister`: reports current readiness once.
const ONESHOT: u64 = 1 << KIND_SHIFT;
/// Our own bookkeeping operations (poll cancellations): their completions carry
/// nothing to dispatch.
const INTERNAL: u64 = 2 << KIND_SHIFT;

/// What every source is polled for: the readiness `mio` registers
/// (`READABLE | WRITABLE`). `POLLERR`/`POLLHUP` are always reported.
const INTEREST: u32 = (libc::POLLIN | libc::POLLOUT | libc::POLLRDHUP) as u32;

/// Failed arms in a row after which the driver stops re-arming a source and
/// reports it failed. Its tasks then retry their syscalls and see the real error.
const MAX_ARM_FAILURES: u8 = 3;

/// One registered fd.
struct Armed {
    fd: RawFd,
    /// Consecutive polls that ended with an error; reset by any good one.
    failures: u8,
}

/// The per-shard io_uring readiness driver.
pub(crate) struct UringDriver {
    ring: IoUring,
    sources: HashMap<usize, Armed, BuildIdHasher>,
    /// Multishot polls the kernel ended (a completion without `F_MORE`, e.g.
    /// after the completion queue overflowed) for sources still registered:
    /// armed again once the completion pass is done. Arming reports current
    /// readiness, so no edge is lost in between.
    rearm: Vec<usize>,
    unparker: Arc<EventFd>,
}

impl UringDriver {
    /// Set up a ring of `entries` submissions and probe what the driver
    /// needs. `Err` carries the reason the shard falls back to `epoll`.
    pub(crate) fn new(entries: u32, unpark_token: usize) -> Result<Self, String> {
        let ring = IoUring::builder()
            .setup_single_issuer()
            .setup_defer_taskrun()
            .setup_coop_taskrun()
            .setup_taskrun_flag()
            // Room for a burst of wake-ups across many connections. An overflow
            // is not fatal: the kernel ends the affected multishot polls, and
            // `rearm` arms them again.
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

        let unparker = Arc::new(EventFd::new().map_err(|e| format!("eventfd: {e}"))?);
        let mut driver = Self {
            ring,
            sources: HashMap::default(),
            rearm: Vec::new(),
            unparker,
        };
        // The unparker is a source like any other, but the reactor never
        // dispatches its token to a task.
        let fd = driver.unparker.0.as_raw_fd();
        driver
            .register_fd(unpark_token, fd)
            .map_err(|e| format!("arming the unparker: {e}"))?;
        Ok(driver)
    }

    /// The eventfd that interrupts this ring's wait from another thread.
    pub(crate) fn unparker(&self) -> Arc<EventFd> {
        Arc::clone(&self.unparker)
    }

    pub(crate) fn register<S: IoSource + ?Sized>(&mut self, token: usize, source: &S) -> io::Result<()> {
        self.register_fd(token, source.as_raw_fd())
    }

    fn register_fd(&mut self, token: usize, fd: RawFd) -> io::Result<()> {
        self.arm(token, fd, MULTI)?;
        self.sources.insert(token, Armed { fd, failures: 0 });
        Ok(())
    }

    /// Report `token`'s current readiness once more: the counterpart of
    /// `epoll_ctl(MOD)`, which re-delivers it as a fresh edge.
    pub(crate) fn reregister<S: IoSource + ?Sized>(&mut self, token: usize, source: &S) -> io::Result<()> {
        self.arm(token, source.as_raw_fd(), ONESHOT)
    }

    /// Stop polling `token`, before this returns.
    ///
    /// An armed poll holds a reference to the socket. If the removal only
    /// queued, the caller's `close` would release the fd but not the socket:
    /// no FIN, and a listener's port stays bound. Waiting for one completion
    /// runs the deferred cancellation, the same one syscall `epoll_ctl(DEL)`
    /// costs. Tokens never repeat, so a completion still in flight finds no
    /// source and is dropped.
    pub(crate) fn deregister(&mut self, token: usize) -> io::Result<()> {
        if self.sources.remove(&token).is_none() {
            return Ok(());
        }
        self.remove(token)?;
        // The cancel always posts a completion of its own, so this returns.
        self.ring.submit_and_wait(1).map(drop)
    }

    fn remove(&mut self, token: usize) -> io::Result<()> {
        // ASYNC_CANCEL, not POLL_REMOVE: a poll whose completion work is
        // already queued (it fired just now) refuses POLL_REMOVE with
        // `EALREADY` and stays armed, while a cancel marks it and lets that
        // queued work end it. Found by the UDP rebind test.
        let cancel = opcode::AsyncCancel::new(token as u64 | MULTI)
            .build()
            .user_data(INTERNAL);
        self.push(&cancel)
    }

    fn arm(&mut self, token: usize, fd: RawFd, kind: u64) -> io::Result<()> {
        let poll = opcode::PollAdd::new(types::Fd(fd), INTEREST)
            .multi(kind == MULTI)
            .build()
            .user_data(token as u64 | kind);
        self.push(&poll)
    }

    fn push(&mut self, entry: &squeue::Entry) -> io::Result<()> {
        loop {
            // SAFETY: poll entries reference no memory, only an fd and a number,
            // so there is nothing that must outlive the submission.
            if unsafe { self.ring.submission().push(entry) }.is_ok() {
                return Ok(());
            }
            // Ring full: hand the batch to the kernel now and queue again.
            self.ring.submit()?;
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

        let Self { ring, sources, rearm, .. } = self;
        for cqe in ring.completion() {
            let data = cqe.user_data();
            let kind = data & !TOKEN_MASK;
            if kind == INTERNAL {
                continue;
            }
            let token = (data & TOKEN_MASK) as usize;
            let Some(armed) = sources.get_mut(&token) else {
                continue; // deregistered while the completion was in flight
            };
            let ended = kind == MULTI && !cqueue::more(cqe.flags());
            let res = cqe.result();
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

        let mut again = std::mem::take(&mut self.rearm);
        for token in again.drain(..) {
            if let Some(fd) = self.sources.get(&token).map(|a| a.fd) {
                self.arm(token, fd, MULTI)?;
            }
        }
        self.rearm = again;
        Ok(())
    }
}

impl Drop for UringDriver {
    /// Closing a ring cancels its polls asynchronously, so sockets still
    /// registered would stay open for a while after the shard is gone (and a
    /// listener's port bound). Removing them here first makes it synchronous.
    fn drop(&mut self) {
        let tokens: Vec<usize> = self.sources.keys().copied().collect();
        if tokens.is_empty() {
            return;
        }
        for token in tokens {
            if self.remove(token).is_err() {
                return; // the kernel's own teardown still releases them
            }
        }
        let _ = self.ring.submit_and_wait(1);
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
