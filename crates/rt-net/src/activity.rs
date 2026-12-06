//! Per-shard activity counters: open connections, and background work that a
//! shutdown must wait for.
//!
//! A shard used to decide "am I drained?" by counting **every** task on its
//! executor. That counted the wrong things: a driver's connection actor (Kafka,
//! NATS, a MongoDB monitor) lives as long as the client and never finishes, so
//! one such client held every shutdown open for the full drain timeout. What a
//! graceful stop actually owes is narrower:
//!
//! - **connections** — every accepted socket, until the last handle to it is
//!   dropped. The count rides on the socket itself ([`ActivityGuard`] inside the
//!   stream), so a WebSocket that leaves HTTP and moves to its own task is still
//!   counted, with no bookkeeping in the protocol code.
//! - **background work** that registered with [`track_background`] — a job that
//!   must not be cut off mid-write (a scheduled task, a certificate being saved).
//!
//! Everything else on the shard is dropped when the drain ends.
//!
//! ```text
//!   accept ──► ActivityGuard(connections) ──► stream ──► [into_split] ──► halves
//!                                                          (shared: guard lives
//!                                                           until the last half drops)
//!   shutdown ─► stop accepting ─► wait connections == 0 ─► wait background == 0
//!                                  └──────── both bounded by drain_timeout ──────┘
//! ```
//!
//! Each shard has its own counters. They are atomic, not `Cell`s, only because
//! a socket type is `Send` (a client connection may be built on one thread and
//! used on another), so the guard inside it must be too; a server connection
//! never leaves its shard, and the counters are never contended.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

/// One shard-local counter, plus the single task waiting for it to drop.
///
/// One waiter is enough: the accept loop waits for "below the limit" while it
/// runs, the drain waits for "zero" after it stops — never both at once.
#[derive(Default)]
pub(crate) struct Tracker {
    active: AtomicUsize,
    // Lock: per shard (the tracker is thread-local), and a waiter registers
    // only while the accept loop is at its limit or the shard drains.
    waiter: Mutex<Option<Waker>>,
}

impl Tracker {
    pub(crate) fn enter(self: &Arc<Self>) -> ActivityGuard {
        self.active.fetch_add(1, Ordering::AcqRel);
        ActivityGuard {
            tracker: Arc::clone(self),
        }
    }

    pub(crate) fn active(&self) -> usize {
        self.active.load(Ordering::Acquire)
    }

    /// Resolves once fewer than `limit` are active (`limit == 1` means "none").
    pub(crate) fn below(self: &Arc<Self>, limit: usize) -> Below {
        Below {
            tracker: Arc::clone(self),
            limit,
        }
    }

    fn waiter(&self) -> std::sync::MutexGuard<'_, Option<Waker>> {
        // Nothing panics while holding it; recover the waker regardless.
        self.waiter.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Holds one unit of a shard's activity; releases it on drop.
///
/// For a connection the stream carries it. For background work, keep the guard
/// from [`track_background`] alive for as long as the shard must not exit.
#[must_use = "the activity ends when the guard is dropped"]
pub struct ActivityGuard {
    tracker: Arc<Tracker>,
}

impl Drop for ActivityGuard {
    fn drop(&mut self) {
        self.tracker.active.fetch_sub(1, Ordering::AcqRel);
        let waiter = self.tracker.waiter().take();
        if let Some(waker) = waiter {
            waker.wake();
        }
    }
}

impl std::fmt::Debug for ActivityGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActivityGuard")
            .field("active", &self.tracker.active())
            .finish()
    }
}

/// Future returned by [`Tracker::below`].
pub(crate) struct Below {
    tracker: Arc<Tracker>,
    limit: usize,
}

impl Future for Below {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.tracker.active() < self.limit {
            return Poll::Ready(());
        }
        *self.tracker.waiter() = Some(cx.waker().clone());
        // A guard dropped between the check and storing the waker found no
        // waker to wake: check again now that it is stored.
        if self.tracker.active() < self.limit {
            return Poll::Ready(());
        }
        Poll::Pending
    }
}

thread_local! {
    static CONNECTIONS: Arc<Tracker> = Arc::default();
    static BACKGROUND: Arc<Tracker> = Arc::default();
}

pub(crate) fn connections() -> Arc<Tracker> {
    CONNECTIONS.with(Arc::clone)
}

pub(crate) fn background() -> Arc<Tracker> {
    BACKGROUND.with(Arc::clone)
}

/// Count one connection on this thread's shard. Called by the accept loop.
pub(crate) fn track_connection() -> ActivityGuard {
    CONNECTIONS.with(Tracker::enter)
}

/// Connections currently open on this thread's shard.
///
/// Counts every socket the shard accepted and has not yet closed, including
/// ones that left HTTP for another protocol (a WebSocket). Zero off-shard.
pub fn active_connections() -> usize {
    CONNECTIONS.with(|t| t.active())
}

/// Register background work this shard must finish before it exits.
///
/// A graceful shutdown drains connections first, then waits for every live
/// guard from here — both within the same
/// [`drain_timeout`](crate::ShardConfig::drain_timeout). Hold the guard across
/// the part that must not be cut off (a write to storage, a scheduled job's
/// run), not across an idle wait: a guard that is never dropped holds the
/// shutdown open for the whole timeout.
///
/// Tasks that hold no guard — a driver's connection actor, a cache sweeper —
/// are dropped when the drain ends.
pub fn track_background() -> ActivityGuard {
    BACKGROUND.with(Tracker::enter)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sockets_carrying_a_guard_stay_send() {
        fn send<T: Send>() {}
        send::<ActivityGuard>();
        send::<crate::AsyncTcpStream>();
    }

    #[test]
    fn guards_count_up_and_down() {
        let t: Arc<Tracker> = Arc::default();
        let a = t.enter();
        let b = t.enter();
        assert_eq!(t.active(), 2);
        drop(a);
        assert_eq!(t.active(), 1);
        drop(b);
        assert_eq!(t.active(), 0);
    }

    #[test]
    fn below_resolves_when_a_guard_drops() {
        let ex = rt_core::Executor::new().unwrap();
        ex.block_on(async {
            let t: Arc<Tracker> = Arc::default();
            let g = t.enter();
            // Release the guard from another task after a moment; the wait
            // below must be woken by that drop, not by polling.
            rt_core::spawn(async move {
                rt_core::sleep(std::time::Duration::from_millis(5)).await;
                drop(g);
            });
            assert_eq!(t.active(), 1, "still held");
            t.below(1).await;
            assert_eq!(t.active(), 0);
        })
        .unwrap();
    }

    #[test]
    fn below_is_ready_at_once_under_the_limit() {
        let ex = rt_core::Executor::new().unwrap();
        ex.block_on(async {
            let t: Arc<Tracker> = Arc::default();
            let _g = t.enter();
            t.below(2).await; // 1 < 2
        })
        .unwrap();
    }
}
