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
//!                                                          (Rc: guard lives until
//!                                                           the last half drops)
//!   shutdown ─► stop accepting ─► wait connections == 0 ─► wait background == 0
//!                                  └──────── both bounded by drain_timeout ──────┘
//! ```
//!
//! Counters are shard-local (`Cell`, no atomics): a connection never leaves the
//! shard that accepted it, and neither does its guard (`!Send`).

use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

/// One shard-local counter, plus the single task waiting for it to drop.
///
/// One waiter is enough: the accept loop waits for "below the limit" while it
/// runs, the drain waits for "zero" after it stops — never both at once.
#[derive(Default)]
pub(crate) struct Tracker {
    active: Cell<usize>,
    waiter: Cell<Option<Waker>>,
}

impl Tracker {
    fn enter(self: &Rc<Self>) -> ActivityGuard {
        self.active.set(self.active.get() + 1);
        ActivityGuard {
            tracker: Rc::clone(self),
        }
    }

    pub(crate) fn active(&self) -> usize {
        self.active.get()
    }

    /// Resolves once fewer than `limit` are active (`limit == 1` means "none").
    pub(crate) fn below(self: &Rc<Self>, limit: usize) -> Below {
        Below {
            tracker: Rc::clone(self),
            limit,
        }
    }
}

/// Holds one unit of a shard's activity; releases it on drop.
///
/// For a connection the stream carries it. For background work, keep the guard
/// from [`track_background`] alive for as long as the shard must not exit.
#[must_use = "the activity ends when the guard is dropped"]
pub struct ActivityGuard {
    tracker: Rc<Tracker>,
}

impl Drop for ActivityGuard {
    fn drop(&mut self) {
        self.tracker.active.set(self.tracker.active.get() - 1);
        if let Some(waker) = self.tracker.waiter.take() {
            waker.wake();
        }
    }
}

impl std::fmt::Debug for ActivityGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActivityGuard")
            .field("active", &self.tracker.active.get())
            .finish()
    }
}

/// Future returned by [`Tracker::below`].
pub(crate) struct Below {
    tracker: Rc<Tracker>,
    limit: usize,
}

impl Future for Below {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.tracker.active.get() < self.limit {
            return Poll::Ready(());
        }
        self.tracker.waiter.set(Some(cx.waker().clone()));
        Poll::Pending
    }
}

thread_local! {
    static CONNECTIONS: Rc<Tracker> = Rc::default();
    static BACKGROUND: Rc<Tracker> = Rc::default();
}

pub(crate) fn connections() -> Rc<Tracker> {
    CONNECTIONS.with(Rc::clone)
}

pub(crate) fn background() -> Rc<Tracker> {
    BACKGROUND.with(Rc::clone)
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
    fn guards_count_up_and_down() {
        let t: Rc<Tracker> = Rc::default();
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
            let t: Rc<Tracker> = Rc::default();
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
            let t: Rc<Tracker> = Rc::default();
            let _g = t.enter();
            t.below(2).await; // 1 < 2
        })
        .unwrap();
    }
}
