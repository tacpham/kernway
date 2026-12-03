//! Connection placement — which shard serves a newly accepted connection.
//!
//! A connection's task never leaves its shard, so where it starts is where it
//! is served for life. Leaving that to the accept path alone serves badly:
//!
//! - **Linux** hashes each connection to one `SO_REUSEPORT` listener. With
//!   tens of connections over a dozen shards, the hash gives one shard nine and
//!   another two; every connection on the crowded shard gets a fraction of the
//!   others' share (measured on downloads: 158 vs 854 requests per connection
//!   in the same run).
//! - **macOS and Windows** do not distribute at all — one listener, so one
//!   accepting shard — and without placement the server would use one core.
//!
//! So whichever shard accepts a connection looks at every shard's load (open
//! connections plus those being handed to it) and, if another holds fewer,
//! hands the socket over before any task exists for it. It is one look at a
//! dozen atomics per accept and one cross-thread wake per hand-off; a
//! connection is placed once and never moves after.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use rt_core::{MailboxReceiver, MailboxSender, TrySendError};

use crate::activity::Tracker;

/// A connection accepted on one shard, travelling to another.
pub(crate) type Handoff = mio::net::TcpStream;

/// How many hand-offs may wait in one shard's inbox before the sender keeps
/// the connection itself (backpressure: that shard is behind).
const INBOX: usize = 1024;

struct Slot {
    /// The shard's own connection count, published when it starts.
    tracker: OnceLock<Arc<Tracker>>,
    /// Connections handed to this shard and not yet adopted.
    incoming: AtomicUsize,
    inbox: MailboxSender<Handoff>,
}

/// Every shard's load and inbox, shared by all of them.
#[derive(Clone)]
pub(crate) struct Placement {
    slots: Arc<[Slot]>,
}

impl Placement {
    pub(crate) fn new(shards: usize) -> (Self, Vec<MailboxReceiver<Handoff>>) {
        let (slots, receivers): (Vec<_>, Vec<_>) = (0..shards)
            .map(|_| {
                let (inbox, rx) = rt_core::mailbox(INBOX);
                (
                    Slot {
                        tracker: OnceLock::new(),
                        incoming: AtomicUsize::new(0),
                        inbox,
                    },
                    rx,
                )
            })
            .unzip();
        (Self { slots: slots.into() }, receivers)
    }

    /// Shard `index` is up: its connection count can be read from now on.
    pub(crate) fn publish(&self, index: usize, tracker: Arc<Tracker>) {
        let _ = self.slots[index].tracker.set(tracker);
    }

    /// A shard that has not started yet takes nothing.
    fn load(&self, index: usize) -> Option<usize> {
        let slot = &self.slots[index];
        let tracker = slot.tracker.get()?;
        Some(tracker.active() + slot.incoming.load(Ordering::Acquire))
    }

    /// Where a connection accepted on shard `here` should be served: the
    /// least-loaded shard below `limit`, if it holds fewer than `here` does.
    /// Ties stay put (a hand-off costs a wake; an equal shard gains nothing).
    pub(crate) fn choose(&self, here: usize, limit: usize) -> Option<usize> {
        let mine = self.load(here).unwrap_or(0);
        let n = self.slots.len();
        let mut best: Option<(usize, usize)> = None;
        // Scan from the next shard on, so equal loads spread rather than all
        // landing on shard 0.
        for step in 1..n {
            let j = (here + step) % n;
            let Some(load) = self.load(j) else { continue };
            if load < limit && best.map_or(true, |(_, b)| load < b) {
                best = Some((j, load));
            }
        }
        best.filter(|&(_, load)| load < mine).map(|(j, _)| j)
    }

    /// Hand `stream` to shard `to`. On failure (inbox full, shard gone) the
    /// stream comes back and the caller serves it.
    pub(crate) fn hand_off(&self, to: usize, stream: Handoff) -> Result<(), Handoff> {
        let slot = &self.slots[to];
        slot.incoming.fetch_add(1, Ordering::AcqRel);
        match slot.inbox.try_send(stream) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(s) | TrySendError::Closed(s)) => {
                slot.incoming.fetch_sub(1, Ordering::AcqRel);
                Err(s)
            }
        }
    }

    /// Shard `index` adopted one handed-off connection.
    pub(crate) fn adopted(&self, index: usize) {
        self.slots[index].incoming.fetch_sub(1, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::activity::ActivityGuard;

    struct Setup {
        placement: Placement,
        inboxes: Vec<MailboxReceiver<Handoff>>,
        _held: Vec<ActivityGuard>,
    }

    /// Shards with `loads[i]` open connections each, all started.
    fn shards(loads: &[usize]) -> Setup {
        let (placement, inboxes) = Placement::new(loads.len());
        let mut held = Vec::new();
        for (i, &n) in loads.iter().enumerate() {
            let tracker = Arc::new(Tracker::default());
            held.extend((0..n).map(|_| tracker.enter()));
            placement.publish(i, tracker);
        }
        Setup { placement, inboxes, _held: held }
    }

    #[test]
    fn a_connection_goes_to_the_least_loaded_shard_and_ties_stay_put() {
        let s = shards(&[5, 2, 7, 1]);
        assert_eq!(s.placement.choose(0, usize::MAX), Some(3));
        assert_eq!(s.placement.choose(3, usize::MAX), None, "already the least loaded");
        let s = shards(&[2, 2, 2]);
        assert_eq!(s.placement.choose(1, usize::MAX), None, "a tie stays put");
        let s = shards(&[3, 1, 1, 1]);
        assert_eq!(s.placement.choose(2, usize::MAX), None);
        assert_eq!(s.placement.choose(0, usize::MAX), Some(1), "the scan starts after `here`");
    }

    #[test]
    fn full_and_unstarted_shards_are_skipped() {
        let s = shards(&[5, 1, 3]);
        assert_eq!(s.placement.choose(0, 2), Some(1));
        assert_eq!(s.placement.choose(0, 1), None, "every other shard is at the limit");
        let (p, _rx) = Placement::new(3);
        p.publish(0, Arc::new(Tracker::default()));
        assert_eq!(p.choose(0, usize::MAX), None, "shards 1 and 2 have not started");
    }

    #[test]
    fn a_hand_off_counts_until_adopted_and_a_closed_inbox_returns_the_stream() {
        let mut s = shards(&[3, 0, 0]);
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let connect = || mio::net::TcpStream::from_std(std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap());
        assert_eq!(s.placement.choose(0, usize::MAX), Some(1));
        s.placement.hand_off(1, connect()).unwrap();
        assert_eq!(s.placement.load(1), Some(1), "in flight counts against the target");
        assert_eq!(s.placement.choose(0, usize::MAX), Some(2), "so the next goes elsewhere");
        s.placement.adopted(1);
        assert_eq!(s.placement.load(1), Some(0));
        drop(s.inboxes.remove(2));
        assert!(s.placement.hand_off(2, connect()).is_err(), "a stopped shard's inbox hands it back");
        assert_eq!(s.placement.load(2), Some(0), "and does not count it");
    }
}
