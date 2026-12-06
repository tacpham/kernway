//! Find tasks that hold a shard without yielding.
//!
//! A shard runs many tasks on one thread, so a task that blocks — a synchronous
//! file read, a CPU-heavy loop, a `std::thread::sleep`, a nested `block_on` —
//! stalls every other connection on that shard for as long as it runs. Nothing
//! fails; latency just climbs. This module makes it visible.
//!
//! **How it is measured.** Reading the clock around every poll would cost more
//! than the poll itself (`Instant::now` ≈ 17ns against a ≈ 27ns poll). Instead
//! each executor publishes a counter as each poll starts — one plain store, no
//! clock — and marks itself idle when it goes to sleep or stops being driven.
//! One watchdog thread samples every counter every `threshold / 2`. A counter
//! that is not idle and has not moved across samples is a poll that has run
//! at least that long:
//!
//! ```text
//!  shard:     ─poll─┼─poll─┼────────── slow poll ──────────┼─poll─┤ sleep
//!  published:   r1    r2    r3                             r4      idle
//!  watchdog:  ·     ·    · (r3) · (r3) · (r3) · (r3) ·  (r4) → report
//! ```
//!
//! The reported duration is accurate to within its `resolution`: the time
//! between the samples on either side of the poll's start and end. That is
//! about one sampling interval, unless the watchdog thread itself was held
//! off the CPU (a loaded machine), and then the report says so.
//! A poll that never returns (a hung shard) is reported once it passes
//! [`HANG_REPORT_AFTER`], while it is still stuck, then again when (if) it ends.
//!
//! Off until [`watch_slow_polls`] is called, and only executors created after
//! that call are watched — start it before the shards. The per-poll store
//! costs the same either way (one relaxed store).

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

/// A poll still running after this long is reported before it ends.
pub const HANG_REPORT_AFTER: Duration = Duration::from_secs(1);

/// One poll that ran for at least the watchdog's threshold.
#[derive(Debug, Clone)]
pub struct SlowPoll {
    /// Name of the thread (shard) it ran on, or `"unnamed"`.
    pub thread: String,
    /// How long it ran, as sampled.
    pub duration: Duration,
    /// How far `duration` may be from the truth, either way: the sampling
    /// gaps around the poll's start and end. About one sampling interval
    /// normally; more when the watchdog thread was held off the CPU.
    pub resolution: Duration,
    /// `false` when the poll is still running: it passed
    /// [`HANG_REPORT_AFTER`] and has not returned yet.
    pub finished: bool,
}

/// One executor's poll counter, published as `epoch * 2` while a poll runs
/// and `epoch * 2 + 1` (odd) while the executor is idle.
pub(crate) struct Beat {
    epoch: AtomicU64,
    thread: String,
}

impl Beat {
    /// A counter for the executor on the current thread; watched if the
    /// watchdog is running. Without it, nothing is registered (an executor
    /// made per request in a test or a bench costs no lock).
    pub(crate) fn register() -> Arc<Beat> {
        if !WATCHING.load(Ordering::Acquire) {
            return Arc::new(Beat {
                epoch: AtomicU64::new(1), // idle until its first poll
                thread: String::new(),
            });
        }
        let beat = Arc::new(Beat {
            epoch: AtomicU64::new(1), // idle until its first poll
            thread: std::thread::current().name().unwrap_or("unnamed").to_string(),
        });
        let mut beats = registry().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        beats.retain(|b| b.strong_count() > 0);
        beats.push(Arc::downgrade(&beat));
        beat
    }

    /// Poll number `epoch` has started.
    #[inline]
    pub(crate) fn publish_running(&self, epoch: u64) {
        self.epoch.store(epoch.wrapping_mul(2), Ordering::Relaxed);
    }

    /// No poll is running (the last was number `epoch`).
    pub(crate) fn publish_idle(&self, epoch: u64) {
        self.epoch.store(epoch.wrapping_mul(2) | 1, Ordering::Relaxed);
    }
}

/// Set once the watchdog thread is running.
static WATCHING: AtomicBool = AtomicBool::new(false);

fn registry() -> &'static Mutex<Vec<Weak<Beat>>> {
    // Lock: a shard registers once at start; the watchdog thread reads it
    // on its own period, never on a request.
    static BEATS: OnceLock<Mutex<Vec<Weak<Beat>>>> = OnceLock::new();
    BEATS.get_or_init(Mutex::default)
}

/// Report every poll that runs for `threshold` or longer to `report`, from a
/// background thread. Call once, at startup; later calls do nothing and
/// return `false`.
///
/// `report` runs on the watchdog thread, never on a shard, so it may log or
/// take a lock freely — but it should return quickly, or it delays the next
/// sample.
pub fn watch_slow_polls(threshold: Duration, report: fn(&SlowPoll)) -> bool {
    static STARTED: OnceLock<()> = OnceLock::new();
    if STARTED.set(()).is_err() {
        return false;
    }
    let interval = (threshold / 2).max(Duration::from_millis(1));
    let started = std::thread::Builder::new()
        .name("rt-watchdog".into())
        .spawn(move || watch(threshold, interval, report))
        .is_ok();
    WATCHING.store(started, Ordering::Release);
    started
}

/// What the watchdog last saw of one counter.
struct Seen {
    beat: Weak<Beat>,
    epoch: u64,
    /// When `epoch` was first seen.
    since: Instant,
    /// The sample before `since`: `epoch` began somewhere in between.
    before: Instant,
    /// The last sample that still found `epoch`.
    last: Instant,
    reported_hang: bool,
    /// The executor's thread, kept to report a poll whose executor is gone.
    thread: String,
}

fn watch(threshold: Duration, interval: Duration, report: fn(&SlowPoll)) {
    let mut seen: Vec<Seen> = Vec::new();
    let mut prev = Instant::now();
    loop {
        std::thread::sleep(interval);
        let now = Instant::now();
        // Pick up executors created since the last sample; forget dead ones.
        {
            let beats = registry().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            for beat in beats.iter() {
                if !seen.iter().any(|s| s.beat.ptr_eq(beat)) {
                    if let Some(b) = beat.upgrade() {
                        seen.push(Seen {
                            beat: beat.clone(),
                            epoch: b.epoch.load(Ordering::Relaxed),
                            since: now,
                            before: prev,
                            last: now,
                            reported_hang: false,
                            thread: b.thread.clone(),
                        });
                    }
                }
            }
        }
        check(&mut seen, now, threshold, report);
        prev = now;
    }
}

/// One sample: compare every counter with what was seen last time and report
/// the polls that ran `threshold` or longer.
fn check(seen: &mut Vec<Seen>, now: Instant, threshold: Duration, report: fn(&SlowPoll)) {
    seen.retain_mut(|s| {
        let Some(beat) = s.beat.upgrade() else {
            // The executor is gone, so the poll seen last has ended. When
            // the watchdog slept past that end (a loaded machine), report
            // it now rather than lose it: it ran at least `last - since`.
            let ran = s.last.duration_since(s.since);
            if s.epoch % 2 == 0 && ran >= threshold {
                // It ended somewhere between `last` and its executor's drop,
                // which this sample at `now` follows.
                let resolution = s.since.duration_since(s.before) + now.duration_since(s.last);
                report(&SlowPoll { thread: std::mem::take(&mut s.thread), duration: ran, resolution, finished: true });
            }
            return false;
        };
        let epoch = beat.epoch.load(Ordering::Relaxed);
        let running = now.duration_since(s.since);
        let was_in_poll = s.epoch % 2 == 0;
        if epoch == s.epoch {
            if was_in_poll && !s.reported_hang && running >= HANG_REPORT_AFTER {
                s.reported_hang = true;
                report(&SlowPoll {
                    thread: beat.thread.clone(),
                    duration: running,
                    resolution: s.since.duration_since(s.before),
                    finished: false,
                });
            }
            s.last = now;
            return true;
        }
        // The counter moved: the poll seen last time has ended. It ran at
        // least `last - since`: when a single sample saw it (`last == since`,
        // the watchdog held off the CPU across its whole span), nothing shows
        // it was slow, and a quick poll that a late sample happened to catch
        // would be reported as long as the watchdog's own delay.
        if was_in_poll && s.last > s.since && running >= threshold {
            report(&SlowPoll {
                thread: beat.thread.clone(),
                duration: running,
                resolution: s.since.duration_since(s.before) + now.duration_since(s.last),
                finished: true,
            });
        }
        s.epoch = epoch;
        s.before = s.last;
        s.since = now;
        s.last = now;
        s.reported_hang = false;
        true
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    static REPORTS: Mutex<Vec<SlowPoll>> = Mutex::new(Vec::new());

    fn record(p: &SlowPoll) {
        REPORTS.lock().unwrap().push(p.clone());
    }

    #[test]
    fn a_slow_poll_whose_executor_is_gone_before_the_next_sample_is_still_reported() {
        let t0 = Instant::now();
        let ms = Duration::from_millis;
        let beat = Arc::new(Beat { epoch: AtomicU64::new(2), thread: "gone-shard".into() });
        let mut seen = vec![Seen { beat: Arc::downgrade(&beat), epoch: 2, since: t0, before: t0, last: t0, reported_hang: false, thread: "gone-shard".into() }];
        // Samples while the poll runs (the counter does not move)…
        check(&mut seen, t0 + ms(25), ms(50), record);
        check(&mut seen, t0 + ms(180), ms(50), record);
        assert!(REPORTS.lock().unwrap().is_empty(), "still running, under the hang limit");
        // …then the watchdog oversleeps past the poll's end and the executor's drop.
        drop(beat);
        check(&mut seen, t0 + ms(900), ms(50), record);
        assert!(seen.is_empty());
        let reports = REPORTS.lock().unwrap().clone();
        assert_eq!(reports.len(), 1, "{reports:?}");
        assert!(reports[0].finished && reports[0].thread == "gone-shard");
        assert_eq!(reports[0].duration, ms(180), "the last sample that saw it running");
        assert_eq!(reports[0].resolution, ms(720), "it may have run until the sample that found it gone");
    }

    static SEEN_ONCE: Mutex<Vec<SlowPoll>> = Mutex::new(Vec::new());

    fn record_seen_once(p: &SlowPoll) {
        SEEN_ONCE.lock().unwrap().push(p.clone());
    }

    /// A late sample (the watchdog held off the CPU) catches a poll once and
    /// finds it over by the next: nothing shows it was slow, so it is not
    /// reported. Seen running at two samples, it is.
    #[test]
    fn a_poll_seen_by_one_late_sample_only_is_not_reported_as_slow() {
        let t0 = Instant::now();
        let ms = Duration::from_millis;
        let beat = Arc::new(Beat { epoch: AtomicU64::new(1), thread: "busy-shard".into() });
        let mut seen = vec![Seen { beat: Arc::downgrade(&beat), epoch: 1, since: t0, before: t0, last: t0, reported_hang: false, thread: "busy-shard".into() }];
        // A poll starts; one sample finds it…
        beat.epoch.store(2, Ordering::Relaxed);
        check(&mut seen, t0 + ms(25), ms(50), record_seen_once);
        // …and the next comes 148ms late, to find the executor moved on.
        beat.epoch.store(5, Ordering::Relaxed);
        check(&mut seen, t0 + ms(173), ms(50), record_seen_once);
        assert!(SEEN_ONCE.lock().unwrap().is_empty(), "{:?}", SEEN_ONCE.lock().unwrap());
        // A poll seen at two samples and gone at a third is reported.
        beat.epoch.store(6, Ordering::Relaxed);
        check(&mut seen, t0 + ms(198), ms(50), record_seen_once);
        check(&mut seen, t0 + ms(223), ms(50), record_seen_once);
        check(&mut seen, t0 + ms(248), ms(50), record_seen_once);
        beat.epoch.store(7, Ordering::Relaxed);
        check(&mut seen, t0 + ms(273), ms(50), record_seen_once);
        let reports = SEEN_ONCE.lock().unwrap().clone();
        assert_eq!(reports.len(), 1, "{reports:?}");
        assert_eq!(reports[0].duration, ms(75));
    }
}
