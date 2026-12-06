//! # kernway-scheduler
//!
//! Scheduled jobs for Kernway ([KEP-0012]): cron expressions evaluated in a real time
//! zone, fixed-rate jobs, one scheduler per process (it runs on one shard, so a job
//! never runs once per core), and an optional lease ([`JobLock`]) so that across
//! instances each occurrence runs once.
//!
//! ```rust,ignore
//! let shop = Zone::named("America/Phoenix")?;
//! let scheduler = Scheduler::new()
//!     .cron("close-day", Cron::parse("0 2 * * *")?.in_zone(shop), || async { close_day().await })
//!     .every("retry-webhooks", Duration::from_secs(30), || async { retry().await })
//!     .with_lock(Arc::new(shared_lock));
//! rt_core::spawn(scheduler.run(shutdown));          // kernway-server does this on shard 0
//! ```
//!
//! - **Missed runs are not caught up**: after downtime the next run is the next one due.
//! - **No overlap**: a run still going when the next is due makes that one skip (logged).
//! - **Failures and panics** are logged; the job keeps its schedule.
//! - **Shutdown** stops new runs; runs in progress are separate tasks the shard's drain
//!   waits for.
//! - **`every` is aligned to the Unix epoch** (every 30 s fires at :00 and :30), so every
//!   instance agrees on the occurrence — which is what the lease is keyed by.
//!
//! - **Metrics** (feature `metrics`): [`Scheduler::metrics`] registers
//!   `kernway_scheduler_run_seconds{job, outcome}` (outcome `ok`, `failed`,
//!   `panicked`), `kernway_scheduler_skipped_total{job, reason}` (`overlap`,
//!   `other_instance`, `lock_error`) and
//!   `kernway_scheduler_last_success_timestamp_seconds{job}`. kernway-server's
//!   `.metrics(path)` turns them on for its scheduler.
//!
//! [KEP-0012]: https://github.com/tacpham/kernway/blob/main/docs/kep/0012-scheduled-jobs.md

pub mod cron;
pub mod zone;

use std::cell::Cell;
use std::collections::HashMap;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub use cron::{Cron, CronSchedule};
pub use rt_core::Shutdown;
pub use zone::Zone;

/// A boxed future, as job locks return.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

/// The longest the scheduler sleeps before looking at the clock again, so a wall-clock
/// jump (NTP, a machine waking) is noticed.
const MAX_SLEEP: Duration = Duration::from_secs(60);

/// When a job runs.
#[derive(Debug, Clone)]
pub enum Schedule {
    /// A cron expression in a zone.
    Cron(CronSchedule),
    /// Every `period`, aligned to the Unix epoch.
    Every(Duration),
}

impl Schedule {
    /// The first occurrence strictly after `after` (Unix seconds).
    #[must_use]
    pub fn next_after(&self, after: i64) -> Option<i64> {
        match self {
            Schedule::Cron(c) => c.next_after(after),
            Schedule::Every(period) => {
                let p = i64::try_from(period.as_secs()).unwrap_or(i64::MAX).max(1);
                Some((after.div_euclid(p) + 1) * p)
            }
        }
    }

    fn default_lease(&self) -> Duration {
        match self {
            Schedule::Every(p) => (*p).max(Duration::from_secs(1)),
            Schedule::Cron(_) => Duration::from_secs(600),
        }
    }
}

/// A lease store shared by every instance, so each occurrence of a job runs on one.
///
/// `try_acquire(key, until)` must atomically take `key` if nobody holds it (or the
/// holder's lease has passed), until `until`. Keys name one occurrence
/// (`close-day@1796263200`); leases are never released early, so an instance whose
/// clock runs a little behind cannot run an occurrence another already ran.
pub trait JobLock: Send + Sync {
    /// Take `key` until `until`; `Ok(false)` if another instance holds it.
    fn try_acquire<'a>(&'a self, key: &'a str, until: SystemTime) -> BoxFuture<'a, Result<bool, String>>;
}

/// An in-process [`JobLock`] — for tests and single-instance apps.
#[derive(Debug, Default)]
pub struct MemoryJobLock {
    held: Mutex<HashMap<String, SystemTime>>,
}

impl MemoryJobLock {
    /// An empty lock table.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

impl JobLock for MemoryJobLock {
    fn try_acquire<'a>(&'a self, key: &'a str, until: SystemTime) -> BoxFuture<'a, Result<bool, String>> {
        Box::pin(async move {
            let now = SystemTime::now();
            let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
            held.retain(|_, until| *until > now);
            if held.contains_key(key) {
                return Ok(false);
            }
            held.insert(key.to_string(), until);
            Ok(true)
        })
    }
}

type RunFn = Arc<dyn Fn() -> BoxFuture<'static, Result<(), String>> + Send + Sync>;

/// One registered job.
#[derive(Clone)]
struct Job {
    name: String,
    schedule: Schedule,
    lease: Option<Duration>,
    run: RunFn,
}

/// The jobs of one process ([crate docs](crate)). `Send + Sync`, so it can be built on
/// the main thread and handed to the shard that runs it.
#[derive(Clone, Default)]
pub struct Scheduler {
    jobs: Vec<Job>,
    lock: Option<Arc<dyn JobLock>>,
    #[cfg(feature = "metrics")]
    metrics: Option<Arc<Metrics>>,
}

/// What [`Scheduler::metrics`] registered.
#[cfg(feature = "metrics")]
struct Metrics {
    runs: kernway_metrics::HistogramVec,
    skipped: kernway_metrics::CounterVec,
    last_success: kernway_metrics::GaugeVec,
}

/// Where a run's outcome is reported: the metrics if any, else nowhere.
#[derive(Clone, Default)]
struct Report {
    #[cfg(feature = "metrics")]
    metrics: Option<Arc<Metrics>>,
}

impl Report {
    #[allow(unused_variables)]
    fn ran(&self, job: &str, outcome: &str, took: Duration) {
        #[cfg(feature = "metrics")]
        if let Some(m) = &self.metrics {
            m.runs.with(&[job, outcome]).record_duration(took);
            if outcome == "ok" {
                m.last_success.with(&[job]).set(now_secs());
            }
        }
    }

    #[allow(unused_variables)]
    fn skipped(&self, job: &str, reason: &str) {
        #[cfg(feature = "metrics")]
        if let Some(m) = &self.metrics {
            m.skipped.with(&[job, reason]).inc();
        }
    }
}

impl Scheduler {
    /// No jobs yet.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Run `job` on a cron schedule.
    #[must_use]
    pub fn cron<F, Fut>(self, name: &str, schedule: CronSchedule, job: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), String>> + 'static,
    {
        self.add(name, Schedule::Cron(schedule), job)
    }

    /// Run `job` every `period` (fixed rate, aligned to the Unix epoch).
    #[must_use]
    pub fn every<F, Fut>(self, name: &str, period: Duration, job: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), String>> + 'static,
    {
        self.add(name, Schedule::Every(period), job)
    }

    /// Register a job with any [`Schedule`].
    #[must_use]
    pub fn add<F, Fut>(mut self, name: &str, schedule: Schedule, job: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), String>> + 'static,
    {
        self.jobs.push(Job { name: name.to_string(), schedule, lease: None, run: Arc::new(move || Box::pin(job())) });
        self
    }

    /// How long the last-added job's lease lasts (default: its period, or 10 minutes for
    /// cron). Only matters with a [`JobLock`].
    #[must_use]
    pub fn lease(mut self, lease: Duration) -> Self {
        if let Some(job) = self.jobs.last_mut() {
            job.lease = Some(lease);
        }
        self
    }

    /// Share occurrences across instances through `lock`.
    #[must_use]
    pub fn with_lock(mut self, lock: Arc<dyn JobLock>) -> Self {
        self.lock = Some(lock);
        self
    }

    /// Report runs, skips and the last success of each job on `registry` (see
    /// the [crate docs](crate)).
    ///
    /// # Panics
    /// If `registry` already has one of these names registered differently.
    #[cfg(feature = "metrics")]
    #[must_use]
    pub fn metrics(mut self, registry: &kernway_metrics::Registry) -> Self {
        let conflict = |name: &str| format!("{name} is registered differently in this registry");
        self.metrics = Some(Arc::new(Metrics {
            runs: registry
                .histogram_vec(
                    "kernway_scheduler_run_seconds",
                    "How long scheduled jobs ran, by job and outcome (ok, failed, panicked).",
                    &["job", "outcome"],
                    kernway_metrics::HistogramConfig::latency_seconds(),
                )
                .unwrap_or_else(|_| panic!("{}", conflict("kernway_scheduler_run_seconds"))),
            skipped: registry
                .counter_vec(
                    "kernway_scheduler_skipped_total",
                    "Occurrences not run here, by job and reason (overlap, other_instance, lock_error).",
                    &["job", "reason"],
                )
                .unwrap_or_else(|_| panic!("{}", conflict("kernway_scheduler_skipped_total"))),
            last_success: registry
                .gauge_vec("kernway_scheduler_last_success_timestamp_seconds", "When each job last ran without error (Unix seconds).", &["job"])
                .unwrap_or_else(|_| panic!("{}", conflict("kernway_scheduler_last_success_timestamp_seconds"))),
        }));
        self
    }

    fn report(&self) -> Report {
        Report {
            #[cfg(feature = "metrics")]
            metrics: self.metrics.clone(),
        }
    }

    /// The registered job names.
    #[must_use]
    pub fn job_names(&self) -> Vec<&str> {
        self.jobs.iter().map(|j| j.name.as_str()).collect()
    }

    /// Whether no job is registered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.jobs.is_empty()
    }

    /// Run the jobs until `shutdown` triggers. Must be spawned on an rt-core executor;
    /// each run is spawned as its own task on the same shard.
    pub async fn run(self, shutdown: Shutdown) {
        let report = self.report();
        let mut state: Vec<(Job, Option<i64>, Rc<Cell<bool>>)> = self
            .jobs
            .into_iter()
            .map(|job| {
                let next = job.schedule.next_after(now_secs());
                if next.is_none() {
                    kernway_log::warn!(target: "kernway_scheduler", "job {}: its schedule never fires", job.name);
                }
                (job, next, Rc::new(Cell::new(false)))
            })
            .collect();
        loop {
            let now = now_secs();
            for (job, next, running) in &mut state {
                let Some(due) = *next else { continue };
                if due > now {
                    continue;
                }
                // The next occurrence after now: missed ones are not caught up.
                *next = job.schedule.next_after(now.max(due));
                if running.get() {
                    kernway_log::warn!(target: "kernway_scheduler", "job {}: previous run still going, skipping the {due} run", job.name);
                    report.skipped(&job.name, "overlap");
                    continue;
                }
                rt_core::spawn(run_once(job.clone(), due, self.lock.clone(), Rc::clone(running), report.clone()));
            }
            let wake = state.iter().filter_map(|(_, next, _)| *next).min();
            let nap = wake.map_or(MAX_SLEEP, |w| Duration::from_secs(u64::try_from(w - now_secs()).unwrap_or(0)).min(MAX_SLEEP));
            if rt_core::until_shutdown(&shutdown, rt_core::sleep(nap.max(Duration::from_millis(10)))).await.is_none() {
                break;
            }
        }
    }
}

/// One occurrence: take the lease (if any), run, log the outcome.
async fn run_once(job: Job, due: i64, lock: Option<Arc<dyn JobLock>>, running: Rc<Cell<bool>>, report: Report) {
    running.set(true);
    struct Done(Rc<Cell<bool>>);
    impl Drop for Done {
        fn drop(&mut self) {
            self.0.set(false);
        }
    }
    let _done = Done(running);
    if let Some(lock) = lock {
        let key = format!("{}@{due}", job.name);
        let lease = job.lease.unwrap_or_else(|| job.schedule.default_lease());
        let until = UNIX_EPOCH + Duration::from_secs(u64::try_from(due).unwrap_or(0)) + lease;
        match lock.try_acquire(&key, until).await {
            Ok(true) => {}
            Ok(false) => {
                kernway_log::debug!(target: "kernway_scheduler", "job {}: occurrence {due} taken by another instance", job.name);
                report.skipped(&job.name, "other_instance");
                return;
            }
            Err(e) => {
                kernway_log::warn!(target: "kernway_scheduler", "job {}: lock unavailable ({e}); skipping occurrence {due}", job.name);
                report.skipped(&job.name, "lock_error");
                return;
            }
        }
    }
    let started = std::time::Instant::now();
    let outcome = match (CatchUnwind { inner: (job.run)() }).await {
        Ok(Ok(())) => {
            kernway_log::debug!(target: "kernway_scheduler", "job {} ran in {:?}", job.name, started.elapsed());
            "ok"
        }
        Ok(Err(e)) => {
            kernway_log::warn!(target: "kernway_scheduler", "job {} failed: {e}", job.name);
            "failed"
        }
        Err(()) => {
            kernway_log::error!(target: "kernway_scheduler", "job {} panicked", job.name);
            "panicked"
        }
    };
    report.ran(&job.name, outcome, started.elapsed());
}

/// Turns a panic while polling into `Err(())`, so one bad job cannot take the shard down.
struct CatchUnwind<T> {
    inner: BoxFuture<'static, T>,
}

impl<T> Future for CatchUnwind<T> {
    type Output = Result<T, ()>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let inner = &mut self.inner;
        match std::panic::catch_unwind(AssertUnwindSafe(|| inner.as_mut().poll(cx))) {
            Ok(Poll::Ready(v)) => Poll::Ready(Ok(v)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(_) => Poll::Ready(Err(())),
        }
    }
}

fn now_secs() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn every_is_aligned_to_the_epoch() {
        let s = Schedule::Every(Duration::from_secs(30));
        assert_eq!(s.next_after(100), Some(120));
        assert_eq!(s.next_after(120), Some(150));
        assert_eq!(s.next_after(119), Some(120));
    }

    /// Drive a scheduler for `for_how_long` on a real executor, then shut it down.
    fn drive(scheduler: Scheduler, for_how_long: Duration) {
        let shutdown = Shutdown::new();
        let ex = rt_core::Executor::new().unwrap();
        let stop = shutdown.clone();
        ex.block_on(async move {
            rt_core::spawn(scheduler.run(shutdown));
            rt_core::sleep(for_how_long).await;
            stop.trigger();
            rt_core::sleep(Duration::from_millis(50)).await;
        })
        .unwrap();
    }

    #[test]
    fn jobs_run_on_schedule_and_failures_and_panics_do_not_stop_them() {
        let ok = Arc::new(AtomicUsize::new(0));
        let failing = Arc::new(AtomicUsize::new(0));
        let panicking = Arc::new(AtomicUsize::new(0));
        let (o, f, p) = (ok.clone(), failing.clone(), panicking.clone());
        let s = Scheduler::new()
            .every("ok", Duration::from_secs(1), move || {
                o.fetch_add(1, Ordering::SeqCst);
                async { Ok(()) }
            })
            .every("failing", Duration::from_secs(1), move || {
                f.fetch_add(1, Ordering::SeqCst);
                async { Err("boom".to_string()) }
            })
            .every("panicking", Duration::from_secs(1), move || {
                p.fetch_add(1, Ordering::SeqCst);
                async {
                    if true {
                        panic!("job panic");
                    }
                    Ok(())
                }
            });
        drive(s, Duration::from_millis(2_600));
        for (name, n) in [("ok", &ok), ("failing", &failing), ("panicking", &panicking)] {
            let n = n.load(Ordering::SeqCst);
            assert!((2..=3).contains(&n), "{name} ran {n} times in 2.6 s");
        }
    }

    #[cfg(feature = "metrics")]
    #[test]
    fn metrics_count_runs_by_outcome_and_skips() {
        let registry = kernway_metrics::Registry::new();
        let s = Scheduler::new()
            .every("ok", Duration::from_secs(1), || async { Ok(()) })
            .every("failing", Duration::from_secs(1), || async { Err("boom".to_string()) })
            .every("slow", Duration::from_secs(1), || async {
                rt_core::sleep(Duration::from_millis(1_500)).await;
                Ok(())
            })
            .metrics(&registry);
        drive(s, Duration::from_millis(2_300));
        let text = kernway_metrics::exposition(&registry);
        for needle in [
            "kernway_scheduler_run_seconds_count{job=\"ok\",outcome=\"ok\"}",
            "kernway_scheduler_run_seconds_count{job=\"failing\",outcome=\"failed\"}",
            "kernway_scheduler_skipped_total{job=\"slow\",reason=\"overlap\"}",
            "kernway_scheduler_last_success_timestamp_seconds{job=\"ok\"}",
        ] {
            assert!(text.contains(needle), "missing {needle} in:\n{text}");
        }
        assert!(!text.contains("kernway_scheduler_last_success_timestamp_seconds{job=\"failing\"}"), "{text}");
    }

    #[test]
    fn a_run_still_going_makes_the_next_one_skip() {
        let starts = Arc::new(AtomicUsize::new(0));
        let s2 = starts.clone();
        let s = Scheduler::new().every("slow", Duration::from_secs(1), move || {
            s2.fetch_add(1, Ordering::SeqCst);
            async {
                rt_core::sleep(Duration::from_millis(2_500)).await;
                Ok(())
            }
        });
        drive(s, Duration::from_millis(2_900));
        // Occurrences at t≈1, 2, 3: the 2 and 3 ones find the first still running.
        assert_eq!(starts.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn with_a_shared_lock_each_occurrence_runs_on_one_instance() {
        let lock: Arc<dyn JobLock> = Arc::new(MemoryJobLock::new());
        let runs = Arc::new(AtomicUsize::new(0));
        // Three "instances", each its own thread and executor, sharing the lock.
        std::thread::scope(|s| {
            for _ in 0..3 {
                let (lock, runs) = (lock.clone(), runs.clone());
                s.spawn(move || {
                    let sched = Scheduler::new()
                        .every("tick", Duration::from_secs(1), move || {
                            runs.fetch_add(1, Ordering::SeqCst);
                            async { Ok(()) }
                        })
                        .with_lock(lock);
                    drive(sched, Duration::from_millis(2_600));
                });
            }
        });
        let n = runs.load(Ordering::SeqCst);
        assert!((2..=3).contains(&n), "{n} runs across three instances in 2.6 s (one per occurrence)");
    }

    #[test]
    fn memory_lock_leases_expire() {
        let lock = MemoryJobLock::new();
        let ex = rt_core::Executor::new().unwrap();
        ex.block_on(async {
            let soon = SystemTime::now() + Duration::from_millis(50);
            assert!(lock.try_acquire("a@1", soon).await.unwrap());
            assert!(!lock.try_acquire("a@1", soon).await.unwrap(), "held");
            assert!(lock.try_acquire("a@2", soon).await.unwrap(), "another occurrence is another key");
            rt_core::sleep(Duration::from_millis(80)).await;
            assert!(lock.try_acquire("a@1", soon).await.unwrap(), "expired");
        })
        .unwrap();
    }
}
