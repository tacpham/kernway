//! # kernway-resilience
//!
//! Policies for calls to things that fail: [`Retry`] (bounded attempts, exponential
//! backoff with full jitter, a predicate for which errors are worth retrying, an optional
//! deadline) and [`CircuitBreaker`] (stop calling a dependency that keeps failing, probe
//! it again after a pause). They wrap any `async` call — an HTTP request, a query, a
//! Redis command — and compose:
//!
//! ```rust,ignore
//! static PAYMENTS: LazyLock<CircuitBreaker> = LazyLock::new(|| CircuitBreaker::new(5, Duration::from_secs(30)));
//!
//! let charge = Retry::new(3)
//!     .backoff(Duration::from_millis(100), Duration::from_secs(2))
//!     .retry_if(|e: &CallError<HttpError>| e.is_transient())
//!     .run(|_attempt| PAYMENTS.call(|| http.post(url).json(&body).send()))
//!     .await?;
//! ```
//!
//! Waiting uses the runtime's timer (`rt_core::sleep`) — nothing blocks the shard. A
//! breaker is shared by every shard that calls the same dependency: its state is three
//! atomics, and the closed-path check only reads them (KEP-0010).

use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicU8, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Retry an async operation with exponential backoff and full jitter.
#[derive(Clone)]
pub struct Retry<E> {
    max_attempts: u32,
    base: Duration,
    cap: Duration,
    jitter: bool,
    deadline: Option<Instant>,
    retry_if: std::sync::Arc<dyn Fn(&E) -> bool + Send + Sync>,
}

impl<E> fmt::Debug for Retry<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Retry").field("max_attempts", &self.max_attempts).field("base", &self.base).field("cap", &self.cap).finish_non_exhaustive()
    }
}

impl<E> Retry<E> {
    /// At most `max_attempts` attempts in total (the first try included), 100 ms base
    /// backoff capped at 10 s, full jitter, every error retried.
    #[must_use]
    pub fn new(max_attempts: u32) -> Self {
        Self {
            max_attempts: max_attempts.max(1),
            base: Duration::from_millis(100),
            cap: Duration::from_secs(10),
            jitter: true,
            deadline: None,
            retry_if: std::sync::Arc::new(|_| true),
        }
    }

    /// Backoff before attempt `n + 1` is `min(cap, base × 2ⁿ⁻¹)` (then jittered).
    #[must_use]
    pub fn backoff(mut self, base: Duration, cap: Duration) -> Self {
        self.base = base;
        self.cap = cap.max(base);
        self
    }

    /// Turn jitter off (waits exactly the backoff — for tests, rarely in production:
    /// clients retrying in lockstep hit a recovering service together).
    #[must_use]
    pub fn without_jitter(mut self) -> Self {
        self.jitter = false;
        self
    }

    /// Only retry errors for which `pred` is true (a 503, a reset connection) — not a
    /// 400 or a constraint violation.
    #[must_use]
    pub fn retry_if(mut self, pred: impl Fn(&E) -> bool + Send + Sync + 'static) -> Self {
        self.retry_if = std::sync::Arc::new(pred);
        self
    }

    /// Give up rather than wait past `deadline` (a request's
    /// `kernway_server::Deadline::instant()`).
    #[must_use]
    pub fn deadline(mut self, deadline: Instant) -> Self {
        self.deadline = Some(deadline);
        self
    }

    /// The wait before attempt `attempt + 1` (attempt counted from 1), without jitter.
    #[must_use]
    pub fn delay_after(&self, attempt: u32) -> Duration {
        let factor = 1u32.checked_shl(attempt.saturating_sub(1)).unwrap_or(u32::MAX);
        self.base.saturating_mul(factor).min(self.cap)
    }

    /// Run `op(attempt)` (attempt counts from 1) until it succeeds, returns an error not
    /// worth retrying, the attempts run out, or the next wait would pass the deadline.
    /// Returns the last result.
    pub async fn run<T, F, Fut>(&self, mut op: F) -> Result<T, E>
    where
        F: FnMut(u32) -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        let mut attempt = 1;
        loop {
            let err = match op(attempt).await {
                Ok(v) => return Ok(v),
                Err(e) => e,
            };
            if attempt >= self.max_attempts || !(self.retry_if)(&err) {
                return Err(err);
            }
            let mut wait = self.delay_after(attempt);
            if self.jitter {
                // Full jitter: uniform in [0, wait].
                wait = wait.mul_f64(random_unit());
            }
            if self.deadline.is_some_and(|d| Instant::now() + wait >= d) {
                return Err(err);
            }
            rt_core::sleep(wait).await;
            attempt += 1;
        }
    }
}

/// A uniform value in `[0, 1)` from a per-thread xorshift (spread, not secrecy).
fn random_unit() -> f64 {
    thread_local! {
        static STATE: std::cell::Cell<u64> = std::cell::Cell::new({
            use std::hash::{BuildHasher, RandomState};
            RandomState::new().hash_one(std::thread::current().id()) | 1
        });
    }
    STATE.with(|s| {
        let mut x = s.get();
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        s.set(x);
        (x >> 11) as f64 / (1u64 << 53) as f64
    })
}

const CLOSED: u8 = 0;
const OPEN: u8 = 1;
const HALF_OPEN: u8 = 2;

/// The breaker's state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BreakerState {
    /// Calls go through; consecutive failures are counted.
    Closed,
    /// Calls fail fast until the pause is over.
    Open,
    /// One probe call is in flight; its outcome closes or reopens the breaker.
    HalfOpen,
}

/// The outcome of a call through a [`CircuitBreaker`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallError<E> {
    /// The breaker is open: the call was not made.
    Open,
    /// The call was made and failed.
    Failed(E),
}

impl<E: fmt::Display> fmt::Display for CallError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CallError::Open => f.write_str("circuit open: dependency is failing, call not made"),
            CallError::Failed(e) => e.fmt(f),
        }
    }
}

impl<E: fmt::Debug + fmt::Display> std::error::Error for CallError<E> {}

/// Stops calling a dependency after `threshold` consecutive failures, for `open_for`;
/// then lets one probe through: success closes it, failure opens it again.
///
/// `Send + Sync`; share one per dependency across every shard (an `Arc`, a `static`).
#[derive(Debug)]
pub struct CircuitBreaker {
    threshold: u32,
    open_for: Duration,
    state: AtomicU8,
    failures: AtomicU32,
    /// When the breaker last opened, in ms since the Unix epoch.
    opened_at: AtomicU64,
}

impl CircuitBreaker {
    /// Open after `threshold` consecutive failures; stay open for `open_for`.
    #[must_use]
    pub fn new(threshold: u32, open_for: Duration) -> Self {
        Self { threshold: threshold.max(1), open_for, state: AtomicU8::new(CLOSED), failures: AtomicU32::new(0), opened_at: AtomicU64::new(0) }
    }

    /// The current state.
    #[must_use]
    pub fn state(&self) -> BreakerState {
        match self.state.load(Ordering::Acquire) {
            OPEN => BreakerState::Open,
            HALF_OPEN => BreakerState::HalfOpen,
            _ => BreakerState::Closed,
        }
    }

    /// Make the call unless the breaker is open; record the outcome.
    pub async fn call<T, E, F, Fut>(&self, op: F) -> Result<T, CallError<E>>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        let probe = match self.state.load(Ordering::Acquire) {
            CLOSED => false,
            OPEN => {
                let since = now_ms().saturating_sub(self.opened_at.load(Ordering::Acquire));
                if u128::from(since) < self.open_for.as_millis() {
                    return Err(CallError::Open);
                }
                // The pause is over: one caller wins the probe, the rest still fail fast.
                if self.state.compare_exchange(OPEN, HALF_OPEN, Ordering::AcqRel, Ordering::Acquire).is_err() {
                    return Err(CallError::Open);
                }
                true
            }
            _ => return Err(CallError::Open), // a probe is already in flight
        };
        // A probe dropped mid-flight (cancelled) must not leave the breaker half-open.
        struct ProbeGuard<'a>(&'a CircuitBreaker, bool);
        impl Drop for ProbeGuard<'_> {
            fn drop(&mut self) {
                if self.1 {
                    self.0.trip();
                }
            }
        }
        let mut guard = ProbeGuard(self, probe);
        let outcome = op().await;
        guard.1 = false;
        match outcome {
            Ok(v) => {
                self.on_success();
                Ok(v)
            }
            Err(e) => {
                self.on_failure(probe);
                Err(CallError::Failed(e))
            }
        }
    }

    fn on_success(&self) {
        // Only write when there is something to reset: the closed, healthy path stays
        // read-only across cores.
        if self.failures.load(Ordering::Relaxed) != 0 {
            self.failures.store(0, Ordering::Relaxed);
        }
        if self.state.load(Ordering::Relaxed) != CLOSED {
            self.state.store(CLOSED, Ordering::Release);
        }
    }

    fn on_failure(&self, probe: bool) {
        if probe {
            self.trip();
            return;
        }
        let n = self.failures.fetch_add(1, Ordering::AcqRel) + 1;
        if n >= self.threshold {
            self.trip();
        }
    }

    fn trip(&self) {
        self.opened_at.store(now_ms(), Ordering::Release);
        self.state.store(OPEN, Ordering::Release);
        self.failures.store(0, Ordering::Relaxed);
    }
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    fn block<T>(f: impl Future<Output = T>) -> T {
        rt_core::Executor::new().unwrap().block_on(f).unwrap()
    }

    #[test]
    fn retry_until_success_with_growing_waits() {
        let calls = Cell::new(0);
        let started = Instant::now();
        let r: Result<&str, String> = block(Retry::new(5).backoff(Duration::from_millis(10), Duration::from_secs(1)).without_jitter().run(|attempt| {
            calls.set(attempt);
            async move { if attempt < 3 { Err(format!("fail {attempt}")) } else { Ok("done") } }
        }));
        assert_eq!(r, Ok("done"));
        assert_eq!(calls.get(), 3);
        assert!(started.elapsed() >= Duration::from_millis(30), "waited 10 + 20 ms");
    }

    #[test]
    fn retry_gives_up_after_the_last_attempt_or_a_permanent_error() {
        let calls = Cell::new(0);
        let r: Result<(), u16> = block(Retry::new(3).backoff(Duration::from_millis(1), Duration::from_millis(1)).run(|_| {
            calls.set(calls.get() + 1);
            async { Err(503) }
        }));
        assert_eq!((r, calls.get()), (Err(503), 3));
        calls.set(0);
        let r: Result<(), u16> = block(Retry::new(5).retry_if(|status: &u16| *status >= 500).run(|_| {
            calls.set(calls.get() + 1);
            async { Err(400) }
        }));
        assert_eq!((r, calls.get()), (Err(400), 1), "a 400 is not retried");
    }

    #[test]
    fn retry_respects_a_deadline() {
        let calls = Cell::new(0);
        let started = Instant::now();
        let r: Result<(), ()> = block(Retry::new(10).backoff(Duration::from_millis(200), Duration::from_secs(1)).without_jitter().deadline(Instant::now() + Duration::from_millis(100)).run(|_| {
            calls.set(calls.get() + 1);
            async { Err(()) }
        }));
        assert!(r.is_err());
        assert_eq!(calls.get(), 1, "the first wait would pass the deadline");
        assert!(started.elapsed() < Duration::from_millis(100));
    }

    #[test]
    fn backoff_is_exponential_and_capped() {
        let r: Retry<()> = Retry::new(10).backoff(Duration::from_millis(100), Duration::from_millis(500));
        let waits: Vec<u128> = (1..=5).map(|a| r.delay_after(a).as_millis()).collect();
        assert_eq!(waits, [100, 200, 400, 500, 500]);
        assert_eq!(r.delay_after(64), Duration::from_millis(500), "no overflow");
        for _ in 0..1000 {
            let u = random_unit();
            assert!((0.0..1.0).contains(&u));
        }
    }

    #[test]
    fn breaker_opens_fails_fast_probes_and_closes() {
        let b = CircuitBreaker::new(3, Duration::from_millis(50));
        let fail = || async { Err::<(), _>("down") };
        block(async {
            for _ in 0..3 {
                assert_eq!(b.call(fail).await, Err(CallError::Failed("down")));
            }
            assert_eq!(b.state(), BreakerState::Open);
            let made = Cell::new(false);
            let r = b.call(|| {
                made.set(true);
                async { Ok::<_, &str>(()) }
            }).await;
            assert_eq!(r, Err(CallError::Open));
            assert!(!made.get(), "open: the call is not made");
            rt_core::sleep(Duration::from_millis(60)).await;
            // The probe fails: open again for another pause.
            assert_eq!(b.call(fail).await, Err(CallError::Failed("down")));
            assert_eq!(b.state(), BreakerState::Open);
            rt_core::sleep(Duration::from_millis(60)).await;
            // The probe succeeds: closed.
            assert_eq!(b.call(|| async { Ok::<_, &str>(7) }).await, Ok(7));
            assert_eq!(b.state(), BreakerState::Closed);
        });
    }

    #[test]
    fn a_success_resets_the_failure_count() {
        let b = CircuitBreaker::new(3, Duration::from_secs(60));
        block(async {
            for _ in 0..2 {
                let _ = b.call(|| async { Err::<(), _>(()) }).await;
            }
            b.call(|| async { Ok::<_, ()>(()) }).await.unwrap();
            for _ in 0..2 {
                let _ = b.call(|| async { Err::<(), _>(()) }).await;
            }
            assert_eq!(b.state(), BreakerState::Closed, "failures were not consecutive");
        });
    }

    #[test]
    fn a_cancelled_probe_reopens_instead_of_sticking_half_open() {
        let b = CircuitBreaker::new(1, Duration::from_millis(10));
        block(async {
            let _ = b.call(|| async { Err::<(), _>(()) }).await;
            rt_core::sleep(Duration::from_millis(20)).await;
            let probe = rt_core::timeout(Duration::from_millis(10), b.call(|| async {
                rt_core::sleep(Duration::from_secs(5)).await;
                Ok::<_, ()>(())
            }))
            .await;
            assert!(probe.is_err(), "the probe was cancelled");
            assert_eq!(b.state(), BreakerState::Open);
        });
    }

    #[test]
    fn retry_and_breaker_compose() {
        let b = CircuitBreaker::new(2, Duration::from_secs(60));
        let calls = Cell::new(0);
        let r: Result<(), CallError<&str>> = block(
            Retry::new(5)
                .backoff(Duration::from_millis(1), Duration::from_millis(1))
                .retry_if(|e: &CallError<&str>| matches!(e, CallError::Failed(_)))
                .run(|_| {
                    calls.set(calls.get() + 1);
                    b.call(|| async { Err::<(), _>("down") })
                }),
        );
        // Two real failures open the breaker; the third attempt fails fast and is not retried.
        assert_eq!(r, Err(CallError::Open));
        assert_eq!(calls.get(), 3);
    }
}
