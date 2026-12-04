//! The watchdog reports a task that blocks its shard, and only that.
//!
//! Its own test binary: the watchdog is process-wide and starts once.

use std::sync::Mutex;
use std::time::Duration;

use rt_core::{Executor, SlowPoll};

static REPORTS: Mutex<Vec<SlowPoll>> = Mutex::new(Vec::new());

fn record(poll: &SlowPoll) {
    REPORTS.lock().unwrap().push(poll.clone());
}

fn reports_from(thread: &str) -> Vec<SlowPoll> {
    REPORTS.lock().unwrap().iter().filter(|r| r.thread == thread).cloned().collect()
}

#[test]
fn a_blocking_task_is_reported_and_an_idle_or_yielding_one_is_not() {
    // The threshold sits well above scheduler noise: a loaded CI runner can
    // stall an ordinary, yielding poll for tens of milliseconds.
    assert!(rt_core::watch_slow_polls(Duration::from_millis(50), record));
    assert!(!rt_core::watch_slow_polls(Duration::from_millis(50), record), "starts once");

    // A shard that blocks for 200ms inside one poll.
    std::thread::Builder::new()
        .name("blocking-shard".into())
        .spawn(|| {
            let ex = Executor::new().unwrap();
            ex.block_on(async { std::thread::sleep(Duration::from_millis(200)) }).unwrap();
            // Keep the executor alive but undriven for a while: that is not slow.
            std::thread::sleep(Duration::from_millis(100));
            drop(ex);
        })
        .unwrap()
        .join()
        .unwrap();

    // A shard that waits as long by yielding to a timer, then sits undriven
    // while its thread does unrelated work.
    std::thread::Builder::new()
        .name("yielding-shard".into())
        .spawn(|| {
            let ex = Executor::new().unwrap();
            ex.block_on(async {
                for _ in 0..8 {
                    rt_core::sleep(Duration::from_millis(10)).await;
                }
            })
            .unwrap();
            std::thread::sleep(Duration::from_millis(100));
            drop(ex);
        })
        .unwrap()
        .join()
        .unwrap();

    std::thread::sleep(Duration::from_millis(120)); // one more sample after both

    let blocking = reports_from("blocking-shard");
    assert_eq!(blocking.len(), 1, "one slow poll, reported once: {blocking:?}");
    assert!(blocking[0].finished);
    assert!(
        blocking[0].duration >= Duration::from_millis(150),
        "a lower bound near 200ms, to within a sampling interval: {:?}",
        blocking[0].duration
    );
    assert!(reports_from("yielding-shard").is_empty(), "{:?}", reports_from("yielding-shard"));
}
