//! An executor kept in a thread-local is dropped during thread-local teardown — after
//! rt-core's own thread-locals may already be gone. Dropping its pending tasks then
//! runs destructors (a timer, a socket) that look for the current executor; they must
//! find "none", not panic: a panic inside a destructor during teardown aborts the
//! whole process.

use std::cell::RefCell;
use std::time::Duration;

thread_local! {
    static PARKED: RefCell<Option<rt_core::Executor>> = const { RefCell::new(None) };
}

#[test]
fn an_executor_dropped_during_thread_teardown_does_not_abort() {
    let worker = std::thread::spawn(|| {
        // Touch our thread-local first, so it is registered (and so destroyed) around
        // rt-core's — the order platforms commonly tear down in reverse.
        PARKED.with(|_| {});
        let ex = rt_core::Executor::new().unwrap();
        ex.block_on(async {
            // A task that outlives block_on, holding a timer registration.
            rt_core::spawn(async {
                rt_core::sleep(Duration::from_secs(3600)).await;
            });
            rt_core::sleep(Duration::from_millis(1)).await;
        })
        .unwrap();
        PARKED.with(|p| *p.borrow_mut() = Some(ex));
        // The thread ends here: thread-locals are destroyed, the executor with them.
    });
    // Before the fix the process aborted here (SIGTRAP/SIGABRT), taking the test runner
    // with it; a clean join is the assertion.
    worker.join().expect("worker thread finished cleanly");
}
