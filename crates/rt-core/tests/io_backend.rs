//! The executor runs the driver it was asked for (KEP-0014, *Tests and CI*).
//!
//! CI runs the suites a second time with `KW_SERVER_IO_BACKEND=uring`. If the
//! shard quietly fell back to `epoll` there, every test would pass without
//! touching io_uring. This test makes that fallback a failure.

use rt_core::{io_driver, requested_io_backend, Executor, IoBackend};

#[test]
fn the_requested_driver_is_the_one_running() {
    let ex = Executor::new().unwrap();
    let driver = ex
        .block_on(async { io_driver() })
        .expect("block_on")
        .expect("inside an executor");
    assert_eq!(driver.requested, requested_io_backend());
    match driver.requested {
        IoBackend::Uring if cfg!(target_os = "linux") => assert_eq!(
            driver.running,
            IoBackend::Uring,
            "io_uring was requested but the shard fell back: {:?}",
            driver.fallback
        ),
        IoBackend::Auto | IoBackend::Readiness => {
            assert_eq!(driver.running, IoBackend::Readiness);
            assert_eq!(driver.fallback, None);
        }
        _ => assert!(driver.fallback.is_some() || driver.running == driver.requested),
    }
}

/// Under io_uring, TCP streams must be read from completion receives (phase
/// 2). A kernel that refused the buffer ring would fall back to readiness
/// reads, and CI's io_uring job would then not test them.
#[test]
fn io_uring_reads_by_completion() {
    let ex = Executor::new().unwrap();
    let driver = ex.block_on(async { io_driver() }).expect("block_on").expect("inside an executor");
    if driver.running == IoBackend::Uring {
        assert!(driver.completion_reads, "io_uring runs, but streams are read by readiness");
    } else {
        assert!(!driver.completion_reads);
    }
}

#[test]
fn outside_an_executor_there_is_no_driver() {
    assert_eq!(io_driver(), None);
}
