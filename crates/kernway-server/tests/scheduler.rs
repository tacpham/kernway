//! Scheduled jobs on a running server (KEP-0012): however many shards the server
//! has, a job runs once per occurrence — the scheduler lives on shard 0 only — and
//! it stops with the server.

use kernway_server::KernwayApp;
use std::net::TcpStream;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[test]
fn a_job_runs_once_per_occurrence_on_a_multi_shard_server_and_stops_with_it() {
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let runs = Arc::new(AtomicUsize::new(0));
    let r = runs.clone();
    let app = KernwayApp::builder()
        .bind(&format!("127.0.0.1:{port}"))
        .workers(4)
        .every("tick", Duration::from_secs(1), move || {
            r.fetch_add(1, Ordering::SeqCst);
            async { Ok(()) }
        })
        .build();
    let shutdown = app.shutdown_handle();
    let server = std::thread::spawn(move || app.run_until_shutdown().unwrap());
    for _ in 0..200 {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    std::thread::sleep(Duration::from_millis(2_600));
    let seen = runs.load(Ordering::SeqCst);
    // Occurrences in ~2.6 s: 2 or 3 — four shards each running it would give 8–12.
    assert!((2..=3).contains(&seen), "ran {seen} times");
    shutdown.trigger();
    server.join().unwrap();
    std::thread::sleep(Duration::from_millis(1_500));
    assert_eq!(runs.load(Ordering::SeqCst), seen, "no runs after shutdown");
}
