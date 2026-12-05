//! `AppBuilder::background`: a service runs once per process however many shards
//! the server has, sees the shutdown signal, and work it holds a
//! `track_background` guard over is finished before the server returns.

use kernway_server::KernwayApp;
use std::net::TcpStream;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[test]
fn a_background_service_runs_once_and_its_work_outlives_the_shutdown_signal() {
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let started = Arc::new(AtomicUsize::new(0));
    let finished = Arc::new(AtomicUsize::new(0));
    let (s, f) = (Arc::clone(&started), Arc::clone(&finished));
    let app = KernwayApp::builder()
        .bind(&format!("127.0.0.1:{port}"))
        .workers(4)
        .drain_timeout(Duration::from_secs(5))
        .background("worker", move |stop| {
            let (s, f) = (Arc::clone(&s), Arc::clone(&f));
            async move {
                s.fetch_add(1, Ordering::SeqCst);
                // Like a job worker: a job in hand when the shutdown comes is
                // finished under a guard the drain waits for ...
                {
                    let _guard = rt_net::track_background();
                    rt_core::sleep(Duration::from_millis(800)).await;
                    f.fetch_add(1, Ordering::SeqCst);
                }
                // ... and no new one is taken.
                stop.wait().await;
            }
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
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(started.load(Ordering::SeqCst), 1, "once per process, not once per shard");
    assert_eq!(finished.load(Ordering::SeqCst), 0, "the job is still running");
    shutdown.trigger();
    server.join().unwrap();
    assert_eq!(finished.load(Ordering::SeqCst), 1, "the drain waited for the guarded work");
}
