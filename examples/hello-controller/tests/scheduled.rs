//! `#[scheduled]` methods in a `#[controller]` impl (KEP-0012): mounted by the
//! same `controller(..)` call as the routes, run once per process.

use std::net::TcpStream;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use di_macro::controller;
use kernway_server::{KernwayApp, Request, Response, StatusCode};

#[derive(Default)]
struct Reports {
    ticks: AtomicUsize,
    nightly: AtomicUsize,
}

#[controller("/reports")]
impl Reports {
    #[route(GET, "/ticks")]
    async fn ticks(&self, _req: Request) -> Response {
        Response::new(StatusCode::OK).body(self.ticks.load(Ordering::SeqCst).to_string().into_bytes())
    }

    #[scheduled(every = "1s", name = "tick")]
    async fn tick(&self) -> Result<(), String> {
        self.ticks.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    #[scheduled(cron = "0 2 * * *", zone = "UTC")]
    async fn close_day(&self) -> Result<(), String> {
        self.nightly.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[test]
fn scheduled_methods_run_beside_the_routes() {
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let reports = Arc::new(Reports::default());
    let app = KernwayApp::builder().bind(&format!("127.0.0.1:{port}")).workers(2).controller(Arc::clone(&reports)).build();
    let shutdown = app.shutdown_handle();
    let server = std::thread::spawn(move || app.run_until_shutdown().unwrap());
    for _ in 0..200 {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    std::thread::sleep(Duration::from_millis(2_600));
    shutdown.trigger();
    server.join().unwrap();
    let ticks = reports.ticks.load(Ordering::SeqCst);
    assert!((2..=3).contains(&ticks), "ticked {ticks} times in 2.6 s on two shards");
    assert_eq!(reports.nightly.load(Ordering::SeqCst), 0, "02:00 has not come");
}

#[test]
#[should_panic(expected = "#[scheduled] on Bad::never: time zone \"Nowhere/Atlantis\" not found")]
fn an_unknown_zone_stops_the_app_from_building() {
    struct Bad;
    #[controller("/bad")]
    impl Bad {
        #[scheduled(cron = "0 2 * * *", zone = "Nowhere/Atlantis")]
        async fn never(&self) -> Result<(), String> {
            Ok(())
        }
    }
    let _ = KernwayApp::builder().controller(Arc::new(Bad));
}
