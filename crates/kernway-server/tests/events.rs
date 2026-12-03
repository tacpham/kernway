//! Application events (KEP-0013) wired through the app: the bus is a bean.

use std::rc::Rc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

use di_core::RequestScope;
use kernway_core::error::StatusCode;
use kernway_core::request::Request;
use kernway_core::response::Response;
use kernway_server::testing::TestClient;
use kernway_server::{EventBus, KernwayApp};

struct Paid(u32);

#[test]
fn handlers_publish_application_events_through_the_bean() {
    let total = Arc::new(AtomicU32::new(0));
    let t = Arc::clone(&total);
    let app = KernwayApp::builder()
        .on("tally", move |e: Rc<Paid>| {
            let t = Arc::clone(&t);
            async move {
                t.fetch_add(e.0, Ordering::SeqCst);
                Ok(())
            }
        })
        .post("/pay", |_req: Request, scope: &RequestScope| {
            let bus = scope.get::<EventBus>().expect("the bus is a bean");
            async move {
                bus.publish(Paid(25)).await.map_err(|e| e.to_string()).unwrap();
                Response::new(StatusCode::OK)
            }
        })
        .build();
    let client = TestClient::new(app);
    assert_eq!(client.post("/pay").send().status(), StatusCode::OK);
    assert_eq!(client.post("/pay").send().status(), StatusCode::OK);
    assert_eq!(total.load(Ordering::SeqCst), 50, "listener ran before the handler answered");
}

#[test]
fn a_bus_built_outside_the_app_is_the_bean() {
    let total = Arc::new(AtomicU32::new(0));
    let t = Arc::clone(&total);
    let bus = EventBus::builder()
        .on("tally", move |e: Rc<Paid>| {
            let t = Arc::clone(&t);
            async move {
                t.fetch_add(e.0, Ordering::SeqCst);
                Ok(())
            }
        })
        .build();
    let app = KernwayApp::builder()
        .event_bus(bus.clone())
        .post("/pay", |_req: Request, scope: &RequestScope| {
            let bus = scope.get::<EventBus>().expect("the bus is a bean");
            async move {
                bus.publish(Paid(5)).await.unwrap();
                Response::new(StatusCode::OK)
            }
        })
        .build();
    assert_eq!(TestClient::new(app).post("/pay").send().status(), StatusCode::OK);
    assert_eq!(total.load(Ordering::SeqCst), 5, "the same listeners as the bus handed in");
}

#[test]
#[should_panic(expected = "event_bus(..) replaces the listeners")]
fn mixing_on_and_a_supplied_bus_is_refused() {
    let _ = KernwayApp::builder().on("x", |_: Rc<Paid>| async { Ok(()) }).event_bus(EventBus::builder().build());
}
