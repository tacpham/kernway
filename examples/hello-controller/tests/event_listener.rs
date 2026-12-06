//! `#[event_listener]` methods in a `#[controller]` impl (KEP-0013): mounted
//! by the same `controller(..)` call, and run when a handler publishes.

use std::rc::Rc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

use di_macro::controller;
use kernway_server::testing::TestClient;
use kernway_server::{EventBus, KernwayApp, Request, RequestScope, Response, StatusCode};

struct Paid(u32);
struct Refunded(u32);

#[derive(Default)]
struct Ledger {
    paid: AtomicU32,
    refunded: AtomicU32,
}

#[controller("/ledger")]
impl Ledger {
    #[event_listener]
    async fn tally(&self, event: Rc<Paid>) -> Result<(), String> {
        self.paid.fetch_add(event.0, Ordering::SeqCst);
        Ok(())
    }

    #[event_listener(name = "refunds")]
    async fn refund(&self, event: Rc<Refunded>) -> Result<(), String> {
        self.refunded.fetch_add(event.0, Ordering::SeqCst);
        Ok(())
    }
}

#[test]
fn listener_methods_hear_what_handlers_publish() {
    let ledger = Arc::new(Ledger::default());
    let app = KernwayApp::builder()
        .controller(Arc::clone(&ledger))
        .post("/pay", |_req: Request, scope: &RequestScope| {
            let bus = scope.get::<EventBus>().expect("the bus is a bean");
            async move {
                bus.publish(Paid(25)).await.unwrap();
                bus.publish(Refunded(5)).await.unwrap();
                Response::new(StatusCode::OK)
            }
        })
        .build();
    let client = TestClient::new(app);
    assert_eq!(client.post("/pay").send().status(), StatusCode::OK);
    assert_eq!(client.post("/pay").send().status(), StatusCode::OK);
    assert_eq!(ledger.paid.load(Ordering::SeqCst), 50);
    assert_eq!(ledger.refunded.load(Ordering::SeqCst), 10);
}
