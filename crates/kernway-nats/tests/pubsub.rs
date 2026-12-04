//! `NatsPubSub` (core NATS behind the pub/sub contract) against a real server:
//! two "instances", each with its own `SseHub`, meet on NATS — an event published
//! on one reaches a browser stream on the other. Needs `KERNWAY_NATS_URL`.
#![cfg(feature = "pubsub")]

use std::time::Duration;

use kernway_cache_core::PubSub;
use kernway_core::response::BodyStream;
use kernway_nats::NatsPubSub;
use kernway_sse::{SseEvent, SseHub};

fn run<F: std::future::Future>(f: F) -> F::Output {
    rt_core::Executor::new().unwrap().block_on(f).unwrap()
}

fn instance(url: &str) -> SseHub {
    let url = url.to_string();
    SseHub::new(move || Box::new(NatsPubSub::from_url(&url).unwrap()) as Box<dyn PubSub>).channel("kw-test.sse")
}

#[test]
fn sse_events_cross_instances_over_nats() {
    let Ok(url) = std::env::var("KERNWAY_NATS_URL") else {
        eprintln!("skipped: KERNWAY_NATS_URL is not set");
        return;
    };
    let (edge, cloud) = (instance(&url), instance(&url));
    run(async {
        let mut screen = cloud.subscribe(&["queue"], None);
        rt_core::sleep(Duration::from_millis(200)).await; // the cloud's subscription is up
        edge.publish("queue", SseEvent::named("change", "ticket 42")).await.unwrap();
        edge.publish("elsewhere", SseEvent::data("not for this screen")).await.unwrap();
        let got = rt_core::timeout(Duration::from_secs(5), screen.next()).await.expect("delivered in time").unwrap().unwrap();
        let got = String::from_utf8(got).unwrap();
        assert!(got.contains("event: change\n") && got.contains("data: ticket 42\n"), "{got}");
        assert!(!got.contains("not for this screen"), "{got}");
    });
}
