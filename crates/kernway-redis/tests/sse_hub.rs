//! Two "instances", each with its own `SseHub`, meet on Redis pub/sub: an event
//! published on one reaches a browser stream on the other. Needs `KERNWAY_REDIS_ADDR`.

use std::time::Duration;

use kernway_cache_core::PubSub;
use kernway_core::response::BodyStream;
use kernway_redis::{RedisConfig, RedisPubSub};
use kernway_sse::{SseEvent, SseHub};

fn run<F: std::future::Future>(f: F) -> F::Output {
    rt_core::Executor::new().unwrap().block_on(f).unwrap()
}

#[test]
fn sse_events_cross_instances_over_redis() {
    let Some(addr) = std::env::var("KERNWAY_REDIS_ADDR").ok().and_then(|a| a.parse().ok()) else {
        eprintln!("skipped: KERNWAY_REDIS_ADDR is not set");
        return;
    };
    let config = RedisConfig {
        addr,
        user: std::env::var("KERNWAY_REDIS_USER").ok(),
        password: std::env::var("KERNWAY_REDIS_PASS").ok(),
    };
    let instance = || {
        let c = config.clone();
        SseHub::new(move || Box::new(RedisPubSub::new(c.clone())) as Box<dyn PubSub>).channel("kw-test:sse")
    };
    let (edge, cloud) = (instance(), instance());
    run(async {
        let mut screen = cloud.subscribe(&["queue"], None);
        rt_core::sleep(Duration::from_millis(200)).await;
        edge.publish("queue", SseEvent::named("change", "ticket 42")).await.unwrap();
        let got = rt_core::timeout(Duration::from_secs(5), screen.next()).await.expect("delivered in time").unwrap().unwrap();
        let got = String::from_utf8(got).unwrap();
        assert!(got.contains("event: change\n") && got.contains("data: ticket 42\n"), "{got}");
    });
}
