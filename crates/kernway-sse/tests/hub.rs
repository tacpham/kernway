//! `SseHub` over the in-process broker: events reach clients on other cores
//! (threads), filtered by topic; resume from `Last-Event-ID`; heartbeats; a slow
//! client is cut rather than buffered without bound.

use std::sync::mpsc;
use std::time::Duration;

use kernway_cache_core::{MemoryBroker, PubSub};
use kernway_core::response::BodyStream;
use kernway_sse::{HubStream, SseEvent, SseHub};

fn run<F: std::future::Future>(f: F) -> F::Output {
    rt_core::Executor::new().unwrap().block_on(f).unwrap()
}

fn hub(broker: &MemoryBroker) -> SseHub {
    let b = broker.clone();
    SseHub::new(move || Box::new(b.clone()) as Box<dyn PubSub>)
}

async fn chunk(s: &mut HubStream) -> String {
    String::from_utf8(s.next().await.unwrap().expect("stream still open")).unwrap()
}

/// Let the per-core bus subscription start / messages arrive.
async fn settle() {
    rt_core::sleep(Duration::from_millis(30)).await;
}

#[test]
fn an_event_published_on_one_core_reaches_listeners_on_another_by_topic() {
    let broker = MemoryBroker::new();
    let hub = hub(&broker);
    let (ready_tx, ready_rx) = mpsc::channel();
    let h = hub.clone();
    let listener = std::thread::spawn(move || {
        run(async {
            let mut orders = h.subscribe(&["orders"], None);
            let mut both = h.subscribe(&["orders", "customers"], None);
            settle().await;
            ready_tx.send(()).unwrap();
            let a = chunk(&mut orders).await;
            settle().await;
            let b = chunk(&mut both).await;
            (a, b, h.local_clients())
        })
    });
    ready_rx.recv().unwrap();
    run(async {
        hub.publish("orders", SseEvent::named("change", r#"{"id":"a1"}"#)).await.unwrap();
        hub.publish("customers", SseEvent::named("change", r#"{"id":"c9"}"#)).await.unwrap();
    });
    let (a, b, clients) = listener.join().unwrap();
    assert!(a.contains("event: change\n") && a.contains(r#"data: {"id":"a1"}"#), "{a}");
    // The data, not a bare "c9": a generated id is hex and may contain those letters.
    assert!(!a.contains(r#"{"id":"c9"}"#), "not its topic: {a}");
    assert!(a.contains("id: "), "every event gets an id for resume: {a}");
    assert!(b.contains(r#"{"id":"a1"}"#) && b.contains(r#"{"id":"c9"}"#), "{b}");
    assert_eq!(clients, 2);
}

#[test]
fn a_reconnecting_client_resumes_after_its_last_event_id() {
    let broker = MemoryBroker::new();
    let hub = hub(&broker).heartbeat(Duration::from_millis(50));
    run(async {
        let mut first = hub.subscribe(&["t"], None);
        settle().await;
        for n in 1..=3 {
            hub.publish("t", SseEvent::with_id(format!("e{n}"), "change", format!("{n}"))).await.unwrap();
            hub.publish("other", SseEvent::with_id(format!("o{n}"), "change", "x")).await.unwrap();
        }
        settle().await;
        let seen = chunk(&mut first).await;
        assert!(seen.contains("id: e1") && seen.contains("id: e3") && !seen.contains("id: o1"), "{seen}");
        drop(first);

        let mut again = hub.subscribe(&["t"], Some("e1"));
        let missed = chunk(&mut again).await;
        assert!(!missed.contains("id: e1\n") && missed.contains("id: e2") && missed.contains("id: e3"), "{missed}");
        assert!(!missed.contains("id: o"), "only its topics: {missed}");

        assert_eq!(again.missed_after(), None, "resumed: nothing missed");

        let mut unknown = hub.subscribe(&["t"], Some("long-gone"));
        assert_eq!(unknown.missed_after(), Some("long-gone"));
        assert_eq!(chunk(&mut unknown).await, "event: resync\ndata: long-gone\n\n", "a gap is said, not hidden");
    });
}

/// After a deploy the new process's buffer is empty: the app fills the gap
/// from its durable log, before anything live, and an event that is in both
/// is sent once.
#[test]
fn a_gap_is_filled_from_the_apps_log_before_live_events() {
    let broker = MemoryBroker::new();
    let hub = hub(&broker).heartbeat(Duration::from_millis(50)).resync_event("reload");
    run(async {
        let mut stream = hub.subscribe(&["t"], Some("7"));
        assert_eq!(stream.missed_after(), Some("7"));
        settle().await;
        // Published while the app reads its log: live, and also in the log.
        hub.publish("t", SseEvent::with_id("9", "change", "nine")).await.unwrap();
        hub.publish("t", SseEvent::with_id("10", "change", "ten")).await.unwrap();
        settle().await;
        stream.replay([SseEvent::with_id("8", "change", "eight"), SseEvent::with_id("9", "change", "nine")]);
        assert_eq!(stream.missed_after(), None);
        let sent = chunk(&mut stream).await;
        assert!(!sent.contains("reload"), "replayed instead of a resync: {sent}");
        let order: Vec<&str> = sent.lines().filter_map(|l| l.strip_prefix("id: ")).collect();
        assert_eq!(order, ["8", "9", "10"], "{sent}");
    });
}

/// When the server drains (a new build took over), a stream sends what is
/// queued and a short `retry:`, then ends, so the browser reconnects at once.
#[test]
fn a_draining_server_ends_a_stream_with_a_short_retry() {
    let broker = MemoryBroker::new();
    let hub = hub(&broker).heartbeat(Duration::from_secs(5));
    run(async {
        let mut stream = hub.subscribe(&["t"], None);
        settle().await;
        hub.publish("t", SseEvent::with_id("1", "change", "one")).await.unwrap();
        settle().await;
        let tail = String::from_utf8(stream.on_shutdown().expect("a hub stream ends on shutdown")).unwrap();
        assert!(tail.starts_with("id: 1\n"), "the queued event first: {tail}");
        let retry: u64 = tail.lines().find_map(|l| l.strip_prefix("retry: ")).unwrap().parse().unwrap();
        assert!((250..1250).contains(&retry), "{retry}");
        assert_eq!(stream.next().await.unwrap(), None, "then the stream ends");
    });
}

#[test]
fn an_idle_stream_sends_heartbeats_and_a_slow_client_is_cut() {
    let broker = MemoryBroker::new();
    let hub = hub(&broker).heartbeat(Duration::from_millis(20)).client_queue(5);
    run(async {
        let mut idle = hub.subscribe(&["t"], None);
        assert_eq!(chunk(&mut idle).await, ": keep-alive\n\n");

        let mut slow = hub.subscribe(&["t"], None);
        let mut fine = hub.subscribe(&["t"], None);
        settle().await;
        for n in 0..2 {
            hub.publish("t", SseEvent::data(format!("{n}"))).await.unwrap();
        }
        settle().await;
        assert!(chunk(&mut fine).await.contains("data: 1"), "a client that keeps up");
        for n in 2..6 {
            hub.publish("t", SseEvent::data(format!("{n}"))).await.unwrap();
        }
        settle().await;
        assert_eq!(slow.next().await.unwrap(), None, "more than client_queue behind: the stream ends");
        drop(idle);
        assert_eq!(hub.local_clients(), 1, "a dropped and a cut stream are unregistered");
    });
}
