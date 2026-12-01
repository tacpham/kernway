#![allow(missing_docs)] // a benchmark binary, not public API
//! The per-request security stores under contention (KEP-0010): every core
//! asking at once, as threads are added. Mean ns per operation per thread;
//! a flat row scales with cores, a climbing one queues on a shared lock.
//!
//!   cargo bench -p kernway-security --bench contention

use std::future::Future;
use std::hint::black_box;
use std::net::{IpAddr, Ipv4Addr};
use std::pin::pin;
use std::sync::Barrier;
use std::task::{Context, Poll, Waker};
use std::thread;
use std::time::{Duration, Instant};

use kernway_security::presence::{InMemoryPresence, Presence};
use kernway_security::session::{MemorySessionStore, SessionRecord, SessionStore};
use kernway_security::Bans;

const OPS: u64 = 500_000;

/// Drive an in-memory store's (always ready) future.
fn ready<T>(f: impl Future<Output = T>) -> T {
    let mut cx = Context::from_waker(Waker::noop());
    match pin!(f).poll(&mut cx) {
        Poll::Ready(v) => v,
        Poll::Pending => unreachable!("in-memory stores are always ready"),
    }
}

fn run(threads: usize, f: &(dyn Fn(usize, u64) + Sync)) -> f64 {
    let bar = Barrier::new(threads);
    let total: f64 = thread::scope(|s| {
        let hs: Vec<_> = (0..threads)
            .map(|t| {
                let bar = &bar;
                s.spawn(move || {
                    bar.wait();
                    let start = Instant::now();
                    for i in 0..OPS {
                        f(t, i);
                    }
                    start.elapsed().as_nanos() as f64
                })
            })
            .collect();
        hs.into_iter().map(|h| h.join().unwrap()).sum()
    });
    total / (threads as f64 * OPS as f64)
}

fn row(name: &str, counts: &[usize], f: &(dyn Fn(usize, u64) + Sync)) {
    let cells: String = counts.iter().map(|&t| format!("{:>9.1}", run(t, f))).collect();
    println!("{name:<36}{cells}");
}

fn main() {
    let max = thread::available_parallelism().map_or(1, |n| n.get());
    let mut counts = vec![1];
    while counts.last().unwrap() * 2 <= max {
        counts.push(counts.last().unwrap() * 2);
    }
    if *counts.last().unwrap() != max {
        counts.push(max);
    }
    let head: String = counts.iter().map(|t| format!("{t:>8}t")).collect();
    println!("{:<36}{head}", "ns/op per thread");

    let sessions = MemorySessionStore::new();
    let sids: Vec<String> = (0..1000).map(|i| format!("sid-{i:04}")).collect();
    for sid in &sids {
        let record = SessionRecord { user: format!("{sid}@x"), created: 1, last_seen: 1, meta: String::new() };
        ready(sessions.insert(sid, record)).unwrap();
    }
    row("session store get", &counts, &|_, i| {
        black_box(ready(sessions.get(&sids[(i % 1000) as usize])).unwrap());
    });

    let bans = Bans::new();
    bans.ban_ip(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 9)));
    bans.ban_user_agent_containing("scraper");
    let ip = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));
    row("ban check", &counts, &|_, _| {
        black_box(bans.is_banned(Some(ip), Some("Mozilla/5.0")));
    });

    let presence = InMemoryPresence::new(Duration::from_secs(60));
    let users: Vec<String> = (0..1024).map(|i| format!("user-{i}")).collect();
    row("presence heartbeat (own users)", &counts, &|t, i| {
        let user = &users[(t * 64 + (i % 64) as usize) % users.len()];
        ready(presence.heartbeat(user, 1_000 + i)).unwrap();
    });
}
