#![allow(missing_docs)] // a benchmark binary, not public API
//! The rate limiter with every core checking at once (KEP-0010). Mean ns per
//! check per thread; a flat row scales with cores.
//!
//!   cargo bench -p kernway-server --bench contention

use std::hint::black_box;
use std::net::{IpAddr, Ipv4Addr};
use std::time::Duration;

use kernway_server::RateLimit;

fn run(threads: usize, ops: u64, f: &(dyn Fn(usize, u64) + Sync)) -> f64 {
    let bar = std::sync::Barrier::new(threads);
    let total: f64 = std::thread::scope(|s| {
        let hs: Vec<_> = (0..threads)
            .map(|t| {
                let bar = &bar;
                s.spawn(move || {
                    bar.wait();
                    let start = std::time::Instant::now();
                    for i in 0..ops {
                        f(t, i);
                    }
                    start.elapsed().as_nanos() as f64
                })
            })
            .collect();
        hs.into_iter().map(|h| h.join().unwrap()).sum()
    });
    total / (threads as f64 * ops as f64)
}

fn thread_counts() -> Vec<usize> {
    let max = std::thread::available_parallelism().map_or(1, |n| n.get());
    let mut counts = vec![1];
    while counts.last().unwrap() * 2 <= max {
        counts.push(counts.last().unwrap() * 2);
    }
    if *counts.last().unwrap() != max {
        counts.push(max);
    }
    counts
}

fn row(name: &str, counts: &[usize], ops: u64, f: &(dyn Fn(usize, u64) + Sync)) {
    let cells: String = counts.iter().map(|&t| format!("{:>9.1}", run(t, ops, f))).collect();
    println!("{name:<36}{cells}");
}

fn header(counts: &[usize]) {
    let head: String = counts.iter().map(|t| format!("{t:>8}t")).collect();
    println!("{:<36}{head}", "ns/op per thread");
}

fn main() {
    let counts = thread_counts();
    header(&counts);
    // Generous limits so every check succeeds: the cost measured is the bookkeeping.
    let rl = RateLimit::new(u32::MAX, Duration::from_secs(1));
    row("rate limit: own clients", &counts, 500_000, &|t, i| {
        let ip = IpAddr::V4(Ipv4Addr::new(10, t as u8, 0, (i % 64) as u8));
        black_box(rl.allow(ip));
    });
    let one = RateLimit::new(u32::MAX, Duration::from_secs(1));
    row("rate limit: one shared client", &counts, 500_000, &|_, _| {
        black_box(one.allow(IpAddr::V4(Ipv4Addr::new(10, 9, 9, 9))));
    });
}
