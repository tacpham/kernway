#![allow(missing_docs)] // a benchmark binary, not public API
//! The in-memory cache with every core reading at once (KEP-0010). Mean ns per
//! get per thread; a flat row scales with cores.
//!
//!   cargo bench -p kernway-cache-memory --bench contention

use std::hint::black_box;

use kernway_cache_core::{Cache, Ttl};
use kernway_cache_memory::InMemoryCache;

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
    let cache: InMemoryCache<u32, u64> = InMemoryCache::new();
    for k in 0..1024 {
        cache.put(k, u64::from(k), Ttl::Forever).unwrap();
    }
    row("cache get (1024 hot keys)", &counts, 500_000, &|_, i| {
        black_box(cache.get(&((i % 1024) as u32)).unwrap());
    });
}
