#![allow(missing_docs)] // a benchmark binary, not public API
//! Contention: the shard-local primitives (KEP-0010) against the shared locks
//! they replace, as threads are added.
//!
//! Each row runs the same operation on 1, 2, 4, … threads at once and prints
//! the mean nanoseconds per operation per thread. A row that stays flat
//! scales with cores; a row that climbs is a lock the cores queue on.
//!
//!   cargo bench -p rt-core --bench state            (KW_BENCH_OPS to change the count)

use std::cell::RefCell;
use std::collections::HashMap;
use std::hint::black_box;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier, Mutex, RwLock};
use std::thread::{self, ThreadId};
use std::time::Instant;

use rt_core::state::{PerShard, SharedMap, Snapshot};

fn ops() -> u64 {
    std::env::var("KW_BENCH_OPS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1_000_000)
}

/// Mean ns per op per thread with `threads` threads running `f(thread, i)`.
fn run(threads: usize, f: &(dyn Fn(usize, u64) + Sync)) -> f64 {
    let n = ops();
    let bar = Barrier::new(threads);
    let total: f64 = thread::scope(|s| {
        let hs: Vec<_> = (0..threads)
            .map(|t| {
                let bar = &bar;
                s.spawn(move || {
                    bar.wait();
                    let start = Instant::now();
                    for i in 0..n {
                        f(t, i);
                    }
                    start.elapsed().as_nanos() as f64
                })
            })
            .collect();
        hs.into_iter().map(|h| h.join().unwrap()).sum()
    });
    total / (threads as f64 * n as f64)
}

fn row(name: &str, counts: &[usize], f: &(dyn Fn(usize, u64) + Sync)) {
    let cells: String = counts
        .iter()
        .map(|&t| format!("{:>9.1}", run(t, f)))
        .collect();
    println!("{name:<44}{cells}");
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
    println!("{:<44}{head}", "ns/op per thread");

    // Read-mostly keyed lookup (sessions): 1000 keys, all threads read.
    let locked: RwLock<HashMap<u32, u64>> =
        RwLock::new((0..1000).map(|k| (k, u64::from(k))).collect());
    row("lookup: RwLock<HashMap> read", &counts, &|_, i| {
        black_box(locked.read().unwrap().get(&((i % 1000) as u32)).copied());
    });
    let shared: SharedMap<u32, u64> = SharedMap::new();
    for k in 0..1000 {
        shared.insert(k, u64::from(k));
    }
    row("lookup: SharedMap::with", &counts, &|_, i| {
        black_box(shared.with(&((i % 1000) as u32), |v| *v));
    });

    // Per-key mutable state (rate-limit buckets): each thread its own clients.
    let buckets: RwLock<HashMap<u32, u64>> = RwLock::new(HashMap::new());
    row("bucket: RwLock<HashMap> write", &counts, &|t, i| {
        *buckets
            .write()
            .unwrap()
            .entry(t as u32 * 1000 + (i % 64) as u32)
            .or_insert(0) += 1;
    });
    let cells: SharedMap<u32, AtomicU64> = SharedMap::new();
    row("bucket: SharedMap + atomic", &counts, &|t, i| {
        cells.with_or_insert(
            t as u32 * 1000 + (i % 64) as u32,
            || AtomicU64::new(0),
            |n| {
                n.fetch_add(1, Ordering::Relaxed);
            },
        );
    });

    // Per-thread connection pool: checkout + return.
    let pool: Mutex<HashMap<ThreadId, Vec<u64>>> = Mutex::new(HashMap::new());
    row("pool: Mutex<HashMap<ThreadId, _>>", &counts, &|_, _| {
        let id = thread::current().id();
        let c = pool
            .lock()
            .unwrap()
            .entry(id)
            .or_insert_with(|| vec![1, 2, 3, 4])
            .pop();
        black_box(c);
        pool.lock()
            .unwrap()
            .entry(id)
            .or_default()
            .push(c.unwrap_or(1));
    });
    let local: PerShard<RefCell<Vec<u64>>> = PerShard::new(|| RefCell::new(vec![1, 2, 3, 4]));
    row("pool: PerShard", &counts, &|_, _| {
        let p = local.get();
        let c = p.borrow_mut().pop();
        black_box(c);
        p.borrow_mut().push(c.unwrap_or(1));
    });

    // A rarely-changing value (key set, ban list).
    let value: RwLock<Arc<Vec<u64>>> = RwLock::new(Arc::new((0..64).collect()));
    row("value: RwLock read", &counts, &|_, i| {
        black_box(value.read().unwrap()[(i % 64) as usize]);
    });
    let snap: Snapshot<Vec<u64>> = Snapshot::new((0..64).collect());
    row("value: Snapshot::with", &counts, &|_, i| {
        black_box(snap.with(|v| v[(i % 64) as usize]));
    });
}
