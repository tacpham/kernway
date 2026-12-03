//! `RedisJobLock` (KEP-0012) against a real Redis: two instances share the
//! server; racing threads elect exactly one; the key expires with the lease.
//! Needs `KERNWAY_REDIS_ADDR` (skipped without it).
#![cfg(feature = "job-lock")]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, SystemTime};

use kernway_redis::{Pool, RedisJobLock};
use kernway_scheduler::JobLock;

fn run<F: std::future::Future<Output = ()>>(f: F) {
    rt_core::Executor::new().unwrap().block_on(f).unwrap();
}

fn pool() -> Option<Pool> {
    let addr = std::env::var("KERNWAY_REDIS_ADDR").ok()?.parse().ok()?;
    let pool = Pool::new(addr);
    Some(match std::env::var("KERNWAY_REDIS_PASS") {
        Ok(pass) => match std::env::var("KERNWAY_REDIS_USER") {
            Ok(user) => pool.with_user_auth(user, pass),
            Err(_) => pool.with_auth(pass),
        },
        Err(_) => pool,
    })
}

fn lock(holder: &str) -> Option<RedisJobLock> {
    // One prefix per run, so reruns and parallel CI jobs do not see each other's keys.
    let prefix = format!("kw-test:job-lock:{}:", std::process::id());
    Some(RedisJobLock::new(pool()?).prefix(&prefix).holder(holder))
}

fn in_ms(ms: u64) -> SystemTime {
    SystemTime::now() + Duration::from_millis(ms)
}

#[test]
fn an_occurrence_goes_to_one_instance_until_its_lease_ends() {
    let (Some(edge), Some(cloud)) = (lock("edge"), lock("cloud")) else {
        eprintln!("skipped: KERNWAY_REDIS_ADDR is not set");
        return;
    };
    run(async {
        assert!(edge.try_acquire("close-day@1", in_ms(60_000)).await.unwrap());
        assert!(!cloud.try_acquire("close-day@1", in_ms(60_000)).await.unwrap(), "held by edge");
        assert!(cloud.try_acquire("close-day@2", in_ms(60_000)).await.unwrap(), "another occurrence");
        assert!(edge.try_acquire("sync@1", in_ms(150)).await.unwrap());
        assert!(!cloud.try_acquire("sync@1", in_ms(60_000)).await.unwrap());
        rt_core::sleep(Duration::from_millis(300)).await;
        assert!(cloud.try_acquire("sync@1", in_ms(60_000)).await.unwrap(), "the lease ran out: the key is gone");
    });
}

#[test]
fn many_instances_racing_for_one_occurrence_elect_exactly_one() {
    if pool().is_none() {
        eprintln!("skipped: KERNWAY_REDIS_ADDR is not set");
        return;
    }
    let (n, won) = (8, Arc::new(AtomicUsize::new(0)));
    let start = Arc::new(Barrier::new(n));
    let threads: Vec<_> = (0..n)
        .map(|i| {
            let (won, start) = (Arc::clone(&won), Arc::clone(&start));
            std::thread::spawn(move || {
                let lock = lock(&format!("instance-{i}")).unwrap();
                run(async {
                    lock.try_acquire(&format!("own@{i}"), in_ms(60_000)).await.unwrap();
                    start.wait();
                    if lock.try_acquire("race@42", in_ms(60_000)).await.unwrap() {
                        won.fetch_add(1, Ordering::SeqCst);
                    }
                });
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
    assert_eq!(won.load(Ordering::SeqCst), 1);
}
