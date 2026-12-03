//! `SqlJobLock` (KEP-0012) against a real MySQL / MariaDB server: two instances
//! share the table; racing threads elect exactly one. Needs `KERNWAY_MYSQL_URL`
//! (skipped without it, like the other driver tests).
#![cfg(feature = "mysql")]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, SystemTime};

use kernway_orm_mysql::{MySqlConnect, MysqlConfig};
use kernway_orm_sql::{SqlDb, SqlJobLock};
use kernway_scheduler::JobLock;

fn url() -> Option<String> {
    std::env::var("KERNWAY_MYSQL_URL").ok()
}

fn run<F: std::future::Future<Output = ()>>(f: F) {
    rt_core::Executor::new().unwrap().block_on(f).unwrap();
}

fn lock(url: &str, table: &str, holder: &str) -> SqlJobLock<MySqlConnect> {
    let cfg = MysqlConfig::from_url(url).unwrap();
    SqlJobLock::new(move || MySqlConnect(cfg.clone())).table(table).holder(holder)
}

fn in_secs(s: u64) -> SystemTime {
    SystemTime::now() + Duration::from_secs(s)
}

#[test]
fn instances_sharing_mysql_run_each_occurrence_once() {
    let Some(url) = url() else { return };
    let table = format!("kw_job_lock_{}", std::process::id());
    let (edge, cloud) = (lock(&url, &table, "edge"), lock(&url, &table, "cloud"));
    run(async {
        assert!(edge.try_acquire("close-day@1", in_secs(60)).await.unwrap());
        assert!(!cloud.try_acquire("close-day@1", in_secs(60)).await.unwrap());
        let past = SystemTime::now() - Duration::from_secs(1);
        assert!(edge.try_acquire("sync@1", past).await.unwrap());
        assert!(cloud.try_acquire("sync@1", in_secs(60)).await.unwrap(), "expired lease taken over");
    });

    let (n, won) = (8, Arc::new(AtomicUsize::new(0)));
    let start = Arc::new(Barrier::new(n));
    let threads: Vec<_> = (0..n)
        .map(|i| {
            let (url, table, won, start) = (url.clone(), table.clone(), Arc::clone(&won), Arc::clone(&start));
            std::thread::spawn(move || {
                let lock = lock(&url, &table, &format!("instance-{i}"));
                run(async {
                    lock.try_acquire(&format!("own@{i}"), in_secs(60)).await.unwrap();
                    start.wait();
                    if lock.try_acquire("race@42", in_secs(60)).await.unwrap() {
                        won.fetch_add(1, Ordering::SeqCst);
                    }
                });
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
    assert_eq!(won.load(Ordering::SeqCst), 1, "exactly one instance runs the occurrence");

    run(async {
        let db = SqlDb::open(MySqlConnect(MysqlConfig::from_url(&url).unwrap()), 1).await.unwrap();
        db.execute(&format!("DROP TABLE `{table}`")).await.unwrap();
    });
}
