//! `SqlJobLock` (KEP-0012's lock in a SQL table) against a real SQLite file that
//! several "instances" share — separate lock values with their own connections,
//! as separate processes would have.

use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, SystemTime};

use kernway_orm_sql::{SqlDb, SqlJobLock, Value};
use kernway_orm_sqlite::{SqliteConfig, SqliteConnect};
use kernway_scheduler::JobLock;

fn run<F: std::future::Future<Output = ()>>(f: F) {
    rt_core::Executor::new().unwrap().block_on(f).unwrap();
}

struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Self {
        let d = std::env::temp_dir().join(format!("kw-job-lock-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        Self(d)
    }

    /// One instance's lock on the shared database file.
    fn lock(&self, holder: &str) -> SqlJobLock<SqliteConnect> {
        let path = self.0.join("locks.db");
        SqlJobLock::new(move || SqliteConnect(SqliteConfig::file(&path).busy_timeout(Duration::from_secs(5)))).holder(holder)
    }

    fn db(&self) -> SqliteConnect {
        SqliteConnect(SqliteConfig::file(self.0.join("locks.db")))
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn in_secs(s: u64) -> SystemTime {
    SystemTime::now() + Duration::from_secs(s)
}

#[test]
fn an_occurrence_goes_to_one_instance_and_another_occurrence_is_free() {
    let dir = Dir::new("one");
    let (edge, cloud) = (dir.lock("edge"), dir.lock("cloud"));
    run(async {
        assert!(edge.try_acquire("close-day@1000", in_secs(60)).await.unwrap(), "first taker wins");
        assert!(!cloud.try_acquire("close-day@1000", in_secs(60)).await.unwrap(), "held by edge");
        assert!(!edge.try_acquire("close-day@1000", in_secs(60)).await.unwrap(), "not re-entrant: one run per occurrence");
        assert!(cloud.try_acquire("close-day@2000", in_secs(60)).await.unwrap(), "the next occurrence is another key");
        assert!(cloud.try_acquire("payroll@1000", in_secs(60)).await.unwrap(), "another job is another key");
    });
}

#[test]
fn a_dead_holders_expired_lease_is_taken_over_and_recorded() {
    let dir = Dir::new("expired");
    let (dead, alive) = (dir.lock("dead"), dir.lock("alive"));
    run(async {
        let past = SystemTime::now() - Duration::from_secs(1);
        assert!(dead.try_acquire("sync@5", past).await.unwrap());
        assert!(alive.try_acquire("sync@5", in_secs(60)).await.unwrap(), "the lease ran out: take it over");
        assert!(!dead.try_acquire("sync@5", in_secs(60)).await.unwrap(), "now alive holds it");
        let db = SqlDb::open(dir.db(), 1).await.unwrap();
        let by = db.query_scalar("SELECT locked_by FROM kernway_job_lock WHERE name = 'sync@5'", &[]).await.unwrap();
        assert_eq!(by, Value::Text("alive".into()));
    });
}

#[test]
fn rows_older_than_a_day_are_cleaned_up_by_the_next_taker() {
    let dir = Dir::new("cleanup");
    let lock = dir.lock("a");
    run(async {
        let two_days_ago = SystemTime::now() - Duration::from_secs(2 * 24 * 3600);
        assert!(lock.try_acquire("old@1", two_days_ago).await.unwrap());
        assert!(lock.try_acquire("new@2", in_secs(60)).await.unwrap());
        let db = SqlDb::open(dir.db(), 1).await.unwrap();
        let n = db.query_scalar("SELECT COUNT(*) FROM kernway_job_lock", &[]).await.unwrap();
        assert_eq!(n, Value::Int(1), "only the live occurrence is left");
    });
}

#[test]
fn many_instances_racing_for_one_occurrence_elect_exactly_one() {
    let dir = Arc::new(Dir::new("race"));
    // The table exists before the race, as it would after the first deploy.
    run(async {
        assert!(dir.lock("setup").try_acquire("warmup@0", in_secs(60)).await.unwrap());
    });
    let (n, won) = (8, Arc::new(AtomicUsize::new(0)));
    let start = Arc::new(Barrier::new(n));
    let threads: Vec<_> = (0..n)
        .map(|i| {
            let (dir, won, start) = (Arc::clone(&dir), Arc::clone(&won), Arc::clone(&start));
            std::thread::spawn(move || {
                let lock = dir.lock(&format!("instance-{i}"));
                run(async {
                    // Open the connection first so the race is on the statements.
                    lock.try_acquire(&format!("own@{i}"), in_secs(60)).await.unwrap();
                    start.wait();
                    if lock.try_acquire("close-day@42", in_secs(60)).await.unwrap() {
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
}

#[test]
fn the_table_can_be_managed_elsewhere() {
    let dir = Dir::new("existing");
    let lock = dir.lock("a").table("jobs_lease").existing_table();
    run(async {
        assert!(lock.try_acquire("x@1", in_secs(60)).await.is_err(), "no table, and it was told not to create one");
        let db = SqlDb::open(dir.db(), 1).await.unwrap();
        db.execute(&lock.create_table_sql()).await.unwrap();
        assert!(lock.try_acquire("x@1", in_secs(60)).await.unwrap());
    });
}
