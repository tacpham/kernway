//! `Jobs` (durable background jobs, KEP-0017) against a real MySQL / MariaDB server: the
//! table's DDL, enqueue in a transaction (a skipped unique job leaves the
//! transaction usable), the worker, retry, dead, counts. Needs `KERNWAY_MYSQL_URL`
//! (skipped without it).
#![cfg(feature = "mysql")]

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use kernway_orm_core::error::OrmError;
use kernway_orm_core::transaction::TransactionalDriver;
use kernway_orm_mysql::{MySqlConnect, MysqlConfig};
use kernway_orm_sql::{Enqueue, JobError, JobState, Jobs, SqlDb};
use rt_core::Shutdown;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Receipt {
    order: u32,
}

#[derive(Serialize, Deserialize)]
struct Flaky;

fn run<F: std::future::Future<Output = ()>>(f: F) {
    rt_core::Executor::new().unwrap().block_on(f).unwrap();
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let started = Instant::now();
    while !done() {
        assert!(started.elapsed() < Duration::from_secs(10), "timed out waiting for {what}");
        rt_core::sleep(Duration::from_millis(10)).await;
    }
}

#[test]
fn mysql_jobs_run_once_retry_and_die() {
    let Ok(url) = std::env::var("KERNWAY_MYSQL_URL") else { return };
    let cfg = MysqlConfig::from_url(&url).unwrap();
    let table = format!("kw_jobs_{}", std::process::id());
    let seen = Arc::new(Mutex::new(Vec::<String>::new()));
    let (s1, s2) = (Arc::clone(&seen), Arc::clone(&seen));
    let c = cfg.clone();
    let jobs = Jobs::new(move || MySqlConnect(c.clone()))
        .table(&table)
        .poll_every(Duration::from_millis(20))
        .job("receipt", move |job: Receipt, _| {
            s1.lock().unwrap().push(format!("receipt {}", job.order));
            async { Ok(()) }
        })
        .job("flaky", move |_: Flaky, ctx| {
            s2.lock().unwrap().push(format!("flaky {}", ctx.attempt));
            async { Err(JobError::retry_after(Duration::from_millis(10), "down")) }
        });
    run(async {
        jobs.ensure_table().await.unwrap();
        jobs.ensure_table().await.unwrap(); // idempotent
        let db = SqlDb::open(MySqlConnect(cfg.clone()), 2).await.unwrap();
        let mut ids = Vec::new();
        for (order, commit) in [(1, true), (2, false), (3, true)] {
            let j = jobs.clone();
            let r: Result<_, OrmError> = db
                .transaction(move |tx| {
                    Box::pin(async move {
                        let id = j.enqueue_with(&tx, &Receipt { order }, Enqueue::new().unique(&format!("receipt:{order}"))).await?;
                        // A twin is skipped without an error: the transaction goes on.
                        let twin = j.enqueue_with(&tx, &Receipt { order }, Enqueue::new().unique(&format!("receipt:{order}"))).await?;
                        assert!(twin.is_none());
                        if commit { Ok(id) } else { Err(OrmError::Query("rolled back".into())) }
                    })
                })
                .await;
            assert_eq!(r.is_ok(), commit);
            if let Ok(Some(id)) = r {
                ids.push(id);
            }
        }
        let flaky = jobs.enqueue_now_with(&Flaky, Enqueue::new().max_attempts(2)).await.unwrap().unwrap();
        assert_eq!(jobs.counts().await.unwrap()["default"].queued, 3);

        let stop = Shutdown::new();
        rt_core::spawn(jobs.clone().run(stop.clone()));
        until("everything", || seen.lock().unwrap().len() == 4).await;
        let mut done = false;
        for _ in 0..200 {
            let mut states = Vec::new();
            for id in ids.iter().chain([&flaky]) {
                states.push(jobs.status(id).await.unwrap().unwrap().state);
            }
            if states == [JobState::Done, JobState::Done, JobState::Dead] {
                done = true;
                break;
            }
            rt_core::sleep(Duration::from_millis(20)).await;
        }
        stop.trigger();
        assert!(done, "two receipts done, the flaky one dead");
        let mut lines = seen.lock().unwrap().clone();
        lines.sort();
        assert_eq!(lines, ["flaky 1", "flaky 2", "receipt 1", "receipt 3"]);
        assert_eq!(jobs.dead(10).await.unwrap().len(), 1);
        assert!(jobs.retry_dead(&flaky).await.unwrap());
        assert_eq!(jobs.counts().await.unwrap()["default"].queued, 1);
        db.execute(&format!("DROP TABLE `{table}`")).await.unwrap();
    });
}
