//! `Jobs` (durable background jobs, KEP-0017) against a real SQLite file:
//! enqueued in a transaction, run by the worker, retried, dead, revived, unique,
//! delayed, prioritised, cancelled, timed out, shared by two workers.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use kernway_orm_core::error::OrmError;
use kernway_orm_core::transaction::TransactionalDriver;
use kernway_orm_sql::{Enqueue, JobError, JobOptions, JobState, Jobs, SqlDb};
use kernway_orm_sqlite::{SqliteConfig, SqliteConnect};
use rt_core::Shutdown;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Receipt {
    order: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Flaky {
    fail_times: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Doomed;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Slow {
    ms: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Boom;

fn run<F: std::future::Future<Output = ()>>(f: F) {
    rt_core::Executor::new().unwrap().block_on(f).unwrap();
}

struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Self {
        let d = std::env::temp_dir().join(format!("kw-jobs-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        Self(d)
    }

    fn config(&self) -> SqliteConfig {
        SqliteConfig::file(self.0.join("app.db")).busy_timeout(Duration::from_secs(5))
    }

    fn connect(&self) -> SqliteConnect {
        SqliteConnect(self.config())
    }

    /// Jobs whose handlers write what they did to `log`.
    fn jobs(&self, log: &Log) -> Jobs<SqliteConnect> {
        let config = self.config();
        let (l1, l2, l3, l4) = (log.clone(), log.clone(), log.clone(), log.clone());
        Jobs::new(move || SqliteConnect(config.clone()))
            .poll_every(Duration::from_millis(20))
            .job("receipt", move |job: Receipt, ctx| {
                let log = l1.clone();
                async move {
                    log.push(format!("receipt {} attempt {}", job.order, ctx.attempt));
                    Ok(())
                }
            })
            .job("flaky", move |job: Flaky, ctx| {
                let log = l2.clone();
                async move {
                    log.push(format!("flaky attempt {}", ctx.attempt));
                    if ctx.attempt <= job.fail_times {
                        Err(JobError::retry_after(Duration::from_millis(10), "processor down"))
                    } else {
                        Ok(())
                    }
                }
            })
            .job("doomed", move |_: Doomed, _| {
                let log = l3.clone();
                async move {
                    log.push("doomed".to_string());
                    Err(JobError::fail("the order no longer exists"))
                }
            })
            .job_with("slow", JobOptions::new().timeout(Duration::from_millis(100)).max_attempts(1), move |job: Slow, _| {
                let log = l4.clone();
                async move {
                    rt_core::sleep(Duration::from_millis(job.ms)).await;
                    log.push(format!("slow {}", job.ms));
                    Ok(())
                }
            })
            .job("boom", |_: Boom, ctx| async move {
                if ctx.attempt == 1 {
                    panic!("kaboom");
                }
                Ok(())
            })
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<String>>>);

impl Log {
    fn push(&self, s: String) {
        self.0.lock().unwrap().push(s);
    }

    fn lines(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

/// Start the worker; returns the signal that stops it.
fn start(jobs: &Jobs<SqliteConnect>) -> Shutdown {
    let stop = Shutdown::new();
    rt_core::spawn(jobs.clone().run(stop.clone()));
    stop
}

/// Wait (up to 5 s) until `done` holds.
async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let started = Instant::now();
    while !done() {
        assert!(started.elapsed() < Duration::from_secs(5), "timed out waiting for {what}");
        rt_core::sleep(Duration::from_millis(10)).await;
    }
}

async fn state(jobs: &Jobs<SqliteConnect>, id: &kernway_orm_sql::JobId) -> JobState {
    jobs.status(id).await.unwrap().expect("the job exists").state
}

#[test]
fn a_job_exists_only_if_its_transaction_commits_and_then_runs_once() {
    let dir = Dir::new("commit");
    let log = Log::default();
    let jobs = dir.jobs(&log);
    run(async {
        jobs.ensure_table().await.unwrap();
        let db = SqlDb::open(dir.connect(), 2).await.unwrap();
        db.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY)").await.unwrap();

        let j = jobs.clone();
        let id = db
            .transaction(move |tx| {
                Box::pin(async move {
                    tx.execute_with("INSERT INTO orders (id) VALUES (1)", &[]).await?;
                    j.enqueue(&tx, &Receipt { order: 1 }).await
                })
            })
            .await
            .unwrap();
        let j = jobs.clone();
        let rolled_back: Result<(), OrmError> = db
            .transaction(move |tx| {
                Box::pin(async move {
                    j.enqueue(&tx, &Receipt { order: 2 }).await?;
                    Err(OrmError::Query("card declined".into()))
                })
            })
            .await;
        assert!(rolled_back.is_err());
        assert_eq!(state(&jobs, &id).await, JobState::Queued);

        let stop = start(&jobs);
        until("the receipt", || !log.lines().is_empty()).await;
        let mut done = false;
        for _ in 0..100 {
            if state(&jobs, &id).await == JobState::Done {
                done = true;
                break;
            }
            rt_core::sleep(Duration::from_millis(10)).await;
        }
        assert!(done, "the job is recorded done");
        rt_core::sleep(Duration::from_millis(100)).await;
        stop.trigger();
        assert_eq!(log.lines(), vec!["receipt 1 attempt 1"], "once, and never the rolled-back one");
    });
}

#[test]
fn a_failing_job_is_retried_until_it_succeeds() {
    let dir = Dir::new("retry");
    let log = Log::default();
    let jobs = dir.jobs(&log);
    run(async {
        jobs.ensure_table().await.unwrap();
        let id = jobs.enqueue_now(&Flaky { fail_times: 2 }).await.unwrap();
        let stop = start(&jobs);
        until("three attempts", || log.lines().len() == 3).await;
        rt_core::sleep(Duration::from_millis(50)).await;
        stop.trigger();
        let status = jobs.status(&id).await.unwrap().unwrap();
        assert_eq!(status.state, JobState::Done);
        assert_eq!(status.attempts, 3);
        assert_eq!(status.last_error.as_deref(), Some("processor down"), "the last failure stays visible");
        assert_eq!(log.lines(), vec!["flaky attempt 1", "flaky attempt 2", "flaky attempt 3"]);
    });
}

#[test]
fn a_job_out_of_attempts_is_dead_and_can_be_revived() {
    let dir = Dir::new("dead");
    let log = Log::default();
    let jobs = dir.jobs(&log);
    run(async {
        jobs.ensure_table().await.unwrap();
        let out_of_tries = jobs.enqueue_now_with(&Flaky { fail_times: 5 }, Enqueue::new().max_attempts(2)).await.unwrap().unwrap();
        let doomed = jobs.enqueue_now(&Doomed).await.unwrap();
        let stop = start(&jobs);
        until("both dead", || log.lines().len() == 3).await;
        rt_core::sleep(Duration::from_millis(50)).await;

        assert_eq!(state(&jobs, &out_of_tries).await, JobState::Dead);
        let dead = jobs.status(&doomed).await.unwrap().unwrap();
        assert_eq!((dead.state, dead.attempts), (JobState::Dead, 1), "JobError::fail is dead at once");
        assert_eq!(dead.last_error.as_deref(), Some("the order no longer exists"));
        let listed: Vec<_> = jobs.dead(10).await.unwrap().into_iter().map(|s| s.id).collect();
        assert_eq!(listed.len(), 2);
        let counts = jobs.counts().await.unwrap();
        assert_eq!(counts["default"].dead, 2);

        // Revived, it runs again from attempt 1 (and fails twice more: 2 attempts).
        assert!(jobs.retry_dead(&out_of_tries).await.unwrap());
        assert!(!jobs.retry_dead(&out_of_tries).await.unwrap(), "no longer dead");
        until("two more attempts", || log.lines().len() == 5).await;
        stop.trigger();
        assert_eq!(log.lines()[3], "flaky attempt 1");
    });
}

#[test]
fn a_unique_job_is_skipped_while_its_twin_is_live() {
    let dir = Dir::new("unique");
    let log = Log::default();
    let jobs = dir.jobs(&log);
    run(async {
        jobs.ensure_table().await.unwrap();
        let once = Enqueue::new().unique("receipt:9");
        let first = jobs.enqueue_now_with(&Receipt { order: 9 }, once.clone()).await.unwrap();
        assert!(first.is_some());
        assert_eq!(jobs.enqueue_now_with(&Receipt { order: 9 }, once.clone()).await.unwrap(), None, "a twin is waiting");

        // In a transaction the skip does not spoil the transaction.
        let db = SqlDb::open(dir.connect(), 1).await.unwrap();
        let (j, o) = (jobs.clone(), once.clone());
        let skipped = db
            .transaction(move |tx| {
                Box::pin(async move {
                    let skipped = j.enqueue_with(&tx, &Receipt { order: 9 }, o).await?;
                    tx.execute_with("CREATE TABLE after_skip (x INTEGER)", &[]).await?;
                    Ok(skipped)
                })
            })
            .await
            .unwrap();
        assert_eq!(skipped, None);

        let stop = start(&jobs);
        until("the receipt", || log.lines().len() == 1).await;
        let first = first.unwrap();
        for _ in 0..100 {
            if state(&jobs, &first).await == JobState::Done {
                break;
            }
            rt_core::sleep(Duration::from_millis(10)).await;
        }
        assert!(jobs.enqueue_now_with(&Receipt { order: 9 }, once).await.unwrap().is_some(), "the key is free once it is done");
        until("the second receipt", || log.lines().len() == 2).await;
        stop.trigger();
    });
}

#[test]
fn delayed_jobs_wait_and_priority_goes_first() {
    let dir = Dir::new("order");
    let log = Log::default();
    let jobs = dir.jobs(&log).queue("default", 1);
    run(async {
        jobs.ensure_table().await.unwrap();
        jobs.enqueue_now_with(&Receipt { order: 1 }, Enqueue::new().delay(Duration::from_millis(300))).await.unwrap();
        jobs.enqueue_now(&Receipt { order: 2 }).await.unwrap();
        jobs.enqueue_now_with(&Receipt { order: 3 }, Enqueue::new().priority(10)).await.unwrap();
        let stop = start(&jobs);
        until("the two due ones", || log.lines().len() == 2).await;
        assert_eq!(log.lines(), vec!["receipt 3 attempt 1", "receipt 2 attempt 1"], "priority first");
        rt_core::sleep(Duration::from_millis(100)).await;
        assert_eq!(log.lines().len(), 2, "the delayed one is not due yet");
        until("the delayed one", || log.lines().len() == 3).await;
        stop.trigger();
    });
}

#[test]
fn a_job_is_cancelled_only_before_it_runs() {
    let dir = Dir::new("cancel");
    let log = Log::default();
    let jobs = dir.jobs(&log);
    run(async {
        jobs.ensure_table().await.unwrap();
        let later = jobs.enqueue_now_with(&Receipt { order: 1 }, Enqueue::new().delay(Duration::from_secs(60))).await.unwrap().unwrap();
        assert!(jobs.cancel(&later).await.unwrap());
        assert_eq!(state(&jobs, &later).await, JobState::Cancelled);
        assert!(!jobs.cancel(&later).await.unwrap(), "already cancelled");
        assert!(!jobs.cancel(&kernway_orm_sql::JobId::new("nope")).await.unwrap());
        assert!(jobs.status(&kernway_orm_sql::JobId::new("nope")).await.unwrap().is_none());
    });
}

#[test]
fn a_run_past_its_time_limit_and_a_panicking_run_both_count_as_failures() {
    let dir = Dir::new("limits");
    let log = Log::default();
    let jobs = dir.jobs(&log);
    run(async {
        jobs.ensure_table().await.unwrap();
        let slow = jobs.enqueue_now(&Slow { ms: 2_000 }).await.unwrap();
        let quick = jobs.enqueue_now(&Slow { ms: 1 }).await.unwrap();
        let boom = jobs.enqueue_now_with(&Boom, Enqueue::new().max_attempts(3)).await.unwrap().unwrap();
        let stop = start(&jobs);
        until("the quick one", || log.lines().contains(&"slow 1".to_string())).await;
        let mut seen = (false, false);
        for _ in 0..300 {
            seen = (state(&jobs, &slow).await == JobState::Dead, state(&jobs, &boom).await == JobState::Done);
            if seen == (true, true) {
                break;
            }
            rt_core::sleep(Duration::from_millis(20)).await;
        }
        stop.trigger();
        assert_eq!(seen, (true, true), "the slow one timed out (1 attempt), the panic was retried");
        let slow = jobs.status(&slow).await.unwrap().unwrap();
        assert!(slow.last_error.unwrap().contains("timed out"));
        assert_eq!(state(&jobs, &quick).await, JobState::Done);
        assert!(!log.lines().contains(&"slow 2000".to_string()), "a timed-out run is dropped");
    });
}

#[test]
fn two_workers_on_one_table_run_each_job_once() {
    let dir = Dir::new("shared");
    let log = Log::default();
    let a = dir.jobs(&log).holder("a");
    let b = dir.jobs(&log).holder("b");
    run(async {
        a.ensure_table().await.unwrap();
        for order in 0..40 {
            a.enqueue_now(&Receipt { order }).await.unwrap();
        }
        let (stop_a, stop_b) = (start(&a), start(&b));
        until("all forty", || log.lines().len() >= 40).await;
        rt_core::sleep(Duration::from_millis(200)).await;
        stop_a.trigger();
        stop_b.trigger();
        let mut lines = log.lines();
        lines.sort();
        lines.dedup();
        assert_eq!(lines.len(), 40, "no job ran twice");
        assert_eq!(log.lines().len(), 40);
    });
}

#[test]
fn a_running_job_renews_its_claim_so_another_worker_leaves_it_alone() {
    let dir = Dir::new("renew");
    let log = Log::default();
    // Claims of 90 ms: a 400 ms run outlives several and must keep renewing,
    // or worker b would take the job and run it a second time.
    let worker = |holder: &str| {
        let (config, log) = (dir.config(), log.clone());
        Jobs::new(move || SqliteConnect(config.clone()))
            .poll_every(Duration::from_millis(20))
            .claim_for(Duration::from_millis(90))
            .holder(holder)
            .job("long", move |job: Slow, _| {
                let log = log.clone();
                async move {
                    log.push("start".to_string());
                    rt_core::sleep(Duration::from_millis(job.ms)).await;
                    log.push("end".to_string());
                    Ok(())
                }
            })
    };
    let (a, b) = (worker("a"), worker("b"));
    run(async {
        a.ensure_table().await.unwrap();
        let stop_a = start(&a);
        let id = a.enqueue_now(&Slow { ms: 400 }).await.unwrap();
        until("the run to start", || log.lines().len() == 1).await;
        let stop_b = start(&b);
        until("the run to end", || log.lines().len() == 2).await;
        rt_core::sleep(Duration::from_millis(150)).await;
        stop_a.trigger();
        stop_b.trigger();
        assert_eq!(log.lines(), vec!["start", "end"], "ran once");
        assert_eq!(state(&a, &id).await, JobState::Done);
    });
}

#[test]
fn the_worker_stops_claiming_on_shutdown() {
    let dir = Dir::new("stop");
    let log = Log::default();
    let jobs = dir.jobs(&log);
    run(async {
        jobs.ensure_table().await.unwrap();
        let stop = Shutdown::new();
        let worker = jobs.clone();
        let finished = Arc::new(Mutex::new(false));
        let f = Arc::clone(&finished);
        let s = stop.clone();
        rt_core::spawn(async move {
            worker.run(s).await;
            *f.lock().unwrap() = true;
        });
        rt_core::sleep(Duration::from_millis(50)).await;
        stop.trigger();
        until("the worker to return", || *finished.lock().unwrap()).await;
        jobs.enqueue_now(&Receipt { order: 1 }).await.unwrap();
        rt_core::sleep(Duration::from_millis(100)).await;
        assert!(log.lines().is_empty(), "nothing runs after shutdown");
        // It may be started again in the same process.
        let stop = start(&jobs);
        until("the receipt", || log.lines().len() == 1).await;
        stop.trigger();
    });
}

#[test]
fn metrics_count_runs_by_kind_and_outcome_and_show_queue_sizes() {
    let dir = Dir::new("metrics");
    let log = Log::default();
    let registry = kernway_metrics::Registry::new();
    let jobs = dir.jobs(&log).metrics(&registry);
    run(async {
        jobs.ensure_table().await.unwrap();
        jobs.enqueue_now(&Receipt { order: 1 }).await.unwrap();
        jobs.enqueue_now(&Flaky { fail_times: 1 }).await.unwrap();
        jobs.enqueue_now(&Doomed).await.unwrap();
        let stop = start(&jobs);
        until("four runs", || log.lines().len() == 4).await;
        rt_core::sleep(Duration::from_millis(50)).await;
        stop.trigger();
        let text = kernway_metrics::exposition(&registry);
        for line in [
            "kernway_jobs_run_seconds_count{kind=\"receipt\",outcome=\"done\"} 1",
            "kernway_jobs_run_seconds_count{kind=\"flaky\",outcome=\"retry\"} 1",
            "kernway_jobs_run_seconds_count{kind=\"flaky\",outcome=\"done\"} 1",
            "kernway_jobs_run_seconds_count{kind=\"doomed\",outcome=\"dead\"} 1",
        ] {
            assert!(text.contains(line), "missing {line} in:\n{text}");
        }
        for state in ["queued", "running", "dead"] {
            let series = format!("kernway_jobs_queue_size{{queue=\"default\",state=\"{state}\"}}");
            assert!(text.contains(&series), "missing {series} in:\n{text}");
        }
    });
}

#[test]
fn the_dev_panel_lists_dead_jobs_and_retries_one() {
    let dir = Dir::new("panel");
    let log = Log::default();
    let jobs = dir.jobs(&log);
    run(async {
        jobs.ensure_table().await.unwrap();
        let doomed = jobs.enqueue_now(&Doomed).await.unwrap();
        let stop = start(&jobs);
        until("dead", || log.lines().len() == 1).await;
        rt_core::sleep(Duration::from_millis(50)).await;
        stop.trigger();

        let panel = jobs.dev_panel();
        let page = panel(kernway_core::request::Request::new("GET", "/__kernway/jobs")).await;
        let html = String::from_utf8(page.body_bytes().to_vec()).unwrap();
        assert!(html.contains("the order no longer exists"), "{html}");
        assert!(html.contains(&format!("value=\"{}\"", doomed.as_str())), "a retry button: {html}");

        let mut post = kernway_core::request::Request::new("POST", "/__kernway/jobs");
        post.body = format!("retry={}", doomed.as_str()).into_bytes();
        let back = panel(post).await;
        assert_eq!(back.status.0, 303);
        assert!(back.headers.get("location").unwrap().starts_with("/__kernway/jobs?note=Job%20"));
        assert_eq!(state(&jobs, &doomed).await, JobState::Queued);
    });
}
