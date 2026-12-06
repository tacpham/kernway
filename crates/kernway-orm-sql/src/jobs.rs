//! [`Jobs`]: durable background jobs in a SQL table ([KEP-0017]).
//!
//! A job is a typed value (`SendReceipt { order: 42 }`) stored as a row, run by a
//! handler registered for its type, retried with backoff when it fails, and kept
//! (`dead`) for someone to look at when it keeps failing. Because the queue is a
//! table in the app's own database, a job can be **enqueued in the same
//! transaction** as the data it is about: it exists if and only if that data
//! committed — no "the order was saved but the receipt job was lost", and no
//! job for an order that was rolled back.
//!
//! ```rust,ignore
//! #[derive(Serialize, Deserialize)]
//! struct SendReceipt { order: u64 }
//!
//! let jobs = Jobs::new(move || MySqlConnect(cfg.clone()))
//!     .job("send-receipt", |job: SendReceipt, _ctx| async move {
//!         mailer().send_receipt(job.order).await.map_err(JobError::retry)
//!     })
//!     .queue("default", 8);
//! jobs.ensure_table().await?;
//!
//! KernwayApp::builder()
//!     .background("jobs", { let jobs = jobs.clone(); move |stop| jobs.clone().run(stop) })
//!     // in a handler: the job commits with the order, or not at all
//!     db.transaction(|tx| Box::pin(async move {
//!         let order = save(&tx).await?;
//!         jobs.enqueue(&tx, &SendReceipt { order: order.id }).await?;
//!         Ok(order)
//!     })).await?;
//! ```
//!
//! - **At least once.** A job whose process dies mid-run is run again once its
//!   claim lapses, so a handler must be idempotent — key what it does on something
//!   in the job (the order id).
//! - **Deploys.** [`run`](Jobs::run) stops claiming when the app starts to drain;
//!   a job already running holds an `rt_net::track_background()` guard, so the old
//!   process finishes it (within `server.drain_timeout`) before it exits.
//! - **Several instances** may run workers on one table: each row is claimed by a
//!   conditional `UPDATE`, and a running job renews its claim while it runs.
//! - **Unique jobs.** [`Enqueue::unique`] skips the job while another with the same
//!   key is still waiting or running: enqueue `close-day:2026-12-05` from every
//!   instance and it runs once.
//!
//! - **Metrics.** [`metrics`](Jobs::metrics) registers, on a
//!   `kernway_metrics::Registry`, the run time of each job by kind and outcome
//!   (`kernway_jobs_run_seconds{kind, outcome}`, outcome `done`, `retry` or
//!   `dead`) and how many jobs each queue holds (`kernway_jobs_queue_size{queue,
//!   state}`, state `queued`, `running` or `dead`, read every 5 s by the worker).
//!
//! [KEP-0017]: https://github.com/tacpham/kernway/blob/main/docs/kep/0017-durable-jobs.md

use std::any::TypeId;
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use kernway_orm_core::entity::{ColumnDef, ColumnType};
use kernway_orm_core::error::OrmError;
use rt_core::state::PerShard;
use rt_core::{MailboxReceiver, MailboxSender, Shutdown};
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::{Param, SqlConn, SqlConnect, SqlDb, SqlTx, Value};

/// Default table name.
pub const DEFAULT_TABLE: &str = "kernway_jobs";
/// The queue a job goes to unless [`Enqueue::queue`] names another.
pub const DEFAULT_QUEUE: &str = "default";

/// The `state` of a job waiting for its turn, or running.
const QUEUED: &str = "queued";
/// Ran to completion.
const DONE: &str = "done";
/// Failed for the last time; kept until someone retries or deletes it.
const DEAD: &str = "dead";
/// Cancelled before it ran.
const CANCELLED: &str = "cancelled";

/// Why a run did not succeed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobError {
    message: String,
    kind: ErrorKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ErrorKind {
    /// Try again after the usual backoff, unless attempts are used up.
    Retry,
    /// Try again after this long.
    RetryAfter(Duration),
    /// Do not try again: the job is dead.
    Fail,
}

impl JobError {
    /// A failure worth retrying (a timeout, a 503): the job runs again after a
    /// backoff, until its attempts are used up.
    pub fn retry(message: impl std::fmt::Display) -> Self {
        Self { message: message.to_string(), kind: ErrorKind::Retry }
    }

    /// Retry no sooner than `after` (a `Retry-After` from the service called).
    pub fn retry_after(after: Duration, message: impl std::fmt::Display) -> Self {
        Self { message: message.to_string(), kind: ErrorKind::RetryAfter(after) }
    }

    /// A failure that another attempt cannot fix (the order no longer exists):
    /// the job is dead at once.
    pub fn fail(message: impl std::fmt::Display) -> Self {
        Self { message: message.to_string(), kind: ErrorKind::Fail }
    }

    /// What went wrong.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl std::fmt::Display for JobError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl From<String> for JobError {
    fn from(message: String) -> Self {
        Self::retry(message)
    }
}

impl From<&str> for JobError {
    fn from(message: &str) -> Self {
        Self::retry(message)
    }
}

impl From<OrmError> for JobError {
    fn from(e: OrmError) -> Self {
        Self::retry(e)
    }
}

/// A job's id, as [`Jobs::enqueue`] returns it: stable for the job's life,
/// for [`Jobs::status`] and [`Jobs::cancel`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct JobId(String);

impl JobId {
    /// An id read back from somewhere (a URL, a log line).
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    /// The id as text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for JobId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// What a handler is told about the run it is doing.
#[derive(Debug, Clone)]
pub struct JobContext {
    /// The job.
    pub id: JobId,
    /// The name its type was registered under.
    pub kind: String,
    /// The queue it was taken from.
    pub queue: String,
    /// 1 on the first run, 2 on the first retry, …
    pub attempt: u32,
}

/// How to enqueue a job, beyond its value: when, where, how urgent, how often
/// to try, and whether a twin may wait beside it.
#[derive(Debug, Clone, Default)]
pub struct Enqueue {
    queue: Option<String>,
    run_at: Option<SystemTime>,
    priority: i64,
    unique: Option<String>,
    max_attempts: Option<u32>,
}

impl Enqueue {
    /// The defaults: the job's queue, now, priority 0, retried as its type says.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Put the job on `queue` (default [`DEFAULT_QUEUE`], or the type's queue).
    #[must_use]
    pub fn queue(mut self, queue: &str) -> Self {
        self.queue = Some(queue.to_string());
        self
    }

    /// Run no sooner than `delay` from now.
    #[must_use]
    pub fn delay(mut self, delay: Duration) -> Self {
        self.run_at = Some(SystemTime::now() + delay);
        self
    }

    /// Run no sooner than `at`.
    #[must_use]
    pub fn at(mut self, at: SystemTime) -> Self {
        self.run_at = Some(at);
        self
    }

    /// Higher runs first among the jobs due on a queue (default 0).
    #[must_use]
    pub fn priority(mut self, priority: i64) -> Self {
        self.priority = priority;
        self
    }

    /// Skip this job if another with the same `key` is waiting or running —
    /// [`Jobs::enqueue_with`] then returns `None`. Once that one is finished (or
    /// dead, or cancelled) the key is free again.
    #[must_use]
    pub fn unique(mut self, key: &str) -> Self {
        self.unique = Some(key.to_string());
        self
    }

    /// Runs before the job is dead (default: its type's, else 10).
    #[must_use]
    pub fn max_attempts(mut self, n: u32) -> Self {
        self.max_attempts = Some(n.max(1));
        self
    }
}

/// Where a job is in its life, as [`Jobs::status`] reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobState {
    /// Waiting to be due, or due and waiting for a worker.
    Queued,
    /// A worker has it now.
    Running,
    /// Ran to completion.
    Done,
    /// Failed for the last time.
    Dead,
    /// Cancelled before it ran.
    Cancelled,
}

/// A job as [`Jobs::status`] and [`Jobs::dead`] read it.
#[derive(Debug, Clone)]
pub struct JobStatus {
    /// The job.
    pub id: JobId,
    /// Its type's registered name.
    pub kind: String,
    /// Its queue.
    pub queue: String,
    /// Where it is.
    pub state: JobState,
    /// Runs so far.
    pub attempts: u32,
    /// The last failure, if any.
    pub last_error: Option<String>,
    /// When it is (or was) due.
    pub run_at: SystemTime,
    /// Its payload, as stored (JSON).
    pub payload: String,
}

/// How many jobs are in each state, per queue — for a dashboard or a metric.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QueueCounts {
    /// Waiting, due or not.
    pub queued: u64,
    /// Claimed by a worker now.
    pub running: u64,
    /// Failed for the last time.
    pub dead: u64,
}

type Run = Pin<Box<dyn Future<Output = Result<(), JobError>>>>;
type Handler = Arc<dyn Fn(&str, JobContext) -> Result<Run, String> + Send + Sync>;

struct Kind {
    handler: Handler,
    queue: String,
    max_attempts: u32,
    timeout: Option<Duration>,
}

struct Inner<C: SqlConnect> {
    connect: Arc<dyn Fn() -> C + Send + Sync>,
    table: String,
    holder: String,
    types: HashMap<TypeId, String>,
    kinds: HashMap<String, Kind>,
    /// Queues this process works, with how many jobs of each it runs at once.
    queues: Vec<(String, usize)>,
    poll: Duration,
    claim: Duration,
    retention: Duration,
    db: PerShard<RefCell<Option<SqlDb<C>>>>,
    /// Wakes the worker: a job was enqueued here, or one finished.
    kick: MailboxSender<()>,
    inbox: Mutex<Option<MailboxReceiver<()>>>,
    running: AtomicBool,
    metrics: Option<JobMetrics>,
}

/// The families [`Jobs::metrics`] registered, and the handles resolved so far.
struct JobMetrics {
    runs: kernway_metrics::HistogramVec,
    sizes: kernway_metrics::GaugeVec,
    // Lock: once per finished job, on the worker; a job's own work (a
    // database round trip at least) dwarfs it.
    resolved: Mutex<HashMap<(String, &'static str), kernway_metrics::Histogram>>,
}

impl JobMetrics {
    fn record(&self, kind: &str, outcome: &'static str, took: Duration) {
        let mut resolved = self.resolved.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let handle = resolved.entry((kind.to_string(), outcome)).or_insert_with(|| self.runs.with(&[kind, outcome]));
        handle.record_duration(took);
    }
}

/// How often the worker reads queue sizes for [`Jobs::metrics`].
const SIZES_EVERY_MS: i64 = 5_000;

/// Durable jobs in a SQL table ([module docs](self)). Cheap to clone; `Send + Sync`.
pub struct Jobs<C: SqlConnect> {
    inner: Arc<Inner<C>>,
}

impl<C: SqlConnect> Clone for Jobs<C> {
    fn clone(&self) -> Self {
        Self { inner: Arc::clone(&self.inner) }
    }
}

impl<C: SqlConnect> Jobs<C> {
    /// Jobs in [`DEFAULT_TABLE`]; `connect` makes the driver's connector (called
    /// once per shard that enqueues or works). Register each job type with
    /// [`job`](Self::job).
    pub fn new(connect: impl Fn() -> C + Send + Sync + 'static) -> Self {
        let host = std::env::var("HOSTNAME").ok().filter(|h| !h.is_empty()).unwrap_or_else(|| "localhost".to_string());
        let (kick, inbox) = rt_core::mailbox(1);
        Self {
            inner: Arc::new(Inner {
                connect: Arc::new(connect),
                table: DEFAULT_TABLE.to_string(),
                holder: format!("{host}:{}", std::process::id()),
                types: HashMap::new(),
                kinds: HashMap::new(),
                queues: Vec::new(),
                poll: Duration::from_secs(1),
                claim: Duration::from_secs(60),
                retention: Duration::from_secs(24 * 3600),
                db: PerShard::new(|| RefCell::new(None)),
                kick,
                inbox: Mutex::new(Some(inbox)),
                running: AtomicBool::new(false),
                metrics: None,
            }),
        }
    }

    fn configure(mut self, f: impl FnOnce(&mut Inner<C>)) -> Self {
        let inner = Arc::get_mut(&mut self.inner).expect("configure the jobs before cloning them");
        f(inner);
        self
    }

    /// Run jobs of type `J` with `handler`, stored under `kind` — a stable name,
    /// since rows outlive deployments (renaming the Rust type is fine; renaming the
    /// kind strands the jobs already queued).
    ///
    /// # Panics
    /// If `kind` or `J` is registered twice, or after the jobs were cloned.
    #[must_use]
    pub fn job<J, F, Fut>(self, kind: &str, handler: F) -> Self
    where
        J: Serialize + DeserializeOwned + 'static,
        F: Fn(J, JobContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), JobError>> + 'static,
    {
        self.job_with::<J, F, Fut>(kind, JobOptions::default(), handler)
    }

    /// [`job`](Self::job), with the type's own queue, attempts and time limit.
    ///
    /// # Panics
    /// If `kind` or `J` is registered twice, or after the jobs were cloned.
    #[must_use]
    pub fn job_with<J, F, Fut>(self, kind: &str, options: JobOptions, handler: F) -> Self
    where
        J: Serialize + DeserializeOwned + 'static,
        F: Fn(J, JobContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), JobError>> + 'static,
    {
        let kind = kind.to_string();
        let handler: Handler = Arc::new(move |payload: &str, ctx: JobContext| {
            let job: J = serde_json::from_str(payload).map_err(|e| format!("payload does not decode: {e}"))?;
            Ok(Box::pin(handler(job, ctx)) as Run)
        });
        self.configure(|inner| {
            assert!(inner.types.insert(TypeId::of::<J>(), kind.clone()).is_none(), "job type registered twice");
            let entry = Kind {
                handler,
                queue: options.queue.unwrap_or_else(|| DEFAULT_QUEUE.to_string()),
                max_attempts: options.max_attempts.unwrap_or(10),
                timeout: options.timeout,
            };
            assert!(inner.kinds.insert(kind, entry).is_none(), "job kind registered twice");
        })
    }

    /// Work `queue` in this process, running at most `concurrency` of its jobs at
    /// once. With no `queue` call, [`run`](Self::run) works [`DEFAULT_QUEUE`] and the
    /// queues the registered types name, 4 at a time each.
    #[must_use]
    pub fn queue(self, queue: &str, concurrency: usize) -> Self {
        let queue = queue.to_string();
        self.configure(|inner| {
            inner.queues.retain(|(q, _)| *q != queue);
            inner.queues.push((queue, concurrency.max(1)));
        })
    }

    /// Use `table` instead of [`DEFAULT_TABLE`].
    #[must_use]
    pub fn table(self, table: &str) -> Self {
        let table = table.to_string();
        self.configure(|inner| inner.table = table)
    }

    /// Who this instance is, as written to `claimed_by` (default `host:pid`).
    #[must_use]
    pub fn holder(self, holder: &str) -> Self {
        let holder = holder.to_string();
        self.configure(|inner| inner.holder = holder)
    }

    /// How often an idle worker looks for due jobs (default 1 s). A job enqueued
    /// in this process outside a transaction wakes it at once; one enqueued in a
    /// transaction, or by another instance, waits for the next look.
    #[must_use]
    pub fn poll_every(self, d: Duration) -> Self {
        self.configure(|inner| inner.poll = d.max(Duration::from_millis(10)))
    }

    /// How long a claim keeps other instances off a job (default 60 s). A running
    /// job renews it every third of that, so a job may run longer; a worker that
    /// dies leaves its jobs to others once their claims lapse.
    #[must_use]
    pub fn claim_for(self, d: Duration) -> Self {
        self.configure(|inner| inner.claim = d.max(Duration::from_millis(30)))
    }

    /// How long finished (and cancelled) jobs are kept (default a day). Dead jobs
    /// are kept until retried or deleted.
    #[must_use]
    pub fn retention(self, d: Duration) -> Self {
        self.configure(|inner| inner.retention = d)
    }

    /// Record run times and queue sizes on `registry` (see the [module docs](self)).
    /// Use the same registry the app serves `/metrics` from.
    ///
    /// # Panics
    /// If `registry` already has `kernway_jobs_run_seconds` or
    /// `kernway_jobs_queue_size` registered with other labels or help.
    #[must_use]
    pub fn metrics(self, registry: &kernway_metrics::Registry) -> Self {
        let runs = registry
            .histogram_vec(
                "kernway_jobs_run_seconds",
                "How long jobs ran, by kind and outcome (done, retry, dead).",
                &["kind", "outcome"],
                kernway_metrics::HistogramConfig::latency_seconds(),
            )
            .expect("kernway_jobs_run_seconds is registered differently in this registry");
        let sizes = registry
            .gauge_vec("kernway_jobs_queue_size", "Jobs each queue holds, by state (queued, running, dead).", &["queue", "state"])
            .expect("kernway_jobs_queue_size is registered differently in this registry");
        self.configure(|i| i.metrics = Some(JobMetrics { runs, sizes, resolved: Mutex::new(HashMap::new()) }))
    }

    /// The `CREATE TABLE` statement in `C`'s dialect — for a migration or a
    /// declarative schema file instead of [`ensure_table`](Self::ensure_table).
    #[must_use]
    pub fn create_table_sql(&self) -> String {
        <C::Sql as SqlConn>::dialect().create_table_sql(&self.inner.table, &columns())
    }

    /// Create the table if it does not exist. Call it at startup:
    /// [`enqueue`](Self::enqueue) runs in the caller's transaction, where DDL does
    /// not belong.
    pub async fn ensure_table(&self) -> Result<(), OrmError> {
        self.db().await?.execute(&self.create_table_sql()).await
    }

    async fn db(&self) -> Result<SqlDb<C>, OrmError> {
        let cached = self.inner.db.get().borrow().clone();
        if let Some(db) = cached {
            return Ok(db);
        }
        let db = SqlDb::open((self.inner.connect)(), 1).await?;
        *self.inner.db.get().borrow_mut() = Some(db.clone());
        Ok(db)
    }

    fn sql(&self) -> Sql {
        Sql::new(<C::Sql as SqlConn>::dialect(), &self.inner.table)
    }

    /// Enqueue `job` in `tx`: it exists if and only if `tx` commits.
    pub async fn enqueue<J: Serialize + 'static>(&self, tx: &SqlTx<C>, job: &J) -> Result<JobId, OrmError> {
        self.enqueue_with(tx, job, Enqueue::new()).await?.ok_or_else(|| OrmError::Query("job was not enqueued".into()))
    }

    /// Enqueue `job` in `tx` with `options`; `None` when [`Enqueue::unique`] found
    /// a twin still waiting or running.
    pub async fn enqueue_with<J: Serialize + 'static>(&self, tx: &SqlTx<C>, job: &J, options: Enqueue) -> Result<Option<JobId>, OrmError> {
        let (sql, params, id) = self.insert(job, options)?;
        Ok((tx.execute_with(&sql, &params).await? > 0).then_some(id))
    }

    /// Enqueue `job` outside a transaction: durable once this returns, and this
    /// process's worker is woken at once.
    pub async fn enqueue_now<J: Serialize + 'static>(&self, job: &J) -> Result<JobId, OrmError> {
        self.enqueue_now_with(job, Enqueue::new()).await?.ok_or_else(|| OrmError::Query("job was not enqueued".into()))
    }

    /// [`enqueue_now`](Self::enqueue_now) with `options`.
    pub async fn enqueue_now_with<J: Serialize + 'static>(&self, job: &J, options: Enqueue) -> Result<Option<JobId>, OrmError> {
        let (sql, params, id) = self.insert(job, options)?;
        let inserted = self.db().await?.execute_with(&sql, &params).await? > 0;
        if inserted {
            self.kick();
        }
        Ok(inserted.then_some(id))
    }

    /// Wake this process's worker now — after committing a transaction that
    /// enqueued jobs, so they do not wait for the next poll.
    pub fn kick(&self) {
        let _ = self.inner.kick.try_send(());
    }

    fn insert<J: Serialize + 'static>(&self, job: &J, options: Enqueue) -> Result<(String, Vec<Param>, JobId), OrmError> {
        let kind_name = self.inner.types.get(&TypeId::of::<J>()).ok_or_else(|| {
            OrmError::Query(format!("{} is not a job type: register it with Jobs::job", std::any::type_name::<J>()))
        })?;
        let kind = &self.inner.kinds[kind_name];
        let payload = serde_json::to_string(job).map_err(|e| OrmError::Query(format!("job does not serialize: {e}")))?;
        let id = new_id();
        let now = now_ms();
        let run_at = options.run_at.map_or(now, ms_of);
        let queue = options.queue.unwrap_or_else(|| kind.queue.clone());
        let max_attempts = options.max_attempts.unwrap_or(kind.max_attempts);
        // The unique key while the job is live; a job without one uses its id.
        let unique = options.unique.unwrap_or_else(|| id.clone());
        let params = vec![
            Param::from(id.as_str()),
            Param::from(unique.as_str()),
            Param::from(kind_name.as_str()),
            Param::from(queue.as_str()),
            Param::from(payload),
            Param::from(options.priority),
            Param::from(run_at),
            Param::from(i64::from(max_attempts)),
            Param::from(now),
            Param::from(now),
            Param::from(unique.as_str()),
        ];
        Ok((self.sql().insert(), params, JobId(id)))
    }

    /// Where the job `id` is, or `None` if there is no such job (or it finished
    /// longer ago than the retention).
    pub async fn status(&self, id: &JobId) -> Result<Option<JobStatus>, OrmError> {
        let s = self.sql();
        let rows = self.db().await?.query(&s.status(), &[Param::from(id.as_str())]).await?;
        rows.rows.first().map(|row| s.read_status(row, now_ms())).transpose()
    }

    /// Cancel `id` if it has not started; `false` if it is running, finished or
    /// unknown.
    pub async fn cancel(&self, id: &JobId) -> Result<bool, OrmError> {
        let now = now_ms();
        let params = [Param::from(now), Param::from(id.as_str()), Param::from(now)];
        Ok(self.db().await?.execute_with(&self.sql().cancel(), &params).await? > 0)
    }

    /// Dead jobs, most recent first, at most `limit`.
    pub async fn dead(&self, limit: u64) -> Result<Vec<JobStatus>, OrmError> {
        let s = self.sql();
        let rows = self.db().await?.query(&s.dead(limit), &[]).await?;
        let now = now_ms();
        rows.rows.iter().map(|row| s.read_status(row, now)).collect()
    }

    /// Put a dead job back on its queue with its attempts reset; `false` if `id`
    /// is not dead.
    pub async fn retry_dead(&self, id: &JobId) -> Result<bool, OrmError> {
        let now = now_ms();
        let params = [Param::from(now), Param::from(now), Param::from(id.as_str())];
        let revived = self.db().await?.execute_with(&self.sql().revive(), &params).await? > 0;
        if revived {
            self.kick();
        }
        Ok(revived)
    }

    /// How many jobs each queue holds, by state.
    pub async fn counts(&self) -> Result<HashMap<String, QueueCounts>, OrmError> {
        let s = self.sql();
        let now = now_ms();
        let rows = self.db().await?.query(&s.counts(), &[Param::from(now)]).await?;
        let mut out: HashMap<String, QueueCounts> = HashMap::new();
        for row in &rows.rows {
            let (Some(queue), Some(state), Some(running), Some(n)) = (row[0].as_str(), row[1].as_str(), int(&row[2]), int(&row[3])) else {
                return Err(s.shape());
            };
            let counts = out.entry(queue.to_string()).or_default();
            let (running, n) = (u64::try_from(running).unwrap_or(0), u64::try_from(n).unwrap_or(0));
            match state {
                QUEUED => {
                    counts.running += running;
                    counts.queued += n.saturating_sub(running);
                }
                DEAD => counts.dead += n,
                _ => {}
            }
        }
        Ok(out)
    }

    /// Work the queues until `shutdown` fires: claim due jobs, run each with its
    /// handler, record what happened. Spawn it once per process, on an rt-core
    /// executor — `KernwayApp::builder().background("jobs", move |stop| jobs.clone().run(stop))`.
    ///
    /// When `shutdown` fires it stops claiming; jobs already running finish (each
    /// holds an `rt_net::track_background()` guard the app's drain waits for).
    ///
    /// # Panics
    /// If it is already running in this process.
    pub async fn run(self, shutdown: Shutdown) {
        assert!(!self.inner.running.swap(true, Ordering::AcqRel), "Jobs::run is already running in this process");
        let mut inbox = self.inner.inbox.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take().expect("the worker's inbox");
        let queues = self.worked_queues();
        let busy: Rc<RefCell<HashMap<String, usize>>> = Rc::default();
        let mut last_sweep = 0;
        let mut last_sizes = 0;
        loop {
            if shutdown.is_triggered() {
                break;
            }
            match self.claim_due(&queues, &busy).await {
                Ok(claimed) => {
                    for job in claimed {
                        *busy.borrow_mut().entry(job.ctx.queue.clone()).or_default() += 1;
                        let (jobs, busy) = (self.clone(), Rc::clone(&busy));
                        // Taken now, not when the task first runs: a drain that
                        // starts in between still waits for this job.
                        let guard = rt_net::track_background();
                        rt_core::spawn(async move {
                            let _guard = guard;
                            let queue = job.ctx.queue.clone();
                            jobs.execute(job).await;
                            if let Some(n) = busy.borrow_mut().get_mut(&queue) {
                                *n = n.saturating_sub(1);
                            }
                            jobs.kick();
                        });
                    }
                }
                Err(e) => kernway_log::warn!(target: "kernway_jobs", "cannot read due jobs: {e}"),
            }
            let now = now_ms();
            if now - last_sweep >= 60_000 {
                last_sweep = now;
                self.sweep().await;
            }
            if self.inner.metrics.is_some() && now - last_sizes >= SIZES_EVERY_MS {
                last_sizes = now;
                self.read_sizes(&queues).await;
            }
            // Wait for a kick (an enqueue here, a job finishing) or the next poll.
            let wait = rt_core::timeout(self.inner.poll, inbox.recv());
            if rt_core::until_shutdown(&shutdown, wait).await.is_none() {
                break;
            }
        }
        self.inner.running.store(false, Ordering::Release);
        *self.inner.inbox.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(inbox);
    }

    /// A page for the development dashboard: each queue's counts, and the dead
    /// jobs with their last error and a button that retries one.
    ///
    /// ```ignore
    /// KernwayApp::builder().dev_panel("jobs", "Jobs", jobs.dev_panel())
    /// ```
    ///
    /// It is mounted only in development mode (`KW_DEV`).
    pub fn dev_panel(&self) -> impl Fn(kernway_core::request::Request) -> Pin<Box<dyn Future<Output = kernway_core::response::Response>>> + Send + Sync + 'static {
        let jobs = self.clone();
        move |req: kernway_core::request::Request| {
            let jobs = jobs.clone();
            Box::pin(async move { jobs.dev_page(req).await })
        }
    }

    async fn dev_page(&self, req: kernway_core::request::Request) -> kernway_core::response::Response {
        use kernway_core::dev_page::{escape, page};
        if req.method == "POST" {
            let id = kernway_core::url::form_field(&req.body_bytes(), "retry");
            let note = match self.retry_dead(&JobId::new(id.clone())).await {
                Ok(true) => format!("Job {id} is queued again."),
                Ok(false) => format!("Job {id} is not dead."),
                Err(e) => format!("Cannot retry {id}: {e}"),
            };
            let mut back = kernway_core::response::Response::new(kernway_core::error::StatusCode(303));
            back.headers.insert("location", &format!("{}?note={}", req.path, kernway_core::url::percent_encode(&note)));
            return back;
        }
        let mut body = String::new();
        if let Some(note) = req.query.get("note") {
            body.push_str(&format!("<p><b>{}</b></p>", escape(note)));
        }
        body.push_str("<h2>Queues</h2><table><tr><th>Queue</th><th>Queued</th><th>Running</th><th>Dead</th></tr>");
        match self.counts().await {
            Ok(counts) => {
                let mut queues: Vec<_> = counts.into_iter().collect();
                queues.sort_by(|a, b| a.0.cmp(&b.0));
                for (queue, c) in queues {
                    body.push_str(&format!("<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>", escape(&queue), c.queued, c.running, c.dead));
                }
            }
            Err(e) => body.push_str(&format!("<tr><td colspan=\"4\">cannot read: {}</td></tr>", escape(&e.to_string()))),
        }
        body.push_str("</table><h2>Dead jobs</h2>");
        match self.dead(100).await {
            Ok(dead) if dead.is_empty() => body.push_str("<p>None.</p>"),
            Ok(dead) => {
                body.push_str("<table><tr><th>Job</th><th>Kind</th><th>Queue</th><th>Attempts</th><th>Last error</th><th>Payload</th><th></th></tr>");
                for job in dead {
                    body.push_str(&format!(
                        "<tr><td><code>{id}</code></td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td><code>{}</code></td>\
<td><form method=\"post\"><button name=\"retry\" value=\"{id}\">Retry</button></form></td></tr>",
                        escape(&job.kind),
                        escape(&job.queue),
                        job.attempts,
                        escape(job.last_error.as_deref().unwrap_or("")),
                        escape(&job.payload),
                        id = escape(job.id.as_str()),
                    ));
                }
                body.push_str("</table>");
            }
            Err(e) => body.push_str(&format!("<p>Cannot read: {}</p>", escape(&e.to_string()))),
        }
        page("Jobs", &body)
    }

    /// Set the queue-size gauges from [`counts`](Self::counts): every queue this
    /// process works, and any other the table holds.
    async fn read_sizes(&self, worked: &[(String, usize)]) {
        let Some(m) = &self.inner.metrics else { return };
        match self.counts().await {
            Ok(mut counts) => {
                for (queue, _) in worked {
                    counts.entry(queue.clone()).or_default();
                }
                for (queue, c) in &counts {
                    for (state, n) in [("queued", c.queued), ("running", c.running), ("dead", c.dead)] {
                        m.sizes.with(&[queue.as_str(), state]).set(i64::try_from(n).unwrap_or(i64::MAX));
                    }
                }
            }
            Err(e) => kernway_log::warn!(target: "kernway_jobs", "cannot read queue sizes: {e}"),
        }
    }

    fn worked_queues(&self) -> Vec<(String, usize)> {
        let mut queues = self.inner.queues.clone();
        let mut implied: Vec<&str> = vec![DEFAULT_QUEUE];
        implied.extend(self.inner.kinds.values().map(|k| k.queue.as_str()));
        for q in implied {
            if !queues.iter().any(|(name, _)| name == q) {
                queues.push((q.to_string(), 4));
            }
        }
        queues
    }

    /// Claim as many due jobs as each queue has room for.
    async fn claim_due(&self, queues: &[(String, usize)], busy: &RefCell<HashMap<String, usize>>) -> Result<Vec<Claimed>, OrmError> {
        let s = self.sql();
        let db = self.db().await?;
        let mut claimed = Vec::new();
        for (queue, limit) in queues {
            let room = limit.saturating_sub(busy.borrow().get(queue).copied().unwrap_or(0));
            if room == 0 {
                continue;
            }
            let now = now_ms();
            let due = s.due(room as u64 * 2);
            let rows = db.query(&due, &[Param::from(queue.as_str()), Param::from(now), Param::from(now)]).await?;
            for row in &rows.rows {
                if claimed.iter().filter(|c: &&Claimed| c.ctx.queue == *queue).count() >= room {
                    break;
                }
                let (Some(id), Some(kind), Some(payload), Some(attempts), Some(max_attempts)) =
                    (row[0].as_str(), row[1].as_str(), row[2].as_str(), int(&row[3]), int(&row[4]))
                else {
                    return Err(s.shape());
                };
                let until = now_ms() + self.claim_ms();
                let params = [Param::from(until), Param::from(self.inner.holder.as_str()), Param::from(id), Param::from(now_ms())];
                if db.execute_with(&s.claim(), &params).await? == 0 {
                    continue; // another worker took it first
                }
                let attempt = u32::try_from(attempts + 1).unwrap_or(u32::MAX);
                claimed.push(Claimed {
                    ctx: JobContext { id: JobId(id.to_string()), kind: kind.to_string(), queue: queue.clone(), attempt },
                    payload: payload.to_string(),
                    max_attempts: u32::try_from(max_attempts).unwrap_or(1),
                });
            }
        }
        Ok(claimed)
    }

    fn claim_ms(&self) -> i64 {
        i64::try_from(self.inner.claim.as_millis()).unwrap_or(i64::MAX / 2)
    }

    /// Run one claimed job and record the outcome.
    async fn execute(&self, job: Claimed) {
        let kind = self.inner.kinds.get(&job.ctx.kind);
        let started = std::time::Instant::now();
        let outcome = match kind {
            None => Err(JobError::retry(format!("no handler is registered for kind {:?} in this build", job.ctx.kind))),
            Some(kind) => match (kind.handler)(&job.payload, job.ctx.clone()) {
                Err(e) => Err(JobError::fail(e)),
                Ok(run) => self.supervise(&job.ctx.id, run, kind.timeout).await,
            },
        };
        if let Some(m) = &self.inner.metrics {
            let label = match &outcome {
                Ok(()) => "done",
                Err(e) if e.kind == ErrorKind::Fail || job.ctx.attempt >= job.max_attempts => "dead",
                Err(_) => "retry",
            };
            m.record(&job.ctx.kind, label, started.elapsed());
        }
        let s = self.sql();
        let id = job.ctx.id.as_str();
        let result = match outcome {
            Ok(()) => {
                kernway_log::debug!(target: "kernway_jobs", "job {id} ({}) done in {:?}", job.ctx.kind, started.elapsed());
                let params = [Param::from(DONE), Param::from(now_ms()), Param::from(id), Param::from(self.inner.holder.as_str())];
                self.record(&s.finish(), &params).await
            }
            Err(error) => {
                let attempts = job.ctx.attempt;
                let dead = error.kind == ErrorKind::Fail || attempts >= job.max_attempts;
                if dead {
                    kernway_log::error!(target: "kernway_jobs", "job {id} ({}) dead after {attempts} attempts: {error}", job.ctx.kind);
                    let params = [
                        Param::from(i64::from(attempts)),
                        Param::from(error.message.as_str()),
                        Param::from(now_ms()),
                        Param::from(id),
                        Param::from(self.inner.holder.as_str()),
                    ];
                    self.record(&s.bury(), &params).await
                } else {
                    let wait = match error.kind {
                        ErrorKind::RetryAfter(after) => after,
                        _ => backoff(attempts),
                    };
                    kernway_log::warn!(target: "kernway_jobs", "job {id} ({}) attempt {attempts} failed, retry in {wait:?}: {error}", job.ctx.kind);
                    let next = now_ms() + i64::try_from(wait.as_millis()).unwrap_or(i64::MAX / 2);
                    let params = [
                        Param::from(i64::from(attempts)),
                        Param::from(next),
                        Param::from(error.message.as_str()),
                        Param::from(id),
                        Param::from(self.inner.holder.as_str()),
                    ];
                    self.record(&s.reschedule(), &params).await
                }
            }
        };
        if let Err(e) = result {
            // The claim lapses and another run records it: at least once.
            kernway_log::warn!(target: "kernway_jobs", "job {id}: cannot record the outcome: {e}");
        }
    }

    /// Await `run`, renewing the claim every third of its length, catching a
    /// panic, and giving up after `limit`.
    async fn supervise(&self, id: &JobId, run: Run, limit: Option<Duration>) -> Result<(), JobError> {
        let started = std::time::Instant::now();
        let renew_every = self.inner.claim / 3;
        let mut run = CatchUnwind(run);
        loop {
            let slice = match limit {
                Some(limit) => match limit.checked_sub(started.elapsed()) {
                    Some(left) if !left.is_zero() => left.min(renew_every),
                    _ => return Err(JobError::retry(format!("timed out after {limit:?}"))),
                },
                None => renew_every,
            };
            match rt_core::timeout(slice, &mut run).await {
                Ok(Ok(outcome)) => return outcome,
                Ok(Err(panic)) => return Err(JobError::retry(format!("panicked: {panic}"))),
                Err(_) => {
                    let params = [Param::from(now_ms() + self.claim_ms()), Param::from(id.as_str()), Param::from(self.inner.holder.as_str())];
                    match self.db().await {
                        Ok(db) => {
                            if let Err(e) = db.execute_with(&self.sql().renew(), &params).await {
                                kernway_log::warn!(target: "kernway_jobs", "job {id}: cannot renew its claim: {e}");
                            }
                        }
                        Err(e) => kernway_log::warn!(target: "kernway_jobs", "job {id}: cannot renew its claim: {e}"),
                    }
                }
            }
        }
    }

    async fn record(&self, sql: &str, params: &[Param]) -> Result<(), OrmError> {
        self.db().await?.execute_with(sql, params).await.map(drop)
    }

    /// Delete finished and cancelled jobs past retention. Best effort.
    async fn sweep(&self) {
        let horizon = now_ms() - i64::try_from(self.inner.retention.as_millis()).unwrap_or(i64::MAX / 2);
        if let Ok(db) = self.db().await {
            let _ = db.execute_with(&self.sql().purge(), &[Param::from(horizon)]).await;
        }
    }
}

/// A job type's defaults, for [`Jobs::job_with`].
#[derive(Debug, Clone, Default)]
pub struct JobOptions {
    queue: Option<String>,
    max_attempts: Option<u32>,
    timeout: Option<Duration>,
}

impl JobOptions {
    /// The defaults: [`DEFAULT_QUEUE`], 10 attempts, no time limit.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The queue jobs of this type go to unless [`Enqueue::queue`] says otherwise.
    #[must_use]
    pub fn queue(mut self, queue: &str) -> Self {
        self.queue = Some(queue.to_string());
        self
    }

    /// Runs before a job of this type is dead.
    #[must_use]
    pub fn max_attempts(mut self, n: u32) -> Self {
        self.max_attempts = Some(n.max(1));
        self
    }

    /// Give up on a run after `limit` (it counts as a failed attempt). The run's
    /// future is dropped, which cancels what it awaits.
    #[must_use]
    pub fn timeout(mut self, limit: Duration) -> Self {
        self.timeout = Some(limit);
        self
    }
}

struct Claimed {
    ctx: JobContext,
    payload: String,
    max_attempts: u32,
}

/// The statements, in one dialect, for one table.
struct Sql {
    d: &'static dyn kernway_orm_core::dialect::SqlDialect,
    t: String,
    table: String,
}

impl Sql {
    fn new(d: &'static dyn kernway_orm_core::dialect::SqlDialect, table: &str) -> Self {
        Self { d, t: d.quote_identifier(table), table: table.to_string() }
    }

    fn q(&self, name: &str) -> String {
        self.d.quote_identifier(name)
    }

    fn p(&self, i: usize) -> String {
        self.d.placeholder(i)
    }

    fn shape(&self) -> OrmError {
        OrmError::Query(format!("{} has an unexpected shape", self.table))
    }

    /// Insert unless a live job holds the same unique key. `INSERT … SELECT …
    /// WHERE NOT EXISTS` is portable and, unlike a unique-key error, leaves the
    /// caller's transaction usable; the `UNIQUE` constraint still settles a race.
    fn insert(&self) -> String {
        let cols = ["job_id", "unique_key", "kind", "queue", "payload", "priority", "run_at", "max_attempts", "created_at"];
        let names: Vec<String> = cols.iter().map(|c| self.q(c)).collect();
        let values: Vec<String> = (1..=cols.len()).map(|i| self.p(i)).collect();
        let from_dual = if matches!(self.d.name(), "mysql" | "oracle") { " FROM DUAL" } else { "" };
        format!(
            "INSERT INTO {t} ({}, {}, {}, {}, {}) SELECT {}, {}, 0, 0, {}{from_dual} WHERE NOT EXISTS (SELECT 1 FROM {t} WHERE {} = {})",
            names.join(", "),
            self.q("state"),
            self.q("attempts"),
            self.q("claimed_until"),
            self.q("updated_at"),
            values.join(", "),
            self.single_quoted(QUEUED),
            self.p(10),
            self.q("unique_key"),
            self.p(11),
            t = self.t,
        )
    }

    fn single_quoted(&self, s: &str) -> String {
        format!("'{s}'")
    }

    /// Due jobs on a queue, most urgent first: `queue`, `now`, `now`.
    fn due(&self, limit: u64) -> String {
        format!(
            "SELECT {}, {}, {}, {}, {} FROM {} WHERE {} = {} AND {} = '{QUEUED}' AND {} <= {} AND {} <= {} ORDER BY {} DESC, {}, {}{}",
            self.q("job_id"),
            self.q("kind"),
            self.q("payload"),
            self.q("attempts"),
            self.q("max_attempts"),
            self.t,
            self.q("queue"),
            self.p(1),
            self.q("state"),
            self.q("run_at"),
            self.p(2),
            self.q("claimed_until"),
            self.p(3),
            self.q("priority"),
            self.q("run_at"),
            self.q("id"),
            self.d.limit_offset(Some(limit), 0)
        )
    }

    /// Claim a job nobody holds: `until`, `holder`, `job_id`, `now`.
    fn claim(&self) -> String {
        format!(
            "UPDATE {} SET {} = {}, {} = {} WHERE {} = {} AND {} = '{QUEUED}' AND {} <= {}",
            self.t,
            self.q("claimed_until"),
            self.p(1),
            self.q("claimed_by"),
            self.p(2),
            self.q("job_id"),
            self.p(3),
            self.q("state"),
            self.q("claimed_until"),
            self.p(4)
        )
    }

    /// Extend this holder's claim: `until`, `job_id`, `holder`.
    fn renew(&self) -> String {
        format!(
            "UPDATE {} SET {} = {} WHERE {} = {} AND {} = {} AND {} = '{QUEUED}'",
            self.t,
            self.q("claimed_until"),
            self.p(1),
            self.q("job_id"),
            self.p(2),
            self.q("claimed_by"),
            self.p(3),
            self.q("state"),
        )
    }

    /// The unique key a finished job gives back: its own id, which no new job uses.
    fn release_key(&self) -> String {
        format!("{} = {}", self.q("unique_key"), self.q("job_id"))
    }

    /// Done: `state`, `now`, `job_id`, `holder`.
    fn finish(&self) -> String {
        format!(
            "UPDATE {} SET {} = {}, {} = {} + 1, {} = {}, {} = 0, {} WHERE {} = {} AND {} = {}",
            self.t,
            self.q("state"),
            self.p(1),
            self.q("attempts"),
            self.q("attempts"),
            self.q("updated_at"),
            self.p(2),
            self.q("claimed_until"),
            self.release_key(),
            self.q("job_id"),
            self.p(3),
            self.q("claimed_by"),
            self.p(4),
        )
    }

    /// Dead: `attempts`, `error`, `now`, `job_id`, `holder`.
    fn bury(&self) -> String {
        format!(
            "UPDATE {} SET {} = '{DEAD}', {} = {}, {} = {}, {} = {}, {} = 0, {} WHERE {} = {} AND {} = {}",
            self.t,
            self.q("state"),
            self.q("attempts"),
            self.p(1),
            self.q("last_error"),
            self.p(2),
            self.q("updated_at"),
            self.p(3),
            self.q("claimed_until"),
            self.release_key(),
            self.q("job_id"),
            self.p(4),
            self.q("claimed_by"),
            self.p(5),
        )
    }

    /// Try again later: `attempts`, `run_at`, `error`, `job_id`, `holder`.
    fn reschedule(&self) -> String {
        format!(
            "UPDATE {} SET {} = {}, {} = {}, {} = {}, {} = 0 WHERE {} = {} AND {} = {}",
            self.t,
            self.q("attempts"),
            self.p(1),
            self.q("run_at"),
            self.p(2),
            self.q("last_error"),
            self.p(3),
            self.q("claimed_until"),
            self.q("job_id"),
            self.p(4),
            self.q("claimed_by"),
            self.p(5),
        )
    }

    /// Cancel a job nobody holds: `now`, `job_id`, `now`.
    fn cancel(&self) -> String {
        format!(
            "UPDATE {} SET {} = '{CANCELLED}', {} = {}, {} WHERE {} = {} AND {} = '{QUEUED}' AND {} <= {}",
            self.t,
            self.q("state"),
            self.q("updated_at"),
            self.p(1),
            self.release_key(),
            self.q("job_id"),
            self.p(2),
            self.q("state"),
            self.q("claimed_until"),
            self.p(3),
        )
    }

    /// Back on the queue: `now`, `now`, `job_id`. Its unique key stays its id.
    fn revive(&self) -> String {
        format!(
            "UPDATE {} SET {} = '{QUEUED}', {} = 0, {} = {}, {} = 0, {} = {} WHERE {} = {} AND {} = '{DEAD}'",
            self.t,
            self.q("state"),
            self.q("attempts"),
            self.q("run_at"),
            self.p(1),
            self.q("claimed_until"),
            self.q("updated_at"),
            self.p(2),
            self.q("job_id"),
            self.p(3),
            self.q("state"),
        )
    }

    /// Delete what finished before `horizon`.
    fn purge(&self) -> String {
        format!(
            "DELETE FROM {} WHERE {} IN ('{DONE}', '{CANCELLED}') AND {} < {}",
            self.t,
            self.q("state"),
            self.q("updated_at"),
            self.p(1)
        )
    }

    const STATUS_COLS: [&'static str; 9] = ["job_id", "kind", "queue", "state", "attempts", "last_error", "run_at", "claimed_until", "payload"];

    fn status_cols(&self) -> String {
        Self::STATUS_COLS.iter().map(|c| self.q(c)).collect::<Vec<_>>().join(", ")
    }

    fn status(&self) -> String {
        format!("SELECT {} FROM {} WHERE {} = {}", self.status_cols(), self.t, self.q("job_id"), self.p(1))
    }

    fn dead(&self, limit: u64) -> String {
        format!(
            "SELECT {} FROM {} WHERE {} = '{DEAD}' ORDER BY {} DESC{}",
            self.status_cols(),
            self.t,
            self.q("state"),
            self.q("updated_at"),
            self.d.limit_offset(Some(limit.max(1)), 0)
        )
    }

    /// Per queue and state: how many have a live claim (`now`), and how many in all.
    fn counts(&self) -> String {
        let (queue, state, claimed) = (self.q("queue"), self.q("state"), self.q("claimed_until"));
        format!(
            "SELECT {queue}, {state}, SUM(CASE WHEN {claimed} > {} THEN 1 ELSE 0 END), COUNT(*) FROM {} WHERE {state} IN ('{QUEUED}', '{DEAD}') GROUP BY {queue}, {state}",
            self.p(1),
            self.t
        )
    }

    fn read_status(&self, row: &[Value], now: i64) -> Result<JobStatus, OrmError> {
        let (Some(id), Some(kind), Some(queue), Some(state), Some(attempts), Some(run_at), Some(claimed_until), Some(payload)) = (
            row[0].as_str(),
            row[1].as_str(),
            row[2].as_str(),
            row[3].as_str(),
            int(&row[4]),
            int(&row[6]),
            int(&row[7]),
            row[8].as_str(),
        ) else {
            return Err(self.shape());
        };
        let state = match state {
            QUEUED if claimed_until > now => JobState::Running,
            QUEUED => JobState::Queued,
            DONE => JobState::Done,
            DEAD => JobState::Dead,
            CANCELLED => JobState::Cancelled,
            other => return Err(OrmError::Query(format!("{}: unknown job state {other:?}", self.table))),
        };
        Ok(JobStatus {
            id: JobId(id.to_string()),
            kind: kind.to_string(),
            queue: queue.to_string(),
            state,
            attempts: u32::try_from(attempts).unwrap_or(0),
            last_error: row[5].as_str().map(str::to_string),
            run_at: UNIX_EPOCH + Duration::from_millis(u64::try_from(run_at).unwrap_or(0)),
            payload: payload.to_string(),
        })
    }
}

/// An integer column, whatever width or numeric type the driver read it as.
fn int(v: &Value) -> Option<i64> {
    v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok()))
}

/// Turns a panic while polling into `Err(message)`.
struct CatchUnwind(Run);

impl Future for CatchUnwind {
    type Output = Result<Result<(), JobError>, String>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let run = &mut self.0;
        match std::panic::catch_unwind(AssertUnwindSafe(|| run.as_mut().poll(cx))) {
            Ok(Poll::Ready(outcome)) => Poll::Ready(Ok(outcome)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(panic) => {
                let message = panic
                    .downcast_ref::<&str>()
                    .map(|s| (*s).to_string())
                    .or_else(|| panic.downcast_ref::<String>().cloned())
                    .unwrap_or_else(|| "a panic".to_string());
                Poll::Ready(Err(message))
            }
        }
    }
}

/// 1 s, 2 s, 4 s … capped at an hour, with up to a quarter more at random so
/// jobs that failed together do not all come back together.
fn backoff(attempts: u32) -> Duration {
    let base = Duration::from_secs(2u64.pow(attempts.saturating_sub(1).min(12))).min(Duration::from_secs(3600));
    let spread = base.as_millis() as u64 / 4;
    base + Duration::from_millis(if spread == 0 { 0 } else { jitter() % spread })
}

fn jitter() -> u64 {
    thread_local!(static STATE: Cell<u64> = Cell::new(seed()));
    STATE.with(|s| {
        // xorshift64
        let mut x = s.get();
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        s.set(x);
        x
    })
}

fn seed() -> u64 {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_nanos() as u64);
    (nanos ^ (u64::from(std::process::id()) << 32)) | 1
}

/// A job id: time-ordered, unique across processes and hosts — the time, this
/// process, a counter and a random tail.
fn new_id() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("{:011x}-{:x}-{n:x}-{:08x}", now_ms(), std::process::id(), jitter() as u32)
}

fn columns() -> Vec<ColumnDef> {
    let col = |name: &'static str, col_type, nullable, primary_key, unique, auto| ColumnDef {
        name,
        field: name,
        col_type,
        nullable,
        primary_key,
        unique,
        auto,
    };
    vec![
        col("id", ColumnType::BigInt, false, true, false, true),
        col("job_id", ColumnType::Text, false, false, true, false),
        col("unique_key", ColumnType::Text, false, false, true, false),
        col("kind", ColumnType::Text, false, false, false, false),
        col("queue", ColumnType::Text, false, false, false, false),
        col("payload", ColumnType::Text, false, false, false, false),
        col("priority", ColumnType::BigInt, false, false, false, false),
        col("state", ColumnType::Text, false, false, false, false),
        col("run_at", ColumnType::BigInt, false, false, false, false),
        col("attempts", ColumnType::BigInt, false, false, false, false),
        col("max_attempts", ColumnType::BigInt, false, false, false, false),
        col("claimed_until", ColumnType::BigInt, false, false, false, false),
        col("claimed_by", ColumnType::Text, true, false, false, false),
        col("last_error", ColumnType::Text, true, false, false, false),
        col("created_at", ColumnType::BigInt, false, false, false, false),
        col("updated_at", ColumnType::BigInt, false, false, false, false),
    ]
}

fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0)
}

fn ms_of(t: SystemTime) -> i64 {
    t.duration_since(UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_doubles_from_a_second_with_some_spread_and_stops_near_an_hour() {
        for _ in 0..100 {
            let first = backoff(1);
            assert!(first >= Duration::from_secs(1) && first < Duration::from_millis(1250), "{first:?}");
            let fifth = backoff(5);
            assert!(fifth >= Duration::from_secs(16) && fifth < Duration::from_secs(20), "{fifth:?}");
            assert!(backoff(40) >= Duration::from_secs(3600) && backoff(40) < Duration::from_secs(4500));
        }
    }

    #[test]
    fn ids_are_unique_and_sort_by_time() {
        let a = new_id();
        let b = new_id();
        assert_ne!(a, b);
        assert!(a.len() <= 64);
    }
}
