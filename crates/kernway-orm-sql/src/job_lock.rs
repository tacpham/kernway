//! [`SqlJobLock`]: a [`JobLock`] in a SQL table, so a scheduled job (KEP-0012) runs
//! on one instance even when several share the database — edge and cloud, or
//! replicas behind a load balancer. ShedLock's role, on any SQL backend this ORM
//! speaks (MySQL/MariaDB, PostgreSQL, SQLite, SQL Server, Oracle).
//!
//! ```rust,ignore
//! let cfg = MysqlConfig::from_url(&url)?;
//! app.job_lock(Arc::new(SqlJobLock::new(move || MySqlConnect(cfg.clone()))))
//! ```
//!
//! One row per occurrence (`close-day@1796263200`): taking a lease is an `UPDATE`
//! of an expired row or, if there is none, an `INSERT` that the primary key lets
//! only one instance win. Both are single statements, so no transaction and no
//! row lock is held across the network. Rows older than a day are deleted by the
//! instance that takes a lease, so the table stays as small as one day of runs.
//!
//! Time is each instance's own clock, as in [`kernway_scheduler::MemoryJobLock`]:
//! keep instances NTP-synced (a few seconds of skew is harmless — the key names
//! the occurrence, not the time it was taken).

use std::cell::RefCell;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use kernway_orm_core::entity::{ColumnDef, ColumnType};
use kernway_orm_core::error::OrmError;
use kernway_scheduler::{BoxFuture, JobLock};
use rt_core::state::PerShard;

use crate::{Param, SqlConn, SqlConnect, SqlDb};

/// Default table name.
pub const DEFAULT_TABLE: &str = "kernway_job_lock";

/// How long a taken occurrence's row is kept before it is cleaned up.
const RETENTION: Duration = Duration::from_secs(24 * 60 * 60);

type Factory<C> = Arc<dyn Fn() -> C + Send + Sync>;

/// A [`JobLock`] backed by a SQL table ([module docs](self)).
///
/// `Send + Sync`, as the scheduler needs: it holds how to connect, and opens one
/// connection lazily on the shard that runs the scheduler.
pub struct SqlJobLock<C: SqlConnect> {
    connect: Factory<C>,
    table: String,
    holder: String,
    create_table: bool,
    db: PerShard<RefCell<Option<SqlDb<C>>>>,
}

impl<C: SqlConnect> SqlJobLock<C> {
    /// A lock in [`DEFAULT_TABLE`], created if missing; `connect` makes the
    /// driver's connector (it is called once per shard that uses the lock).
    pub fn new(connect: impl Fn() -> C + Send + Sync + 'static) -> Self {
        Self {
            connect: Arc::new(connect),
            table: DEFAULT_TABLE.to_string(),
            holder: default_holder(),
            create_table: true,
            db: PerShard::new(|| RefCell::new(None)),
        }
    }

    /// Use `table` instead of [`DEFAULT_TABLE`].
    #[must_use]
    pub fn table(mut self, table: &str) -> Self {
        self.table = table.to_string();
        self
    }

    /// Who this instance is, as written to `locked_by` (default `host:pid`).
    #[must_use]
    pub fn holder(mut self, holder: &str) -> Self {
        self.holder = holder.to_string();
        self
    }

    /// Do not create the table: it is managed elsewhere (a migration, a
    /// declarative schema file). See [`create_table_sql`](Self::create_table_sql).
    #[must_use]
    pub fn existing_table(mut self) -> Self {
        self.create_table = false;
        self
    }

    /// The `CREATE TABLE` statement for this lock's table in `C`'s dialect.
    #[must_use]
    pub fn create_table_sql(&self) -> String {
        <C::Sql as SqlConn>::dialect().create_table_sql(&self.table, &columns())
    }

    /// This shard's database handle, opened (and the table created) on first use.
    async fn db(&self) -> Result<SqlDb<C>, OrmError> {
        let cached = self.db.get().borrow().clone();
        if let Some(db) = cached {
            return Ok(db);
        }
        let db = SqlDb::open((self.connect)(), 1).await?;
        if self.create_table {
            db.execute(&self.create_table_sql()).await?;
        }
        *self.db.get().borrow_mut() = Some(db.clone());
        Ok(db)
    }

    /// Take `key` until `until` — the body of [`JobLock::try_acquire`].
    pub async fn acquire(&self, key: &str, until: SystemTime) -> Result<bool, OrmError> {
        let db = self.db().await?;
        let d = <C::Sql as SqlConn>::dialect();
        let (q, p) = (|n: &str| d.quote_identifier(n), |i: usize| d.placeholder(i));
        let now = millis(SystemTime::now());
        let until = millis(until);
        let t = q(&self.table);
        let (name, lock_until, locked_at, locked_by) = (q("name"), q("lock_until"), q("locked_at"), q("locked_by"));

        // An expired lease on this occurrence (its holder died): take it over.
        let update = format!(
            "UPDATE {t} SET {lock_until} = {}, {locked_at} = {}, {locked_by} = {} WHERE {name} = {} AND {lock_until} <= {}",
            p(1),
            p(2),
            p(3),
            p(4),
            p(5)
        );
        let params = [Param::from(until), Param::from(now), Param::from(self.holder.as_str()), Param::from(key), Param::from(now)];
        if db.execute_with(&update, &params).await? > 0 {
            return Ok(true);
        }
        // No row yet: the primary key lets exactly one instance insert it.
        let insert = format!("INSERT INTO {t} ({name}, {lock_until}, {locked_at}, {locked_by}) VALUES ({}, {}, {}, {})", p(1), p(2), p(3), p(4));
        let params = [Param::from(key), Param::from(until), Param::from(now), Param::from(self.holder.as_str())];
        match db.execute_with(&insert, &params).await {
            Ok(_) => {}
            Err(OrmError::UniqueViolation { .. }) => return Ok(false),
            Err(e) => return Err(e),
        }
        // Old occurrences: nobody will ask for them again. Best effort.
        let horizon = now - RETENTION.as_millis() as i64;
        let cleanup = format!("DELETE FROM {t} WHERE {lock_until} < {}", p(1));
        let _ = db.execute_with(&cleanup, &[Param::from(horizon)]).await;
        Ok(true)
    }
}

impl<C: SqlConnect> JobLock for SqlJobLock<C> {
    fn try_acquire<'a>(&'a self, key: &'a str, until: SystemTime) -> BoxFuture<'a, Result<bool, String>> {
        Box::pin(async move { self.acquire(key, until).await.map_err(|e| e.to_string()) })
    }
}

/// The lock table: `name` (the occurrence) is the key; times are Unix
/// milliseconds, so no backend's date type or time zone is involved.
fn columns() -> [ColumnDef; 4] {
    let col = |name: &'static str, col_type, primary_key| ColumnDef {
        name,
        field: name,
        col_type,
        nullable: false,
        primary_key,
        unique: false,
        auto: false,
    };
    [
        col("name", ColumnType::Text, true),
        col("lock_until", ColumnType::BigInt, false),
        col("locked_at", ColumnType::BigInt, false),
        col("locked_by", ColumnType::Text, false),
    ]
}

fn millis(t: SystemTime) -> i64 {
    t.duration_since(UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0)
}

fn default_holder() -> String {
    let host = std::env::var("HOSTNAME").ok().filter(|h| !h.is_empty()).unwrap_or_else(|| "localhost".to_string());
    format!("{host}:{}", std::process::id())
}

