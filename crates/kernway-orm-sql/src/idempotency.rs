//! [`SqlIdempotencyStore`]: `Idempotency-Key`s kept in the app's database, so a
//! retry that reaches another instance — or the next release, after a deploy —
//! still gets the first response.
//!
//! ```rust,ignore
//! let store = SqlIdempotencyStore::new(move || MySqlConnect(cfg.clone()));
//! store.ensure_table().await?;
//! KernwayApp::builder().layer(Idempotency::new(store))
//! ```
//!
//! One row per key: taken with an `INSERT … WHERE NOT EXISTS`, finished with the
//! response, deleted when given up. A row whose holder never came back is taken
//! over once its lock lapses; rows past their keep time are deleted now and then.

use std::cell::RefCell;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use kernway_core::idempotency::{Begin, IdempotencyStore, StoredResponse};
use kernway_core::layer::BoxFuture;
use kernway_orm_core::entity::{ColumnDef, ColumnType};
use kernway_orm_core::error::OrmError;
use rt_core::state::PerShard;

use crate::{Param, SqlConn, SqlConnect, SqlDb};

/// Default table name.
pub const DEFAULT_TABLE: &str = "kernway_idempotency";

const RUNNING: &str = "running";
const DONE: &str = "done";

struct Inner<C: SqlConnect> {
    connect: Arc<dyn Fn() -> C + Send + Sync>,
    table: String,
    db: PerShard<RefCell<Option<SqlDb<C>>>>,
    last_purge: AtomicI64,
}

/// `Idempotency-Key`s in a SQL table ([module docs](self)). Cheap to clone.
pub struct SqlIdempotencyStore<C: SqlConnect> {
    inner: Arc<Inner<C>>,
}

impl<C: SqlConnect> Clone for SqlIdempotencyStore<C> {
    fn clone(&self) -> Self {
        Self { inner: Arc::clone(&self.inner) }
    }
}

impl<C: SqlConnect> SqlIdempotencyStore<C> {
    /// Keys in [`DEFAULT_TABLE`]; `connect` makes the driver's connector (once per shard).
    pub fn new(connect: impl Fn() -> C + Send + Sync + 'static) -> Self {
        Self::with_table(connect, DEFAULT_TABLE)
    }

    /// Keys in `table`.
    pub fn with_table(connect: impl Fn() -> C + Send + Sync + 'static, table: &str) -> Self {
        Self {
            inner: Arc::new(Inner {
                connect: Arc::new(connect),
                table: table.to_string(),
                db: PerShard::new(|| RefCell::new(None)),
                last_purge: AtomicI64::new(0),
            }),
        }
    }

    /// The `CREATE TABLE` statement in `C`'s dialect, for a migration or schema file.
    #[must_use]
    pub fn create_table_sql(&self) -> String {
        <C::Sql as SqlConn>::dialect().create_table_sql(&self.inner.table, &columns())
    }

    /// Create the table if it does not exist. Call it at startup.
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

    /// Delete the rows whose keep time (or lock) has passed. Runs on its own every
    /// few minutes from [`begin`](IdempotencyStore::begin); call it from a
    /// scheduled job for a table that grows fast.
    pub async fn purge_expired(&self) -> Result<u64, OrmError> {
        let d = <C::Sql as SqlConn>::dialect();
        let sql = format!("DELETE FROM {} WHERE {} < {}", d.quote_identifier(&self.inner.table), d.quote_identifier("expires_at"), d.placeholder(1));
        self.db().await?.execute_with(&sql, &[Param::from(now_ms())]).await
    }

    async fn begin_now(&self, key: &str, fingerprint: &str, lock: Duration) -> Result<Begin, OrmError> {
        let now = now_ms();
        if now - self.inner.last_purge.load(Ordering::Relaxed) > 300_000 {
            self.inner.last_purge.store(now, Ordering::Relaxed);
            if let Err(e) = self.purge_expired().await {
                kernway_log::warn!(target: "kernway_idempotency", "cannot purge expired keys: {e}");
            }
        }
        let db = self.db().await?;
        let d = <C::Sql as SqlConn>::dialect();
        let (q, p) = (|n: &str| d.quote_identifier(n), |i: usize| d.placeholder(i));
        let t = q(&self.inner.table);
        let until = now + ms(lock);
        let from_dual = if matches!(d.name(), "mysql" | "oracle") { " FROM DUAL" } else { "" };
        let insert = format!(
            "INSERT INTO {t} ({}, {}, {}, {}) SELECT {}, {}, '{RUNNING}', {}{from_dual} WHERE NOT EXISTS (SELECT 1 FROM {t} WHERE {} = {})",
            q("key_hash"),
            q("fingerprint"),
            q("state"),
            q("expires_at"),
            p(1),
            p(2),
            p(3),
            q("key_hash"),
            p(4)
        );
        let select = format!(
            "SELECT {}, {}, {}, {}, {}, {} FROM {t} WHERE {} = {}",
            q("fingerprint"),
            q("state"),
            q("expires_at"),
            q("status"),
            q("headers"),
            q("body"),
            q("key_hash"),
            p(1)
        );
        for _ in 0..3 {
            let taken = db.execute_with(&insert, &[Param::from(key), Param::from(fingerprint), Param::from(until), Param::from(key)]).await;
            match taken {
                Ok(n) if n > 0 => return Ok(Begin::Fresh),
                Ok(_) | Err(OrmError::UniqueViolation { .. }) => {}
                Err(e) => return Err(e),
            }
            let rows = db.query(&select, &[Param::from(key)]).await?;
            let Some(row) = rows.rows.first() else { continue }; // deleted in between: try again
            let shape = || OrmError::Query(format!("{} has an unexpected shape", self.inner.table));
            let (Some(stored_fp), Some(state), Some(expires)) = (row[0].as_str(), row[1].as_str(), row[2].as_i64()) else {
                return Err(shape());
            };
            if expires <= now {
                // Lapsed: a finished response past its keep time, or a holder that
                // never came back. Take it over if nobody else just did.
                let takeover = format!(
                    "UPDATE {t} SET {} = {}, {} = '{RUNNING}', {} = {}, {} = NULL, {} = NULL, {} = NULL WHERE {} = {} AND {} = {}",
                    q("fingerprint"),
                    p(1),
                    q("state"),
                    q("expires_at"),
                    p(2),
                    q("status"),
                    q("headers"),
                    q("body"),
                    q("key_hash"),
                    p(3),
                    q("expires_at"),
                    p(4)
                );
                let params = [Param::from(fingerprint), Param::from(until), Param::from(key), Param::from(expires)];
                if db.execute_with(&takeover, &params).await? > 0 {
                    return Ok(Begin::Fresh);
                }
                continue;
            }
            if stored_fp != fingerprint {
                return Ok(Begin::Mismatch);
            }
            if state != DONE {
                return Ok(Begin::InProgress);
            }
            let status = row[3].as_i64().ok_or_else(shape)?;
            let headers: Vec<(String, String)> = match row[4].as_str() {
                Some(json) => serde_json::from_str(json).map_err(|e| OrmError::Query(format!("stored headers: {e}")))?,
                None => Vec::new(),
            };
            let body = row[5].as_bytes().map(<[u8]>::to_vec).or_else(|| row[5].as_str().map(|s| s.as_bytes().to_vec())).unwrap_or_default();
            return Ok(Begin::Replay(StoredResponse { status: u16::try_from(status).map_err(|_| shape())?, headers, body }));
        }
        Ok(Begin::InProgress)
    }

    async fn complete_now(&self, key: &str, response: &StoredResponse, keep: Duration) -> Result<(), OrmError> {
        let d = <C::Sql as SqlConn>::dialect();
        let (q, p) = (|n: &str| d.quote_identifier(n), |i: usize| d.placeholder(i));
        let sql = format!(
            "UPDATE {} SET {} = '{DONE}', {} = {}, {} = {}, {} = {}, {} = {} WHERE {} = {} AND {} = '{RUNNING}'",
            q(&self.inner.table),
            q("state"),
            q("status"),
            p(1),
            q("headers"),
            p(2),
            q("body"),
            p(3),
            q("expires_at"),
            p(4),
            q("key_hash"),
            p(5),
            q("state"),
        );
        let headers = serde_json::to_string(&response.headers).map_err(|e| OrmError::Query(e.to_string()))?;
        let params = [
            Param::from(i64::from(response.status)),
            Param::from(headers),
            Param::Bytes(response.body.clone()),
            Param::from(now_ms() + ms(keep)),
            Param::from(key),
        ];
        self.db().await?.execute_with(&sql, &params).await.map(drop)
    }

    async fn abandon_now(&self, key: &str) -> Result<(), OrmError> {
        let d = <C::Sql as SqlConn>::dialect();
        let sql = format!(
            "DELETE FROM {} WHERE {} = {} AND {} = '{RUNNING}'",
            d.quote_identifier(&self.inner.table),
            d.quote_identifier("key_hash"),
            d.placeholder(1),
            d.quote_identifier("state")
        );
        self.db().await?.execute_with(&sql, &[Param::from(key)]).await.map(drop)
    }
}

impl<C: SqlConnect + 'static> IdempotencyStore for SqlIdempotencyStore<C> {
    fn begin<'a>(&'a self, key: &'a str, fingerprint: &'a str, lock: Duration) -> BoxFuture<'a, Result<Begin, String>> {
        Box::pin(async move { self.begin_now(key, fingerprint, lock).await.map_err(|e| e.to_string()) })
    }

    fn complete<'a>(&'a self, key: &'a str, response: &'a StoredResponse, keep: Duration) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move { self.complete_now(key, response, keep).await.map_err(|e| e.to_string()) })
    }

    fn abandon<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move { self.abandon_now(key).await.map_err(|e| e.to_string()) })
    }
}

fn columns() -> Vec<ColumnDef> {
    let col = |name: &'static str, col_type, nullable, primary_key| ColumnDef {
        name,
        field: name,
        col_type,
        nullable,
        primary_key,
        unique: false,
        auto: false,
    };
    vec![
        col("key_hash", ColumnType::Text, false, true),
        col("fingerprint", ColumnType::Text, false, false),
        col("state", ColumnType::Text, false, false),
        col("expires_at", ColumnType::BigInt, false, false),
        col("status", ColumnType::BigInt, true, false),
        col("headers", ColumnType::Text, true, false),
        col("body", ColumnType::Binary, true, false),
    ]
}

fn ms(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX / 2)
}

fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0)
}
