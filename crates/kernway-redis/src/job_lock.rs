//! [`RedisJobLock`]: a [`JobLock`] in Redis, so a scheduled job (KEP-0012) runs on
//! one instance even when several share the server — edge and cloud, or replicas.
//!
//! ```rust,ignore
//! app.job_lock(Arc::new(RedisJobLock::new(Pool::from_url("redis://cache:6379")?)))
//! ```
//!
//! Taking a lease is one `SET key holder PX <ms> NX`: atomic on the server, and the
//! key expires with the lease, so a dead holder blocks an occurrence only until
//! its lease ends and nothing is left behind to clean up. Keys are
//! `<prefix><job>@<occurrence>` (default prefix `kernway:job-lock:`).

use std::time::{Duration, SystemTime};

use kernway_scheduler::{BoxFuture, JobLock};

use crate::{Pool, RedisError, SetCondition, SetOptions};

/// Default key prefix.
pub const DEFAULT_PREFIX: &str = "kernway:job-lock:";

/// A [`JobLock`] backed by Redis ([module docs](self)). `Send + Sync`: the pool
/// keeps its connections per shard.
pub struct RedisJobLock {
    pool: Pool,
    prefix: String,
    holder: String,
}

impl RedisJobLock {
    /// A lock over `pool`, with keys under [`DEFAULT_PREFIX`].
    #[must_use]
    pub fn new(pool: Pool) -> Self {
        let host = std::env::var("HOSTNAME").ok().filter(|h| !h.is_empty()).unwrap_or_else(|| "localhost".to_string());
        Self { pool, prefix: DEFAULT_PREFIX.to_string(), holder: format!("{host}:{}", std::process::id()) }
    }

    /// Put keys under `prefix` instead (e.g. one per application on a shared server).
    #[must_use]
    pub fn prefix(mut self, prefix: &str) -> Self {
        self.prefix = prefix.to_string();
        self
    }

    /// Who this instance is, as stored in the key's value (default `host:pid`).
    #[must_use]
    pub fn holder(mut self, holder: &str) -> Self {
        self.holder = holder.to_string();
        self
    }

    /// Take `key` until `until` — the body of [`JobLock::try_acquire`].
    pub async fn acquire(&self, key: &str, until: SystemTime) -> Result<bool, RedisError> {
        // A lease already over still takes the key for a moment: the occurrence is
        // claimed, and the key cannot outlive it.
        let ttl = until.duration_since(SystemTime::now()).unwrap_or(Duration::ZERO).max(Duration::from_millis(1));
        let key = format!("{}{key}", self.prefix);
        let opts = SetOptions { expire: Some(ttl), condition: Some(SetCondition::IfAbsent), keep_ttl: false };
        let holder = self.holder.as_str();
        self.pool.with(async |conn| conn.set(&key, holder, opts).await).await
    }
}

impl JobLock for RedisJobLock {
    fn try_acquire<'a>(&'a self, key: &'a str, until: SystemTime) -> BoxFuture<'a, Result<bool, String>> {
        Box::pin(async move { self.acquire(key, until).await.map_err(|e| e.to_string()) })
    }
}
