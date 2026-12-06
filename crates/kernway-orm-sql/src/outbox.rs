//! [`Outbox`]: durable application events (KEP-0013's transactional outbox).
//!
//! An event recorded with [`Outbox::record`] is a row written **in the same
//! transaction** as the data it describes: it exists if and only if the
//! transaction committed. [`Outbox::relay`] — run every second or so as a
//! scheduled job (KEP-0012) — reads the rows not yet delivered and publishes each
//! to the [`EventBus`], to the same listeners an in-process `publish` reaches.
//! A listener that fails is retried with backoff; a crash between commit and
//! delivery only delays it. Delivery is **at least once**: a listener must be
//! idempotent (key it on something in the event, such as the order id).
//!
//! ```rust,ignore
//! let bus = EventBus::builder().on("receipt", |e: Rc<OrderPaid>| async move { mail(e.order).await }).build();
//! let outbox = Outbox::new(move || MySqlConnect(cfg.clone())).event::<OrderPaid>("order-paid");
//! let relay = outbox.clone();
//! KernwayApp::builder()
//!     .event_bus(bus.clone())
//!     .every("outbox-relay", Duration::from_secs(1), move || {
//!         let (relay, bus) = (relay.clone(), bus.clone());
//!         async move { relay.relay(&bus).await.map(drop).map_err(|e| e.to_string()) }
//!     })
//! // in a handler — the event commits with the order, or not at all
//! db.transaction(|tx| Box::pin(async move {
//!     let order = pay(&tx).await?;
//!     outbox.record(&tx, &OrderPaid { order: order.id }).await?;
//!     Ok(order)
//! })).await?;
//! ```
//!
//! Several instances may relay at once: each row is *claimed* by a conditional
//! `UPDATE` before it is published, so one instance delivers it per attempt. An
//! event whose listeners keep failing is retried after 1 s, 2 s, 4 s … (at most an
//! hour apart) and, after [`max_attempts`](Outbox::max_attempts), parked: it stays
//! in the table (`delivered_at IS NULL`, `last_error` set) for someone to look at:
//! [`parked`](Outbox::parked) lists them, [`replay`](Outbox::replay) sends one
//! round again (after the listener is fixed), [`discard`](Outbox::discard) drops
//! one for good; with feature `dev-panel`, [`dev_panel`](Outbox::dev_panel) does
//! all three on the dev dashboard. Delivered rows are deleted after
//! [`retention`](Outbox::retention).

use std::any::TypeId;
use std::cell::RefCell;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use kernway_events::EventBus;
use kernway_orm_core::entity::{ColumnDef, ColumnType};
use kernway_orm_core::error::OrmError;
use rt_core::state::PerShard;
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::{Param, SqlConn, SqlConnect, SqlDb, SqlTx};

/// Default table name.
pub const DEFAULT_TABLE: &str = "kernway_outbox";

/// A parked row's `next_attempt_at`: never due.
const PARKED: i64 = i64::MAX;

type Publish = Pin<Box<dyn Future<Output = Result<(), String>>>>;
type Decoder = Arc<dyn Fn(&str, EventBus) -> Result<Publish, String> + Send + Sync>;

struct Inner<C: SqlConnect> {
    connect: Arc<dyn Fn() -> C + Send + Sync>,
    table: String,
    holder: String,
    topics: HashMap<TypeId, String>,
    decoders: HashMap<String, Decoder>,
    batch: u64,
    max_attempts: u32,
    claim: Duration,
    retention: Duration,
    db: PerShard<RefCell<Option<SqlDb<C>>>>,
}

/// Durable events in a SQL table ([module docs](self)). Cheap to clone; `Send + Sync`.
pub struct Outbox<C: SqlConnect> {
    inner: Arc<Inner<C>>,
}

impl<C: SqlConnect> Clone for Outbox<C> {
    fn clone(&self) -> Self {
        Self { inner: Arc::clone(&self.inner) }
    }
}

/// An event the relay gave up on ([`Outbox::parked`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Parked {
    /// The row id: what [`Outbox::replay`] and [`Outbox::discard`] take.
    pub id: i64,
    /// The event's topic.
    pub topic: String,
    /// The event, as JSON.
    pub payload: String,
    /// Delivery attempts made.
    pub attempts: i64,
    /// When it was recorded (Unix milliseconds).
    pub created_at_ms: i64,
    /// The last listener error.
    pub last_error: Option<String>,
}

/// What one [`Outbox::relay`] pass did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RelayReport {
    /// Events published with every listener succeeding.
    pub delivered: usize,
    /// Events whose delivery failed; each will be retried (or was parked).
    pub failed: usize,
    /// Events another instance claimed first.
    pub skipped: usize,
}

impl<C: SqlConnect> Outbox<C> {
    /// An outbox in [`DEFAULT_TABLE`]; `connect` makes the driver's connector (called
    /// once per shard that relays). Register each event type with [`event`](Self::event).
    pub fn new(connect: impl Fn() -> C + Send + Sync + 'static) -> Self {
        let host = std::env::var("HOSTNAME").ok().filter(|h| !h.is_empty()).unwrap_or_else(|| "localhost".to_string());
        Self {
            inner: Arc::new(Inner {
                connect: Arc::new(connect),
                table: DEFAULT_TABLE.to_string(),
                holder: format!("{host}:{}", std::process::id()),
                topics: HashMap::new(),
                decoders: HashMap::new(),
                batch: 100,
                max_attempts: 10,
                claim: Duration::from_secs(60),
                retention: Duration::from_secs(3600),
                db: PerShard::new(|| RefCell::new(None)),
            }),
        }
    }

    fn configure(mut self, f: impl FnOnce(&mut Inner<C>)) -> Self {
        let inner = Arc::get_mut(&mut self.inner).expect("configure the outbox before cloning it");
        f(inner);
        self
    }

    /// Store events of type `E` under `topic` — a stable name, since rows outlive
    /// deployments (renaming the Rust type is fine; renaming the topic is not).
    ///
    /// # Panics
    /// If `topic` or `E` is registered twice, or after the outbox was cloned.
    #[must_use]
    pub fn event<E: Serialize + DeserializeOwned + 'static>(self, topic: &str) -> Self {
        let topic = topic.to_string();
        self.configure(|inner| {
            assert!(inner.topics.insert(TypeId::of::<E>(), topic.clone()).is_none(), "event type registered twice");
            let decode: Decoder = Arc::new(|payload: &str, bus: EventBus| {
                let event: E = serde_json::from_str(payload).map_err(|e| format!("payload does not decode: {e}"))?;
                Ok(Box::pin(async move { bus.publish(event).await.map_err(|e| e.to_string()) }) as Publish)
            });
            assert!(inner.decoders.insert(topic, decode).is_none(), "topic registered twice");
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

    /// Most events one [`relay`](Self::relay) pass delivers (default 100).
    #[must_use]
    pub fn batch(self, n: u64) -> Self {
        self.configure(|inner| inner.batch = n.max(1))
    }

    /// Attempts before a failing event is parked (default 10).
    #[must_use]
    pub fn max_attempts(self, n: u32) -> Self {
        self.configure(|inner| inner.max_attempts = n.max(1))
    }

    /// How long a claim keeps other instances off a row (default 60 s) — longer
    /// than any listener takes, or another instance may deliver it again.
    #[must_use]
    pub fn claim_for(self, d: Duration) -> Self {
        self.configure(|inner| inner.claim = d)
    }

    /// How long delivered rows are kept (default 1 hour).
    #[must_use]
    pub fn retention(self, d: Duration) -> Self {
        self.configure(|inner| inner.retention = d)
    }

    /// The `CREATE TABLE` statement for the outbox in `C`'s dialect — for a
    /// migration or declarative schema file instead of [`ensure_table`](Self::ensure_table).
    #[must_use]
    pub fn create_table_sql(&self) -> String {
        <C::Sql as SqlConn>::dialect().create_table_sql(&self.inner.table, &columns())
    }

    /// Create the table if it does not exist. Call it at startup: [`record`](Self::record)
    /// runs inside the caller's transaction, where DDL does not belong.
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

    /// Record `event` in `tx`: it is delivered if and only if `tx` commits.
    pub async fn record<E: Serialize + 'static>(&self, tx: &SqlTx<C>, event: &E) -> Result<(), OrmError> {
        let (sql, params) = self.insert(event)?;
        tx.execute_with(&sql, &params).await.map(drop)
    }

    /// Record `event` outside a transaction (it is durable once this returns).
    pub async fn record_now<E: Serialize + 'static>(&self, event: &E) -> Result<(), OrmError> {
        let (sql, params) = self.insert(event)?;
        self.db().await?.execute_with(&sql, &params).await.map(drop)
    }

    fn insert<E: Serialize + 'static>(&self, event: &E) -> Result<(String, Vec<Param>), OrmError> {
        let topic = self.inner.topics.get(&TypeId::of::<E>()).ok_or_else(|| {
            OrmError::Query(format!("{} is not an outbox event: register it with Outbox::event", std::any::type_name::<E>()))
        })?;
        let payload = serde_json::to_string(event).map_err(|e| OrmError::Query(format!("outbox event does not serialize: {e}")))?;
        let d = <C::Sql as SqlConn>::dialect();
        let (q, p) = (|n: &str| d.quote_identifier(n), |i: usize| d.placeholder(i));
        let sql = format!(
            "INSERT INTO {} ({}, {}, {}, {}, {}, {}) VALUES ({}, {}, {}, 0, {}, 0)",
            q(&self.inner.table),
            q("topic"),
            q("payload"),
            q("created_at"),
            q("attempts"),
            q("next_attempt_at"),
            q("claimed_until"),
            p(1),
            p(2),
            p(3),
            p(4),
        );
        let now = now_ms();
        Ok((sql, vec![Param::from(topic.as_str()), Param::from(payload), Param::from(now), Param::from(now)]))
    }

    /// Deliver the events that are due, oldest first, at most [`batch`](Self::batch)
    /// of them. Run it from a scheduled job.
    pub async fn relay(&self, bus: &EventBus) -> Result<RelayReport, OrmError> {
        let inner = &self.inner;
        let db = self.db().await?;
        let d = <C::Sql as SqlConn>::dialect();
        let (q, p) = (|n: &str| d.quote_identifier(n), |i: usize| d.placeholder(i));
        let t = q(&inner.table);
        let (id, delivered_at, next_attempt_at, claimed_until) = (q("id"), q("delivered_at"), q("next_attempt_at"), q("claimed_until"));
        let now = now_ms();

        let due = format!(
            "SELECT {id}, {}, {}, {} FROM {t} WHERE {delivered_at} IS NULL AND {next_attempt_at} <= {} AND {claimed_until} <= {} ORDER BY {id}{}",
            q("topic"),
            q("payload"),
            q("attempts"),
            p(1),
            p(2),
            d.limit_offset(Some(inner.batch), 0)
        );
        let rows = db.query(&due, &[Param::from(now), Param::from(now)]).await?;

        let claim = format!(
            "UPDATE {t} SET {claimed_until} = {}, {} = {} WHERE {id} = {} AND {delivered_at} IS NULL AND {claimed_until} <= {}",
            p(1),
            q("claimed_by"),
            p(2),
            p(3),
            p(4)
        );
        let done = format!("UPDATE {t} SET {delivered_at} = {}, {claimed_until} = 0 WHERE {id} = {}", p(1), p(2));
        let failed = format!(
            "UPDATE {t} SET {} = {}, {next_attempt_at} = {}, {} = {}, {claimed_until} = 0 WHERE {id} = {}",
            q("attempts"),
            p(1),
            p(2),
            q("last_error"),
            p(3),
            p(4)
        );

        let mut report = RelayReport::default();
        for row in &rows.rows {
            let (Some(row_id), Some(topic), Some(payload), Some(attempts)) =
                (row[0].as_i64(), row[1].as_str(), row[2].as_str(), row[3].as_i64())
            else {
                return Err(OrmError::Query(format!("{} has an unexpected shape", inner.table)));
            };
            let claimed_until_ms = now_ms() + inner.claim.as_millis() as i64;
            let params = [Param::from(claimed_until_ms), Param::from(inner.holder.as_str()), Param::from(row_id), Param::from(now)];
            if db.execute_with(&claim, &params).await? == 0 {
                report.skipped += 1;
                continue;
            }
            let outcome = match inner.decoders.get(topic) {
                Some(decode) => match decode(payload, bus.clone()) {
                    Ok(publish) => publish.await,
                    Err(e) => Err(e),
                },
                None => Err(format!("no event type registered for topic {topic:?}")),
            };
            match outcome {
                Ok(()) => {
                    db.execute_with(&done, &[Param::from(now_ms()), Param::from(row_id)]).await?;
                    report.delivered += 1;
                }
                Err(error) => {
                    let attempts = attempts + 1;
                    let next = if attempts >= i64::from(inner.max_attempts) {
                        kernway_log::error!(target: "kernway_outbox", "event {row_id} ({topic}) parked after {attempts} attempts: {error}");
                        PARKED
                    } else {
                        kernway_log::warn!(target: "kernway_outbox", "event {row_id} ({topic}) attempt {attempts} failed: {error}");
                        now_ms() + backoff(attempts).as_millis() as i64
                    };
                    let params = [Param::from(attempts), Param::from(next), Param::from(error), Param::from(row_id)];
                    db.execute_with(&failed, &params).await?;
                    report.failed += 1;
                }
            }
        }

        // Delivered rows past retention: nobody needs them. Best effort.
        let horizon = now_ms() - inner.retention.as_millis() as i64;
        let cleanup = format!("DELETE FROM {t} WHERE {delivered_at} IS NOT NULL AND {delivered_at} < {}", p(1));
        let _ = db.execute_with(&cleanup, &[Param::from(horizon)]).await;
        Ok(report)
    }
}

impl<C: SqlConnect> Outbox<C> {
    /// Parked events, oldest first, at most `limit`.
    pub async fn parked(&self, limit: u64) -> Result<Vec<Parked>, OrmError> {
        let d = <C::Sql as SqlConn>::dialect();
        let q = |n: &str| d.quote_identifier(n);
        let sql = format!(
            "SELECT {}, {}, {}, {}, {}, {} FROM {} WHERE {} IS NULL AND {} = {} ORDER BY {}{}",
            q("id"),
            q("topic"),
            q("payload"),
            q("attempts"),
            q("created_at"),
            q("last_error"),
            q(&self.inner.table),
            q("delivered_at"),
            q("next_attempt_at"),
            d.placeholder(1),
            q("id"),
            d.limit_offset(Some(limit), 0)
        );
        let rows = self.db().await?.query(&sql, &[Param::from(PARKED)]).await?;
        rows.rows
            .iter()
            .map(|row| match (row[0].as_i64(), row[1].as_str(), row[2].as_str(), row[3].as_i64(), row[4].as_i64()) {
                (Some(id), Some(topic), Some(payload), Some(attempts), Some(created_at_ms)) => Ok(Parked {
                    id,
                    topic: topic.to_string(),
                    payload: payload.to_string(),
                    attempts,
                    created_at_ms,
                    last_error: row[5].as_str().map(str::to_string),
                }),
                _ => Err(OrmError::Query(format!("{} has an unexpected shape", self.inner.table))),
            })
            .collect()
    }

    /// Send parked event `id` round again: due now, with a fresh set of
    /// [`max_attempts`](Self::max_attempts). `false` if it is not parked
    /// (delivered, discarded, or still being retried).
    pub async fn replay(&self, id: i64) -> Result<bool, OrmError> {
        let d = <C::Sql as SqlConn>::dialect();
        let (q, p) = (|n: &str| d.quote_identifier(n), |i: usize| d.placeholder(i));
        let sql = format!(
            "UPDATE {} SET {} = 0, {} = {}, {} = 0 WHERE {} = {} AND {} IS NULL AND {} = {}",
            q(&self.inner.table),
            q("attempts"),
            q("next_attempt_at"),
            p(1),
            q("claimed_until"),
            q("id"),
            p(2),
            q("delivered_at"),
            q("next_attempt_at"),
            p(3)
        );
        let changed = self.db().await?.execute_with(&sql, &[Param::from(now_ms()), Param::from(id), Param::from(PARKED)]).await?;
        Ok(changed > 0)
    }

    /// Drop parked event `id` for good. `false` if it is not parked.
    pub async fn discard(&self, id: i64) -> Result<bool, OrmError> {
        let d = <C::Sql as SqlConn>::dialect();
        let (q, p) = (|n: &str| d.quote_identifier(n), |i: usize| d.placeholder(i));
        let sql = format!(
            "DELETE FROM {} WHERE {} = {} AND {} IS NULL AND {} = {}",
            q(&self.inner.table),
            q("id"),
            p(1),
            q("delivered_at"),
            q("next_attempt_at"),
            p(2)
        );
        let changed = self.db().await?.execute_with(&sql, &[Param::from(id), Param::from(PARKED)]).await?;
        Ok(changed > 0)
    }

    /// A handler for `AppBuilder::dev_panel` (feature `dev-panel`): the parked
    /// events, each with Replay and Discard buttons.
    #[cfg(feature = "dev-panel")]
    pub fn dev_panel(
        &self,
    ) -> impl Fn(kernway_core::request::Request) -> Pin<Box<dyn Future<Output = kernway_core::response::Response>>> + Send + Sync + 'static
    {
        let outbox = self.clone();
        move |req: kernway_core::request::Request| {
            let outbox = outbox.clone();
            Box::pin(async move { outbox.dev_page(req).await })
        }
    }

    #[cfg(feature = "dev-panel")]
    async fn dev_page(&self, req: kernway_core::request::Request) -> kernway_core::response::Response {
        use kernway_core::dev_page::{escape, page};
        if req.method == "POST" {
            let body = req.body_bytes();
            let field = |name: &str| kernway_core::url::form_field(&body, name);
            let (replay, discard) = (field("replay"), field("discard"));
            let note = match (replay.parse::<i64>(), discard.parse::<i64>()) {
                (Ok(id), _) => match self.replay(id).await {
                    Ok(true) => format!("Event {id} is due again."),
                    Ok(false) => format!("Event {id} is not parked."),
                    Err(e) => format!("Cannot replay {id}: {e}"),
                },
                (_, Ok(id)) => match self.discard(id).await {
                    Ok(true) => format!("Event {id} is discarded."),
                    Ok(false) => format!("Event {id} is not parked."),
                    Err(e) => format!("Cannot discard {id}: {e}"),
                },
                _ => "Nothing to do.".to_string(),
            };
            let mut back = kernway_core::response::Response::new(kernway_core::error::StatusCode(303));
            back.headers.insert("location", &format!("{}?note={}", req.path, kernway_core::url::percent_encode(&note)));
            return back;
        }
        let mut body = String::new();
        if let Some(note) = req.query.get("note") {
            body.push_str(&format!("<p><b>{}</b></p>", escape(note)));
        }
        body.push_str("<h2>Parked events</h2>");
        match self.parked(100).await {
            Ok(parked) if parked.is_empty() => body.push_str("<p>None.</p>"),
            Ok(parked) => {
                body.push_str("<table><tr><th>Id</th><th>Topic</th><th>Attempts</th><th>Last error</th><th>Payload</th><th></th></tr>");
                for p in parked {
                    body.push_str(&format!(
                        "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td><code>{}</code></td><td><form method=\"post\"><button name=\"replay\" value=\"{id}\">Replay</button> <button name=\"discard\" value=\"{id}\">Discard</button></form></td></tr>",
                        p.id,
                        escape(&p.topic),
                        p.attempts,
                        escape(p.last_error.as_deref().unwrap_or("")),
                        escape(&p.payload),
                        id = p.id
                    ));
                }
                body.push_str("</table>");
            }
            Err(e) => body.push_str(&format!("<p>Cannot read the outbox: {}</p>", escape(&e.to_string()))),
        }
        page("Outbox", &body)
    }
}

/// 1 s, 2 s, 4 s … capped at an hour.
fn backoff(attempts: i64) -> Duration {
    let exp = u32::try_from(attempts.saturating_sub(1).clamp(0, 12)).unwrap_or(12);
    Duration::from_secs(2u64.pow(exp)).min(Duration::from_secs(3600))
}

fn columns() -> Vec<ColumnDef> {
    let col = |name: &'static str, col_type, nullable, primary_key, auto| ColumnDef {
        name,
        field: name,
        col_type,
        nullable,
        primary_key,
        unique: false,
        auto,
    };
    vec![
        col("id", ColumnType::BigInt, false, true, true),
        col("topic", ColumnType::Text, false, false, false),
        col("payload", ColumnType::Text, false, false, false),
        col("created_at", ColumnType::BigInt, false, false, false),
        col("attempts", ColumnType::BigInt, false, false, false),
        col("next_attempt_at", ColumnType::BigInt, false, false, false),
        col("claimed_until", ColumnType::BigInt, false, false, false),
        col("claimed_by", ColumnType::Text, true, false, false),
        col("delivered_at", ColumnType::BigInt, true, false, false),
        col("last_error", ColumnType::Text, true, false, false),
    ]
}

fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::backoff;
    use std::time::Duration;

    #[test]
    fn backoff_doubles_from_a_second_and_stops_at_an_hour() {
        assert_eq!(backoff(1), Duration::from_secs(1));
        assert_eq!(backoff(2), Duration::from_secs(2));
        assert_eq!(backoff(5), Duration::from_secs(16));
        assert_eq!(backoff(40), Duration::from_secs(3600));
    }
}
