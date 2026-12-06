//! Edge ↔ cloud sync ([KEP-0018]): an **op log** written in the same transaction as
//! the change it describes, shipped to a hub, and applied there **once, in order** —
//! and back down to the edges. A shop's edge server keeps selling with the Internet
//! down; when it is back, what it did reaches the cloud, and what the cloud did
//! reaches it.
//!
//! ```rust,ignore
//! #[derive(Serialize, Deserialize)]
//! struct TicketPaid { ticket: u64, cents: i64 }
//!
//! // On every node, the same registrations: how to apply an op that came from elsewhere.
//! let sync = SyncLog::new(move || MySqlConnect(cfg.clone()), node_id)   // "shop-17-edge", "cloud"
//!     .op("ticket-paid", |op: TicketPaid, tx, _meta| async move {
//!         tx.execute_with("UPDATE tickets SET paid = ? WHERE id = ?", &[op.cents.into(), op.ticket.into()]).await?;
//!         Ok(())
//!     });
//! sync.ensure_tables().await?;
//!
//! // A local change and its op commit together, or neither does.
//! db.transaction(|tx| Box::pin(async move {
//!     tx.execute_with("UPDATE tickets SET paid = ? WHERE id = ?", &[..]).await?;
//!     sync.record(&tx, "shop-17", &TicketPaid { ticket: 9, cents: 4500 }).await?;
//!     Ok(())
//! })).await?;
//!
//! // The hub (cloud) serves two endpoints …
//! .post("/_sync/push", { let s = sync.clone(); move |req: Request, _: &RequestScope| { let s = s.clone(); async move { s.handle_push(&req).await } } })
//! .post("/_sync/pull", { let s = sync.clone(); move |req: Request, _: &RequestScope| { let s = s.clone(); async move { s.handle_pull(&req).await } } })
//! // … and an edge keeps in step with it.
//! .background("sync", { let peer = sync.peer("https://shop-17.joypos.us/_sync", &["shop-17"]).token(&secret); move |stop| peer.clone().run(stop) })
//! ```
//!
//! # How it stays correct
//!
//! - **Ordered, gapless, once.** Each node numbers its own ops 1, 2, 3 … (`seq`,
//!   per origin) under a row lock, so they commit in order and without holes. A
//!   receiver applies an origin's ops only in that order, and only once: a repeat
//!   is skipped, a hole stops that origin until the missing op arrives. Shipping
//!   can therefore be retried freely.
//! - **One writer per scope.** A scope (a shop, a tenant) has a writer and an
//!   *epoch*. When the edge is dead the hub [`take_over`](SyncLog::take_over)s:
//!   the epoch goes up, and the edge, once it hears of it, refuses new writes for
//!   that scope ([`SyncError::Fenced`]) instead of forking history. Ops it wrote
//!   before hearing are *late*; [`on_late`](SyncLog::on_late) decides whether they
//!   are applied (the default) or kept aside.
//! - **Scopes are fenced by credentials.** The hub accepts an op only from its
//!   origin, and only for a scope that origin may write
//!   ([`authorize`](SyncLog::authorize)).
//!
//! # Metrics
//!
//! [`metrics`](SyncLog::metrics) registers, on a `kernway_metrics::Registry`:
//!
//! - `kernway_sync_unacked{peer}`: this node's ops the hub at `peer` has not
//!   acknowledged yet (an edge's backlog while offline).
//! - `kernway_sync_applied_timestamp_seconds{origin}`: when the last op applied
//!   from `origin` was written. `time() - …` is how far behind that origin
//!   this node is (while the origin keeps writing).
//! - `kernway_sync_rounds_total{peer, result}`: sync rounds, `ok` or `error`.
//! - `kernway_sync_ops_total{peer, direction}`: ops `pushed` and `pulled`.
//!
//! # Keeping the log small
//!
//! Every op stays in `_ops` until [`prune`](SyncLog::prune) removes it. An op
//! goes once every node that needs it holds it: this node's own ops once each
//! hub it pushes to has acknowledged them, and any op once every node that
//! pulls its scope from here has pulled it (the hub remembers how far each
//! puller got). Call it now and then, from a job or a background task. A node
//! that joins after ops are pruned starts from a copy of the database, not
//! from an empty one, and a node retired for good is let go with
//! [`forget_puller`](SyncLog::forget_puller) so it does not hold pruning back.
//!
//! [KEP-0018]: https://github.com/tacpham/kernway/blob/main/docs/kep/0018-edge-sync.md

use std::any::TypeId;
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use kernway_core::error::StatusCode;
use kernway_core::request::Request;
use kernway_core::response::Response;
use kernway_orm_core::entity::{ColumnDef, ColumnType};
use kernway_orm_core::error::OrmError;
use kernway_orm_core::transaction::TransactionalDriver;
use kernway_orm_sql::{Param, SqlConn, SqlConnect, SqlDb, SqlTx, Value};
use rt_core::state::PerShard;
use rt_core::{MailboxReceiver, MailboxSender, Shutdown};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

/// Default prefix of the tables (`kernway_sync_ops`, `_applied`, `_epoch`, `_peer`, `_puller`, `_pulled`).
pub const DEFAULT_PREFIX: &str = "kernway_sync";

/// What an applied op is told about itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpMeta {
    /// The node that wrote it.
    pub origin: String,
    /// Its number on that node.
    pub seq: i64,
    /// The scope (shop, tenant) it belongs to.
    pub scope: String,
    /// The scope's epoch when it was written.
    pub epoch: i64,
    /// When it was written (Unix ms, the origin's clock).
    pub at: i64,
    /// Written under an older epoch than the receiver knows: its origin had
    /// already lost the scope when it wrote this.
    pub late: bool,
}

/// An op's identity: its origin and its number there.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct OpId {
    /// The node that wrote it.
    pub origin: String,
    /// Its number on that node.
    pub seq: i64,
}

/// Who may write a scope now.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Writer {
    /// Goes up at every change of writer.
    pub epoch: i64,
    /// The node.
    pub writer: String,
}

/// Why a sync operation failed.
#[derive(Debug)]
pub enum SyncError {
    /// This node may not write `scope`: `writer` holds it since `epoch`.
    Fenced {
        /// The scope.
        scope: String,
        /// The epoch that fenced this node.
        epoch: i64,
        /// Who writes the scope now.
        writer: String,
    },
    /// The database.
    Orm(OrmError),
    /// A setup mistake (an op type not registered, a malformed table).
    Usage(String),
}

impl std::fmt::Display for SyncError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SyncError::Fenced { scope, epoch, writer } => write!(f, "scope {scope} is written by {writer} since epoch {epoch}; this node may not write it"),
            SyncError::Orm(e) => write!(f, "{e}"),
            SyncError::Usage(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for SyncError {}

impl From<OrmError> for SyncError {
    fn from(e: OrmError) -> Self {
        SyncError::Orm(e)
    }
}

impl From<SyncError> for OrmError {
    fn from(e: SyncError) -> Self {
        match e {
            SyncError::Orm(e) => e,
            other => OrmError::Query(other.to_string()),
        }
    }
}

/// One op on the wire.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireOp {
    /// The node that wrote it.
    pub origin: String,
    /// Its number there.
    pub seq: i64,
    /// Its scope.
    pub scope: String,
    /// The scope's epoch when written.
    pub epoch: i64,
    /// The registered kind.
    pub kind: String,
    /// The op, as JSON.
    pub payload: String,
    /// When it was written (Unix ms).
    pub at: i64,
}

#[derive(Serialize, Deserialize)]
struct PushRequest {
    from: String,
    ops: Vec<WireOp>,
}

#[derive(Serialize, Deserialize, Default)]
struct PushResponse {
    /// The highest seq of `from` the hub holds.
    applied: i64,
    /// The writers of the scopes the ops were in.
    writers: BTreeMap<String, Writer>,
    /// Why the hub stopped before the end of the batch, if it did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    stopped: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct PullRequest {
    node: String,
    scopes: Vec<String>,
    /// The highest seq the puller holds, per origin.
    after: BTreeMap<String, i64>,
    limit: u64,
}

#[derive(Serialize, Deserialize, Default)]
struct PullResponse {
    ops: Vec<WireOp>,
    writers: BTreeMap<String, Writer>,
}

/// What [`SyncLog::ingest`] did with one op.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ingested {
    /// Applied (and stored).
    Applied,
    /// Late and refused by [`on_late`](SyncLog::on_late): stored, marked, not applied.
    Rejected,
    /// Already held: skipped.
    Duplicate,
    /// An op of its origin is missing before it: not applied, the sender resends.
    Gap {
        /// The seq expected next from that origin.
        expected: i64,
    },
}

type Apply<C> = Arc<dyn Fn(&str, SqlTx<C>, OpMeta) -> Result<Pin<Box<dyn Future<Output = Result<(), String>>>>, String> + Send + Sync>;
type LateFn = Arc<dyn Fn(&OpMeta) -> bool + Send + Sync>;
type AuthFn = Arc<dyn Fn(&Request, &str, &str) -> bool + Send + Sync>;

struct Inner<C: SqlConnect> {
    connect: Arc<dyn Fn() -> C + Send + Sync>,
    node: String,
    prefix: String,
    types: HashMap<TypeId, String>,
    appliers: HashMap<String, Apply<C>>,
    on_late: LateFn,
    authorize: Option<AuthFn>,
    token: Option<String>,
    db: PerShard<RefCell<Option<SqlDb<C>>>>,
    kick: MailboxSender<()>,
    // Lock: taken once, by the loop that runs the peer.
    inbox: Mutex<Option<MailboxReceiver<()>>>,
    /// Per puller, the scopes and cursors last written to `_puller` / `_pulled`,
    /// so a pull that brings nothing new writes nothing.
    pulls: Mutex<HashMap<String, Pulled>>,
    metrics: Option<SyncMetrics>,
}

/// The families [`SyncLog::metrics`] registered.
struct SyncMetrics {
    unacked: kernway_metrics::GaugeVec,
    applied_at: kernway_metrics::GaugeVec,
    rounds: kernway_metrics::CounterVec,
    ops: kernway_metrics::CounterVec,
}

#[derive(Default, Clone)]
struct Pulled {
    scopes: Vec<String>,
    after: BTreeMap<String, i64>,
}

/// The op log of one node ([crate docs](crate)). Cheap to clone; `Send + Sync`.
pub struct SyncLog<C: SqlConnect> {
    inner: Arc<Inner<C>>,
}

impl<C: SqlConnect> Clone for SyncLog<C> {
    fn clone(&self) -> Self {
        Self { inner: Arc::clone(&self.inner) }
    }
}

impl<C: SqlConnect + 'static> SyncLog<C> {
    /// The op log of `node` — a name unique among the nodes that sync together
    /// and stable for the node's life (its ops are numbered under it).
    pub fn new(connect: impl Fn() -> C + Send + Sync + 'static, node: &str) -> Self {
        let (kick, inbox) = rt_core::mailbox(1);
        Self {
            inner: Arc::new(Inner {
                connect: Arc::new(connect),
                node: node.to_string(),
                prefix: DEFAULT_PREFIX.to_string(),
                types: HashMap::new(),
                appliers: HashMap::new(),
                on_late: Arc::new(|_| true),
                authorize: None,
                token: None,
                db: PerShard::new(|| RefCell::new(None)),
                kick,
                inbox: Mutex::new(Some(inbox)),
                pulls: Mutex::new(HashMap::new()),
                metrics: None,
            }),
        }
    }

    fn configure(mut self, f: impl FnOnce(&mut Inner<C>)) -> Self {
        let inner = Arc::get_mut(&mut self.inner).expect("configure the sync log before cloning it");
        f(inner);
        self
    }

    /// Ops of type `T`, stored under `kind` (stable across releases), applied on a
    /// receiving node with `apply` — inside the transaction that records the op as
    /// held, so both happen or neither does.
    ///
    /// # Panics
    /// If `kind` or `T` is registered twice, or after the log was cloned.
    #[must_use]
    pub fn op<T, F, Fut>(self, kind: &str, apply: F) -> Self
    where
        T: Serialize + DeserializeOwned + 'static,
        F: Fn(T, SqlTx<C>, OpMeta) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), String>> + 'static,
    {
        let kind = kind.to_string();
        let apply: Apply<C> = Arc::new(move |payload: &str, tx, meta| {
            let op: T = serde_json::from_str(payload).map_err(|e| format!("payload does not decode: {e}"))?;
            Ok(Box::pin(apply(op, tx, meta)) as Pin<Box<dyn Future<Output = Result<(), String>>>>)
        });
        self.configure(|inner| {
            assert!(inner.types.insert(TypeId::of::<T>(), kind.clone()).is_none(), "op type registered twice");
            assert!(inner.appliers.insert(kind, apply).is_none(), "op kind registered twice");
        })
    }

    /// Decide what to do with a *late* op — written by a node that had already lost
    /// its scope: `true` applies it (the default: the shop's sales during an outage
    /// are real), `false` stores it marked rejected, for someone to look at.
    #[must_use]
    pub fn on_late(self, decide: impl Fn(&OpMeta) -> bool + Send + Sync + 'static) -> Self {
        self.configure(|inner| inner.on_late = Arc::new(decide))
    }

    /// The shared secret: a hub requires it as `Authorization: Bearer …`, a peer
    /// sends it. With [`authorize`](Self::authorize) as well, both must pass.
    #[must_use]
    pub fn token(self, token: &str) -> Self {
        let token = token.to_string();
        self.configure(|inner| inner.token = Some(token))
    }

    /// On a hub: may the request, from `node`, push or pull `scope`? One edge per
    /// shop sees only its shop: check the node's own credentials here.
    #[must_use]
    pub fn authorize(self, check: impl Fn(&Request, &str, &str) -> bool + Send + Sync + 'static) -> Self {
        self.configure(|inner| inner.authorize = Some(Arc::new(check)))
    }

    /// Report sync on `registry` (see [Metrics](crate#metrics)); use the registry
    /// the app serves `/metrics` from.
    ///
    /// # Panics
    /// If `registry` already has one of these names registered differently.
    #[must_use]
    pub fn metrics(self, registry: &kernway_metrics::Registry) -> Self {
        let conflict = |name: &str| format!("{name} is registered differently in this registry");
        let m = SyncMetrics {
            unacked: registry
                .gauge_vec("kernway_sync_unacked", "This node's ops the hub has not acknowledged yet.", &["peer"])
                .unwrap_or_else(|_| panic!("{}", conflict("kernway_sync_unacked"))),
            applied_at: registry
                .gauge_vec("kernway_sync_applied_timestamp_seconds", "When the last op applied from each origin was written (Unix seconds).", &["origin"])
                .unwrap_or_else(|_| panic!("{}", conflict("kernway_sync_applied_timestamp_seconds"))),
            rounds: registry
                .counter_vec("kernway_sync_rounds_total", "Sync rounds with a hub, by result (ok, error).", &["peer", "result"])
                .unwrap_or_else(|_| panic!("{}", conflict("kernway_sync_rounds_total"))),
            ops: registry
                .counter_vec("kernway_sync_ops_total", "Ops pushed to and pulled from a hub.", &["peer", "direction"])
                .unwrap_or_else(|_| panic!("{}", conflict("kernway_sync_ops_total"))),
        };
        self.configure(|i| i.metrics = Some(m))
    }

    /// Use `prefix` for the table names instead of [`DEFAULT_PREFIX`].
    #[must_use]
    pub fn table_prefix(self, prefix: &str) -> Self {
        let prefix = prefix.to_string();
        self.configure(|inner| inner.prefix = prefix)
    }

    /// This node's name.
    #[must_use]
    pub fn node(&self) -> &str {
        &self.inner.node
    }

    fn sql(&self) -> Sql {
        Sql::new(<C::Sql as SqlConn>::dialect(), &self.inner.prefix)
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

    /// The `CREATE TABLE` statements, for a migration or schema file.
    #[must_use]
    pub fn create_tables_sql(&self) -> Vec<String> {
        self.sql().create_tables()
    }

    /// Create the tables if they do not exist, and this node's counter. Call it at
    /// startup, before the first [`record`](Self::record).
    pub async fn ensure_tables(&self) -> Result<(), OrmError> {
        let db = self.db().await?;
        for sql in self.create_tables_sql() {
            db.execute(&sql).await?;
        }
        self.ensure_origin(&db, &self.inner.node).await
    }

    async fn ensure_origin(&self, db: &SqlDb<C>, origin: &str) -> Result<(), OrmError> {
        let s = self.sql();
        match db.execute_with(&s.insert_origin(), &[Param::from(origin), Param::from(origin)]).await {
            Ok(_) | Err(OrmError::UniqueViolation { .. }) => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// Record `op` in `scope`, in `tx`: it exists, numbered, if and only if `tx`
    /// commits. Refused with [`SyncError::Fenced`] if another node writes `scope`.
    pub async fn record<T: Serialize + 'static>(&self, tx: &SqlTx<C>, scope: &str, op: &T) -> Result<OpId, SyncError> {
        let kind = self
            .inner
            .types
            .get(&TypeId::of::<T>())
            .ok_or_else(|| SyncError::Usage(format!("{} is not a sync op: register it with SyncLog::op", std::any::type_name::<T>())))?;
        let payload = serde_json::to_string(op).map_err(|e| SyncError::Usage(format!("op does not serialize: {e}")))?;
        let s = self.sql();
        let node = self.inner.node.as_str();
        let epoch = match read_writer(&tx.query(&s.writer(), &[Param::from(scope)]).await?.rows) {
            Some(w) if w.writer != node => return Err(SyncError::Fenced { scope: scope.to_string(), epoch: w.epoch, writer: w.writer }),
            Some(w) => w.epoch,
            None => 0,
        };
        // The counter row is locked until `tx` ends: this node's ops commit in order.
        if tx.execute_with(&s.bump(), &[Param::from(node)]).await? == 0 {
            return Err(SyncError::Usage("this node has no counter: call SyncLog::ensure_tables at startup".into()));
        }
        let seq = int(tx.query(&s.applied_of(), &[Param::from(node)]).await?.rows.first().map(|r| &r[0])).ok_or_else(|| SyncError::Usage("counter".into()))?;
        let op = WireOp { origin: node.to_string(), seq, scope: scope.to_string(), epoch, kind: kind.clone(), payload, at: now_ms() };
        tx.execute_with(&s.insert_op(), &s.op_params(&op, false)).await?;
        self.kick();
        Ok(OpId { origin: op.origin, seq })
    }

    /// Wake this node's [`Peer`] now (a [`record`](Self::record) does).
    pub fn kick(&self) {
        let _ = self.inner.kick.try_send(());
    }

    /// Who writes `scope`, as far as this node knows; `None` before anyone took it.
    pub async fn writer(&self, scope: &str) -> Result<Option<Writer>, OrmError> {
        Ok(read_writer(&self.db().await?.query(&self.sql().writer(), &[Param::from(scope)]).await?.rows))
    }

    /// Make this node the writer of `scope`, under a new epoch — on the hub, when
    /// the edge that wrote it is gone. The edge is fenced once it hears of it.
    pub async fn take_over(&self, scope: &str) -> Result<Writer, OrmError> {
        self.assign_writer(scope, &self.inner.node.clone()).await
    }

    /// Make `writer` the writer of `scope` under a new epoch — on the hub, to hand
    /// a scope back to an edge that came back.
    pub async fn assign_writer(&self, scope: &str, writer: &str) -> Result<Writer, OrmError> {
        let db = self.db().await?;
        let s = self.sql();
        loop {
            let current = read_writer(&db.query(&s.writer(), &[Param::from(scope)]).await?.rows);
            let next = Writer { epoch: current.as_ref().map_or(1, |w| w.epoch + 1), writer: writer.to_string() };
            let changed = match &current {
                Some(w) => db.execute_with(&s.bump_writer(), &[Param::from(next.epoch), Param::from(writer), Param::from(scope), Param::from(w.epoch)]).await?,
                None => match db.execute_with(&s.insert_writer(), &[Param::from(scope), Param::from(next.epoch), Param::from(writer), Param::from(scope)]).await {
                    Ok(n) => n,
                    Err(OrmError::UniqueViolation { .. }) => 0,
                    Err(e) => return Err(e),
                },
            };
            if changed > 0 {
                kernway_log::info!(target: "kernway_sync", "scope {scope}: {writer} writes it from epoch {}", next.epoch);
                return Ok(next);
            }
        }
    }

    /// Learn of a writer from a peer: adopt it if its epoch is newer.
    async fn adopt(&self, scope: &str, w: &Writer) -> Result<(), OrmError> {
        let db = self.db().await?;
        let s = self.sql();
        match read_writer(&db.query(&s.writer(), &[Param::from(scope)]).await?.rows) {
            Some(cur) if cur.epoch >= w.epoch => Ok(()),
            Some(cur) => db
                .execute_with(&s.bump_writer(), &[Param::from(w.epoch), Param::from(w.writer.as_str()), Param::from(scope), Param::from(cur.epoch)])
                .await
                .map(drop),
            None => match db.execute_with(&s.insert_writer(), &[Param::from(scope), Param::from(w.epoch), Param::from(w.writer.as_str()), Param::from(scope)]).await {
                Ok(_) | Err(OrmError::UniqueViolation { .. }) => Ok(()),
                Err(e) => Err(e),
            },
        }
    }

    /// The highest seq this node holds, per origin.
    pub async fn applied(&self) -> Result<BTreeMap<String, i64>, OrmError> {
        let rows = self.db().await?.query(&self.sql().all_applied(), &[]).await?;
        let mut out = BTreeMap::new();
        for row in &rows.rows {
            if let (Some(origin), Some(seq)) = (row[0].as_str(), int(Some(&row[1]))) {
                out.insert(origin.to_string(), seq);
            }
        }
        Ok(out)
    }

    /// Apply one op from another node, in its own transaction: once, in its
    /// origin's order.
    pub async fn ingest(&self, op: &WireOp) -> Result<Ingested, SyncError> {
        if op.origin == self.inner.node {
            return Ok(Ingested::Duplicate);
        }
        let apply = self
            .inner
            .appliers
            .get(&op.kind)
            .cloned()
            .ok_or_else(|| SyncError::Usage(format!("no op kind {:?} is registered in this build", op.kind)))?;
        let db = self.db().await?;
        self.ensure_origin(&db, &op.origin).await?;
        let s = self.sql();
        let held = int(db.query(&s.applied_of(), &[Param::from(op.origin.as_str())]).await?.rows.first().map(|r| &r[0])).unwrap_or(0);
        if op.seq <= held {
            return Ok(Ingested::Duplicate);
        }
        if op.seq > held + 1 {
            return Ok(Ingested::Gap { expected: held + 1 });
        }
        let writer = read_writer(&db.query(&s.writer(), &[Param::from(op.scope.as_str())]).await?.rows);
        let late = writer.as_ref().is_some_and(|w| op.epoch < w.epoch && w.writer != op.origin);
        let meta = OpMeta { origin: op.origin.clone(), seq: op.seq, scope: op.scope.clone(), epoch: op.epoch, at: op.at, late };
        let accept = !late || (self.inner.on_late)(&meta);
        if late {
            kernway_log::warn!(
                target: "kernway_sync",
                "late op {}#{} in {} (epoch {} < {}): {}",
                op.origin,
                op.seq,
                op.scope,
                op.epoch,
                writer.as_ref().map_or(0, |w| w.epoch),
                if accept { "applied" } else { "rejected" }
            );
        }
        let (op2, s2) = (op.clone(), self.sql());
        let outcome = db
            .transaction(move |tx| {
                Box::pin(async move {
                    // Claims the next seq of this origin; a concurrent ingest of the
                    // same op finds 0 rows and backs off.
                    let params = [Param::from(op2.seq), Param::from(op2.origin.as_str()), Param::from(op2.seq - 1)];
                    if tx.execute_with(&s2.advance(), &params).await? == 0 {
                        return Ok(Ingested::Duplicate);
                    }
                    tx.execute_with(&s2.insert_op(), &s2.op_params(&op2, !accept)).await?;
                    if !accept {
                        return Ok(Ingested::Rejected);
                    }
                    let run = apply(&op2.payload, tx.clone(), meta).map_err(OrmError::Query)?;
                    run.await.map_err(|e| OrmError::Query(format!("applying {}#{} ({}): {e}", op2.origin, op2.seq, op2.kind)))?;
                    Ok(Ingested::Applied)
                })
            })
            .await?;
        if let (Some(m), Ingested::Applied | Ingested::Rejected) = (&self.inner.metrics, outcome) {
            m.applied_at.with(&[op.origin.as_str()]).set(op.at / 1000);
        }
        if op.epoch > writer.as_ref().map_or(0, |w| w.epoch) {
            // Written under a newer epoch than we knew: its origin is the writer.
            self.adopt(&op.scope, &Writer { epoch: op.epoch, writer: op.origin.clone() }).await?;
        }
        Ok(outcome)
    }

    /// The request carries the hub's credentials. With neither a token nor an
    /// `authorize` hook configured, nothing is accepted.
    fn credentials_ok(&self, req: &Request) -> bool {
        match &self.inner.token {
            Some(t) => {
                let sent = req.headers.get("authorization").and_then(|v| v.strip_prefix("Bearer ")).unwrap_or("");
                kernway_codec::digest::constant_time_eq(sent.as_bytes(), t.as_bytes())
            }
            None => self.inner.authorize.is_some(),
        }
    }

    /// May the request, from `node`, push or pull `scope`?
    fn may(&self, req: &Request, node: &str, scope: &str) -> bool {
        self.credentials_ok(req) && self.inner.authorize.as_ref().map_or(true, |f| f(req, node, scope))
    }

    /// The hub's `POST …/push`: apply a batch of one node's ops, in order.
    pub async fn handle_push(&self, req: &Request) -> Response {
        let body: PushRequest = match serde_json::from_slice(&req.body_bytes()) {
            Ok(b) => b,
            Err(e) => return error(StatusCode::BAD_REQUEST, &format!("not a push: {e}")),
        };
        let mut scopes: Vec<&str> = body.ops.iter().map(|o| o.scope.as_str()).collect();
        scopes.sort_unstable();
        scopes.dedup();
        if !self.credentials_ok(req) || body.ops.iter().any(|o| o.origin != body.from) || scopes.iter().any(|s| !self.may(req, &body.from, s)) {
            return error(StatusCode::FORBIDDEN, "this node may not push these ops");
        }
        let mut stopped = None;
        for op in &body.ops {
            match self.ingest(op).await {
                Ok(Ingested::Applied | Ingested::Rejected | Ingested::Duplicate) => {}
                Ok(Ingested::Gap { expected }) => {
                    stopped = Some(format!("expected seq {expected}"));
                    break;
                }
                Err(e) => {
                    kernway_log::error!(target: "kernway_sync", "push from {}: op {}#{} not applied: {e}", body.from, op.origin, op.seq);
                    stopped = Some(e.to_string());
                    break;
                }
            }
        }
        let mut response = PushResponse { stopped, ..PushResponse::default() };
        match self.applied().await {
            Ok(applied) => response.applied = applied.get(&body.from).copied().unwrap_or(0),
            Err(e) => return error(StatusCode::SERVICE_UNAVAILABLE, &e.to_string()),
        }
        for scope in scopes {
            if let Ok(Some(w)) = self.writer(scope).await {
                response.writers.insert(scope.to_string(), w);
            }
        }
        json(&response)
    }

    /// The hub's `POST …/pull`: the ops of `scopes` the caller does not hold yet,
    /// each origin's in order.
    pub async fn handle_pull(&self, req: &Request) -> Response {
        let body: PullRequest = match serde_json::from_slice(&req.body_bytes()) {
            Ok(b) => b,
            Err(e) => return error(StatusCode::BAD_REQUEST, &format!("not a pull: {e}")),
        };
        if body.scopes.is_empty() || body.scopes.iter().any(|s| !self.may(req, &body.node, s)) {
            return error(StatusCode::FORBIDDEN, "this node may not pull these scopes");
        }
        // What the puller holds decides what may be pruned: keep it before answering.
        if let Err(e) = self.note_pull(&body).await {
            kernway_log::warn!(target: "kernway_sync", "could not keep how far {} pulled: {e}", body.node);
        }
        match self.ops_for(&body).await {
            Ok(response) => json(&response),
            Err(e) => error(StatusCode::SERVICE_UNAVAILABLE, &e.to_string()),
        }
    }

    /// Keep the puller's scopes and, per origin, how far it holds; only what changed.
    async fn note_pull(&self, pull: &PullRequest) -> Result<(), OrmError> {
        let mut scopes = pull.scopes.clone();
        scopes.sort();
        scopes.dedup();
        let before = self.inner.pulls.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&pull.node).cloned();
        let known = before.is_some();
        let before = before.unwrap_or_default();
        let moved: Vec<(&String, i64)> = pull
            .after
            .iter()
            .filter(|(origin, seq)| **origin != pull.node && before.after.get(*origin) != Some(*seq))
            .map(|(o, s)| (o, *s))
            .collect();
        if known && before.scopes == scopes && moved.is_empty() {
            return Ok(());
        }
        let db = self.db().await?;
        let s = self.sql();
        let node = Param::from(pull.node.as_str());
        if !known || before.scopes != scopes {
            let list = Param::from(serde_json::to_string(&scopes).unwrap_or_default());
            let seen = Param::from(now_ms());
            if db.execute_with(&s.set_puller(), &[list.clone(), seen.clone(), node.clone()]).await? == 0 {
                let _ = db.execute_with(&s.insert_puller(), &[node.clone(), list, seen, node.clone()]).await;
            }
        }
        for (origin, seq) in &moved {
            let o = Param::from(origin.as_str());
            if db.execute_with(&s.set_pulled(), &[Param::from(*seq), node.clone(), o.clone()]).await? == 0 {
                let _ = db.execute_with(&s.insert_pulled(), &[node.clone(), o.clone(), Param::from(*seq), node.clone(), o]).await;
            }
        }
        let mut after = before.after;
        after.extend(moved.into_iter().map(|(o, s)| (o.clone(), s)));
        self.inner.pulls.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(pull.node.clone(), Pulled { scopes, after });
        Ok(())
    }

    /// Delete the ops every node that needs them already holds, if they are older
    /// than `keep`; returns how many went.
    ///
    /// An op of this node is held once every hub it pushes to has acknowledged
    /// it (and, before any hub has, it is kept, unless nodes pull from this
    /// one). Any op is held once every node that pulls its scope from this one
    /// has pulled it. `keep` is the margin for what the log cannot see: a
    /// puller that has not pulled yet, or a hub restored from a backup that asks
    /// for ops again. An op pruned here cannot be sent again: a node that needs
    /// it later starts from a copy of the database.
    pub async fn prune(&self, keep: Duration) -> Result<u64, OrmError> {
        let db = self.db().await?;
        let s = self.sql();
        let node = self.inner.node.as_str();
        let acks: Vec<i64> = db.query(&s.all_acked(), &[]).await?.rows.iter().filter_map(|r| int(r.first())).collect();
        let mut pullers: Vec<(String, Vec<String>)> = Vec::new();
        for row in db.query(&s.all_pullers(), &[]).await?.rows {
            let (Some(n), Some(list)) = (row.first().and_then(Value::as_str), row.get(1).and_then(Value::as_str)) else { continue };
            pullers.push((n.to_string(), serde_json::from_str(list).unwrap_or_default()));
        }
        let mut pulled: HashMap<(String, String), i64> = HashMap::new();
        for row in db.query(&s.all_pulled(), &[]).await?.rows {
            if let (Some(n), Some(o), Some(seq)) = (row.first().and_then(Value::as_str), row.get(1).and_then(Value::as_str), int(row.get(2))) {
                pulled.insert((n.to_string(), o.to_string()), seq);
            }
        }
        let before = now_ms().saturating_sub(i64::try_from(keep.as_millis()).unwrap_or(i64::MAX));
        let mut gone = 0;
        for row in db.query(&s.op_groups(), &[]).await?.rows {
            let (Some(origin), Some(scope)) = (row.first().and_then(Value::as_str), row.get(1).and_then(Value::as_str)) else { continue };
            let mut upto = i64::MAX;
            if origin == node {
                match acks.iter().min() {
                    Some(least) => upto = *least,
                    // Never acknowledged by a hub: only a hub (nodes pull from it) lets go.
                    None if pullers.is_empty() => continue,
                    None => {}
                }
            }
            for (puller, scopes) in &pullers {
                if puller != origin && scopes.iter().any(|sc| sc == scope) {
                    upto = upto.min(pulled.get(&(puller.clone(), origin.to_string())).copied().unwrap_or(0));
                }
            }
            if upto > 0 {
                gone += db.execute_with(&s.delete_ops(), &[Param::from(origin), Param::from(scope), Param::from(upto), Param::from(before)]).await?;
            }
        }
        Ok(gone)
    }

    /// A read-only page for the development dashboard: who writes each scope,
    /// how far this node holds each origin, what each hub acknowledged, how far
    /// each puller got, and the ops held.
    ///
    /// ```ignore
    /// KernwayApp::builder().dev_panel("sync", "Edge sync", sync.dev_panel())
    /// ```
    pub fn dev_panel(&self) -> impl Fn(Request) -> Pin<Box<dyn Future<Output = Response>>> + Send + Sync + 'static {
        let log = self.clone();
        move |_req: Request| {
            let log = log.clone();
            Box::pin(async move {
                let body = log.dev_body().await.unwrap_or_else(|e| format!("<p>Cannot read: {}</p>", kernway_core::dev_page::escape(&e.to_string())));
                kernway_core::dev_page::page(&format!("Edge sync · {}", log.node()), &body)
            })
        }
    }

    async fn dev_body(&self) -> Result<String, OrmError> {
        use kernway_core::dev_page::escape;
        let db = self.db().await?;
        let s = self.sql();
        let cell = |v: Option<&Value>| match v {
            Some(Value::Null) | None => String::new(),
            Some(v) => escape(&v.as_str().map_or_else(|| int(Some(v)).map_or_else(|| format!("{v:?}"), |n| n.to_string()), str::to_string)),
        };
        let table = |title: &str, heads: &[&str], rows: &[Vec<Value>]| {
            let mut out = format!("<h2>{}</h2>", escape(title));
            if rows.is_empty() {
                out.push_str("<p>None.</p>");
                return out;
            }
            out.push_str("<table><tr>");
            for h in heads {
                out.push_str(&format!("<th>{}</th>", escape(h)));
            }
            out.push_str("</tr>");
            for row in rows {
                out.push_str("<tr>");
                for i in 0..heads.len() {
                    out.push_str(&format!("<td>{}</td>", cell(row.get(i))));
                }
                out.push_str("</tr>");
            }
            out.push_str("</table>");
            out
        };
        let mut body = String::new();
        body.push_str(&table("Writers", &["Scope", "Epoch", "Writer"], &db.query(&s.all_writers(), &[]).await?.rows));
        body.push_str(&table("Held, per origin", &["Origin", "Highest seq"], &db.query(&s.all_applied(), &[]).await?.rows));
        body.push_str(&table("Ops kept, per origin", &["Origin", "Ops", "Lowest seq", "Highest seq"], &db.query(&s.ops_per_origin(), &[]).await?.rows));
        body.push_str(&table("Hubs this node pushes to", &["Hub", "Acknowledged up to"], &db.query(&s.all_peers(), &[]).await?.rows));
        body.push_str(&table("Nodes pulling from this one", &["Node", "Scopes", "Last change (ms)"], &db.query(&s.all_pullers_seen(), &[]).await?.rows));
        body.push_str(&table("How far each puller holds", &["Node", "Origin", "Seq"], &db.query(&s.all_pulled(), &[]).await?.rows));
        Ok(body)
    }

    /// Stop waiting for `node` before pruning: for a node retired for good. If it
    /// pulls again it is counted again, from where it then is.
    pub async fn forget_puller(&self, node: &str) -> Result<(), OrmError> {
        let db = self.db().await?;
        let s = self.sql();
        db.execute_with(&s.forget_pulled(), &[Param::from(node)]).await?;
        db.execute_with(&s.forget_puller(), &[Param::from(node)]).await?;
        self.inner.pulls.lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(node);
        Ok(())
    }

    async fn ops_for(&self, pull: &PullRequest) -> Result<PullResponse, OrmError> {
        let db = self.db().await?;
        let s = self.sql();
        let (sql, params) = s.pull(&pull.node, &pull.scopes, &pull.after, pull.limit.clamp(1, 5_000));
        let rows = db.query(&sql, &params).await?;
        let mut ops = Vec::with_capacity(rows.rows.len());
        for row in &rows.rows {
            ops.push(s.read_op(row)?);
        }
        let mut writers = BTreeMap::new();
        for scope in &pull.scopes {
            if let Some(w) = self.writer(scope).await? {
                writers.insert(scope.clone(), w);
            }
        }
        Ok(PullResponse { ops, writers })
    }

    /// Keep this node in step with the hub at `url` (the prefix its `push` and
    /// `pull` endpoints live under) for `scopes`.
    #[must_use]
    pub fn peer(&self, url: &str, scopes: &[&str]) -> Peer<C> {
        Peer {
            log: self.clone(),
            url: url.trim_end_matches('/').to_string(),
            scopes: scopes.iter().map(|s| (*s).to_string()).collect(),
            token: self.inner.token.clone(),
            every: Duration::from_secs(1),
            batch: 500,
        }
    }
}

/// An edge's link to its hub: pushes this node's ops up, pulls the others' down
/// ([`SyncLog::peer`]). Run it with [`run`](Self::run), or step it with
/// [`sync_once`](Self::sync_once).
pub struct Peer<C: SqlConnect> {
    log: SyncLog<C>,
    url: String,
    scopes: Vec<String>,
    token: Option<String>,
    every: Duration,
    batch: u64,
}

impl<C: SqlConnect> Clone for Peer<C> {
    fn clone(&self) -> Self {
        Self {
            log: self.log.clone(),
            url: self.url.clone(),
            scopes: self.scopes.clone(),
            token: self.token.clone(),
            every: self.every,
            batch: self.batch,
        }
    }
}

/// What one [`Peer::sync_once`] did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Round {
    /// This node's ops the hub took.
    pub pushed: usize,
    /// Ops from the hub applied here.
    pub pulled: usize,
}

impl<C: SqlConnect + 'static> Peer<C> {
    /// The bearer token to send (default: the log's [`token`](SyncLog::token)).
    #[must_use]
    pub fn token(mut self, token: &str) -> Self {
        self.token = Some(token.to_string());
        self
    }

    /// How often to sync when nothing wakes it (default 1 s).
    #[must_use]
    pub fn every(mut self, d: Duration) -> Self {
        self.every = d.max(Duration::from_millis(10));
        self
    }

    /// Most ops per request (default 500).
    #[must_use]
    pub fn batch(mut self, n: u64) -> Self {
        self.batch = n.clamp(1, 5_000);
        self
    }

    async fn post<T: Serialize, R: DeserializeOwned>(&self, client: &kernway_http_client::HttpClient, path: &str, body: &T) -> Result<R, String> {
        let url = kernway_http_client::Url::parse(&format!("{}/{path}", self.url)).map_err(|e| e.to_string())?;
        let json = serde_json::to_vec(body).map_err(|e| e.to_string())?;
        let mut req = kernway_http_client::Request::new(kernway_http_client::Method::Post, url).body("application/json", json);
        if let Some(t) = &self.token {
            req = req.bearer_auth(t);
        }
        let resp = client.send(req).await.map_err(|e| e.to_string())?;
        if !resp.is_success() {
            return Err(format!("{path}: {} {}", resp.status, resp.text()));
        }
        serde_json::from_slice(&resp.body).map_err(|e| format!("{path}: {e}"))
    }

    /// Push what the hub lacks, then pull what this node lacks — once.
    pub async fn sync_once(&self) -> Result<Round, String> {
        let result = self.round().await;
        if let Some(m) = &self.log.inner.metrics {
            let peer = self.url.as_str();
            match &result {
                Ok(round) => {
                    m.rounds.with(&[peer, "ok"]).inc();
                    m.ops.with(&[peer, "pushed"]).add(round.pushed as u64);
                    m.ops.with(&[peer, "pulled"]).add(round.pulled as u64);
                }
                Err(_) => m.rounds.with(&[peer, "error"]).inc(),
            }
            if let Ok(unacked) = self.unacked().await {
                m.unacked.with(&[peer]).set(unacked);
            }
        }
        result
    }

    /// This node's ops the hub has not acknowledged.
    async fn unacked(&self) -> Result<i64, OrmError> {
        let log = &self.log;
        let db = log.db().await?;
        let s = log.sql();
        let acked = int(db.query(&s.acked(), &[Param::from(self.url.as_str())]).await?.rows.first().map(|r| &r[0])).unwrap_or(0);
        let own = int(db.query(&s.applied_of(), &[Param::from(log.node())]).await?.rows.first().map(|r| &r[0])).unwrap_or(0);
        Ok((own - acked).max(0))
    }

    async fn round(&self) -> Result<Round, String> {
        let mut round = Round::default();
        let log = &self.log;
        let node = log.node().to_string();
        let db = log.db().await.map_err(|e| e.to_string())?;
        let s = log.sql();
        let client = kernway_http_client::HttpClient::new();

        // Up: this node's ops after what the hub acknowledged.
        loop {
            let acked = int(db.query(&s.acked(), &[Param::from(self.url.as_str())]).await.map_err(|e| e.to_string())?.rows.first().map(|r| &r[0])).unwrap_or(0);
            let rows = db.query(&s.own_ops(self.batch), &[Param::from(node.as_str()), Param::from(acked)]).await.map_err(|e| e.to_string())?;
            if rows.rows.is_empty() {
                break;
            }
            let ops: Vec<WireOp> = rows.rows.iter().map(|r| s.read_op(r)).collect::<Result<_, _>>().map_err(|e| e.to_string())?;
            let sent = ops.len();
            let last = ops.last().map_or(acked, |o| o.seq);
            let answer: PushResponse = self.post(&client, "push", &PushRequest { from: node.clone(), ops }).await?;
            for (scope, w) in &answer.writers {
                log.adopt(scope, w).await.map_err(|e| e.to_string())?;
            }
            // The hub says how far it holds us — less than sent if it stopped, or
            // (a hub restored from backup) less than before: resend from there.
            db.execute_with(&s.set_acked(), &[Param::from(answer.applied), Param::from(self.url.as_str())]).await.map_err(|e| e.to_string())?;
            if db.execute_with(&s.insert_acked(), &[Param::from(self.url.as_str()), Param::from(answer.applied), Param::from(self.url.as_str())]).await.is_err() {
                // raced with another writer of the row: the update above stands
            }
            round.pushed += usize::try_from(answer.applied.max(acked) - acked).unwrap_or(0).min(sent);
            if let Some(why) = answer.stopped {
                return Err(format!("the hub stopped: {why}"));
            }
            if answer.applied < last || sent < usize::try_from(self.batch).unwrap_or(usize::MAX) {
                break;
            }
        }

        // Down: the others' ops after what this node holds.
        loop {
            let after = log.applied().await.map_err(|e| e.to_string())?;
            let answer: PullResponse = self.post(&client, "pull", &PullRequest { node: node.clone(), scopes: self.scopes.clone(), after, limit: self.batch }).await?;
            for (scope, w) in &answer.writers {
                log.adopt(scope, w).await.map_err(|e| e.to_string())?;
            }
            let got = answer.ops.len();
            let mut progressed = false;
            for op in &answer.ops {
                match log.ingest(op).await.map_err(|e| e.to_string())? {
                    Ingested::Applied | Ingested::Rejected => {
                        round.pulled += 1;
                        progressed = true;
                    }
                    Ingested::Duplicate | Ingested::Gap { .. } => {}
                }
            }
            if !progressed || got < usize::try_from(self.batch).unwrap_or(usize::MAX) {
                break;
            }
        }
        Ok(round)
    }

    /// Sync until `shutdown` fires: after every [`record`](SyncLog::record) on this
    /// node, and every [`every`](Self::every) for the hub's news; backing off up to
    /// 30 s while the hub cannot be reached.
    ///
    /// # Panics
    /// If another `run` of this log is already running in this process.
    pub async fn run(self, shutdown: Shutdown) {
        let mut inbox = self.log.inner.inbox.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take().expect("one Peer::run per sync log");
        let mut failures = 0u32;
        // A kick comes from `record`, inside a transaction that has not committed
        // yet: after one, look again shortly if the first look found nothing.
        let mut recheck = false;
        loop {
            if shutdown.is_triggered() {
                break;
            }
            let wait = match self.sync_once().await {
                Ok(round) => {
                    failures = 0;
                    if std::mem::take(&mut recheck) && round.pushed == 0 {
                        Duration::from_millis(250).min(self.every)
                    } else {
                        self.every
                    }
                }
                Err(e) => {
                    failures += 1;
                    let wait = (self.every * 2u32.saturating_pow(failures.min(5))).min(Duration::from_secs(30));
                    kernway_log::warn!(target: "kernway_sync", "sync with {} failed ({failures}), retry in {wait:?}: {e}", self.url);
                    wait
                }
            };
            match rt_core::until_shutdown(&shutdown, rt_core::timeout(wait, inbox.recv())).await {
                None => break,
                Some(Ok(_)) => {
                    // Kicked: let the recording transaction commit, and gather a burst.
                    recheck = true;
                    if rt_core::until_shutdown(&shutdown, rt_core::sleep(Duration::from_millis(25))).await.is_none() {
                        break;
                    }
                }
                Some(Err(_)) => {}
            }
        }
        *self.log.inner.inbox.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(inbox);
    }
}

fn json<T: Serialize>(body: &T) -> Response {
    Response::new(StatusCode::OK).content_type("application/json").body(serde_json::to_vec(body).unwrap_or_default())
}

fn error(status: StatusCode, detail: &str) -> Response {
    let body = serde_json::json!({ "status": status.0, "detail": detail });
    Response::new(status).content_type("application/problem+json").body(body.to_string().into_bytes())
}

fn read_writer(rows: &[Vec<Value>]) -> Option<Writer> {
    let row = rows.first()?;
    Some(Writer { epoch: int(Some(&row[0]))?, writer: row[1].as_str()?.to_string() })
}

fn int(v: Option<&Value>) -> Option<i64> {
    let v = v?;
    v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok()))
}

fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0)
}

/// The statements, in one dialect.
struct Sql {
    d: &'static dyn kernway_orm_core::dialect::SqlDialect,
    ops: String,
    applied: String,
    epoch: String,
    peer: String,
    puller: String,
    pulled: String,
    prefix: String,
}

impl Sql {
    fn new(d: &'static dyn kernway_orm_core::dialect::SqlDialect, prefix: &str) -> Self {
        let t = |suffix: &str| d.quote_identifier(&format!("{prefix}_{suffix}"));
        Self {
            d,
            ops: t("ops"),
            applied: t("applied"),
            epoch: t("epoch"),
            peer: t("peer"),
            puller: t("puller"),
            pulled: t("pulled"),
            prefix: prefix.to_string(),
        }
    }

    fn q(&self, n: &str) -> String {
        self.d.quote_identifier(n)
    }

    fn p(&self, i: usize) -> String {
        self.d.placeholder(i)
    }

    fn dual(&self) -> &'static str {
        if matches!(self.d.name(), "mysql" | "oracle") {
            " FROM DUAL"
        } else {
            ""
        }
    }

    fn create_tables(&self) -> Vec<String> {
        let col = |name: &'static str, col_type, nullable, primary_key, unique, auto| ColumnDef { name, field: name, col_type, nullable, primary_key, unique, auto };
        let t = |s: &str| format!("{}_{s}", self.prefix);
        vec![
            self.d.create_table_sql(
                &t("ops"),
                &[
                    col("id", ColumnType::BigInt, false, true, false, true),
                    col("op_key", ColumnType::Text, false, false, true, false),
                    col("origin", ColumnType::Text, false, false, false, false),
                    col("seq", ColumnType::BigInt, false, false, false, false),
                    col("scope", ColumnType::Text, false, false, false, false),
                    col("epoch", ColumnType::BigInt, false, false, false, false),
                    col("kind", ColumnType::Text, false, false, false, false),
                    col("payload", ColumnType::Text, false, false, false, false),
                    col("at", ColumnType::BigInt, false, false, false, false),
                    col("rejected", ColumnType::BigInt, false, false, false, false),
                ],
            ),
            self.d.create_table_sql(
                &t("applied"),
                &[col("origin", ColumnType::Text, false, true, false, false), col("seq", ColumnType::BigInt, false, false, false, false)],
            ),
            self.d.create_table_sql(
                &t("epoch"),
                &[
                    col("scope", ColumnType::Text, false, true, false, false),
                    col("epoch", ColumnType::BigInt, false, false, false, false),
                    col("writer", ColumnType::Text, false, false, false, false),
                ],
            ),
            self.d.create_table_sql(
                &t("peer"),
                &[col("peer", ColumnType::Text, false, true, false, false), col("acked", ColumnType::BigInt, false, false, false, false)],
            ),
            self.d.create_table_sql(
                &t("puller"),
                &[
                    col("node", ColumnType::Text, false, true, false, false),
                    col("scopes", ColumnType::Text, false, false, false, false),
                    col("seen", ColumnType::BigInt, false, false, false, false),
                ],
            ),
            self.d.create_table_sql(
                &t("pulled"),
                &[
                    col("node", ColumnType::Text, false, true, false, false),
                    col("origin", ColumnType::Text, false, true, false, false),
                    col("seq", ColumnType::BigInt, false, false, false, false),
                ],
            ),
        ]
    }

    /// `origin`, `origin`.
    fn insert_origin(&self) -> String {
        format!(
            "INSERT INTO {a} ({o}, {s}) SELECT {}, 0{} WHERE NOT EXISTS (SELECT 1 FROM {a} WHERE {o} = {})",
            self.p(1),
            self.dual(),
            self.p(2),
            a = self.applied,
            o = self.q("origin"),
            s = self.q("seq"),
        )
    }

    /// `origin`.
    fn bump(&self) -> String {
        format!("UPDATE {a} SET {s} = {s} + 1 WHERE {o} = {}", self.p(1), a = self.applied, s = self.q("seq"), o = self.q("origin"))
    }

    /// `seq`, `origin`, `expected previous seq`.
    fn advance(&self) -> String {
        format!(
            "UPDATE {a} SET {s} = {} WHERE {o} = {} AND {s} = {}",
            self.p(1),
            self.p(2),
            self.p(3),
            a = self.applied,
            s = self.q("seq"),
            o = self.q("origin")
        )
    }

    /// `origin`.
    fn applied_of(&self) -> String {
        format!("SELECT {} FROM {} WHERE {} = {}", self.q("seq"), self.applied, self.q("origin"), self.p(1))
    }

    fn all_applied(&self) -> String {
        format!("SELECT {}, {} FROM {}", self.q("origin"), self.q("seq"), self.applied)
    }

    /// `scope`.
    fn writer(&self) -> String {
        format!("SELECT {}, {} FROM {} WHERE {} = {}", self.q("epoch"), self.q("writer"), self.epoch, self.q("scope"), self.p(1))
    }

    /// `epoch`, `writer`, `scope`, `old epoch`.
    fn bump_writer(&self) -> String {
        format!(
            "UPDATE {} SET {e} = {}, {} = {} WHERE {} = {} AND {e} = {}",
            self.epoch,
            self.p(1),
            self.q("writer"),
            self.p(2),
            self.q("scope"),
            self.p(3),
            self.p(4),
            e = self.q("epoch")
        )
    }

    /// `scope`, `epoch`, `writer`, `scope`.
    fn insert_writer(&self) -> String {
        format!(
            "INSERT INTO {t} ({sc}, {}, {}) SELECT {}, {}, {}{} WHERE NOT EXISTS (SELECT 1 FROM {t} WHERE {sc} = {})",
            self.q("epoch"),
            self.q("writer"),
            self.p(1),
            self.p(2),
            self.p(3),
            self.dual(),
            self.p(4),
            t = self.epoch,
            sc = self.q("scope"),
        )
    }

    const OP_COLS: [&'static str; 9] = ["op_key", "origin", "seq", "scope", "epoch", "kind", "payload", "at", "rejected"];

    fn insert_op(&self) -> String {
        let cols: Vec<String> = Self::OP_COLS.iter().map(|c| self.q(c)).collect();
        let vals: Vec<String> = (1..=Self::OP_COLS.len()).map(|i| self.p(i)).collect();
        format!("INSERT INTO {} ({}) VALUES ({})", self.ops, cols.join(", "), vals.join(", "))
    }

    fn op_params(&self, op: &WireOp, rejected: bool) -> Vec<Param> {
        vec![
            Param::from(format!("{}#{}", op.origin, op.seq)),
            Param::from(op.origin.as_str()),
            Param::from(op.seq),
            Param::from(op.scope.as_str()),
            Param::from(op.epoch),
            Param::from(op.kind.as_str()),
            Param::from(op.payload.as_str()),
            Param::from(op.at),
            Param::from(i64::from(rejected)),
        ]
    }

    fn select_op_cols(&self) -> String {
        ["origin", "seq", "scope", "epoch", "kind", "payload", "at"].iter().map(|c| self.q(c)).collect::<Vec<_>>().join(", ")
    }

    fn read_op(&self, row: &[Value]) -> Result<WireOp, OrmError> {
        let bad = || OrmError::Query(format!("{} has an unexpected shape", self.ops));
        Ok(WireOp {
            origin: row[0].as_str().ok_or_else(bad)?.to_string(),
            seq: int(Some(&row[1])).ok_or_else(bad)?,
            scope: row[2].as_str().ok_or_else(bad)?.to_string(),
            epoch: int(Some(&row[3])).ok_or_else(bad)?,
            kind: row[4].as_str().ok_or_else(bad)?.to_string(),
            payload: row[5].as_str().ok_or_else(bad)?.to_string(),
            at: int(Some(&row[6])).ok_or_else(bad)?,
        })
    }

    /// `origin`, `after`.
    fn own_ops(&self, limit: u64) -> String {
        format!(
            "SELECT {} FROM {} WHERE {} = {} AND {s} > {} ORDER BY {s}{}",
            self.select_op_cols(),
            self.ops,
            self.q("origin"),
            self.p(1),
            self.p(2),
            self.d.limit_offset(Some(limit), 0),
            s = self.q("seq"),
        )
    }

    /// The ops of `scopes` not from `node` and past `after` for their origin.
    fn pull(&self, node: &str, scopes: &[String], after: &BTreeMap<String, i64>, limit: u64) -> (String, Vec<Param>) {
        let mut params = vec![Param::from(node)];
        let mut n = 1;
        let mut next = |params: &mut Vec<Param>, v: Param| {
            n += 1;
            params.push(v);
            self.p(n)
        };
        let scope_list: Vec<String> = scopes.iter().map(|s| next(&mut params, Param::from(s.as_str()))).collect();
        let (o, s) = (self.q("origin"), self.q("seq"));
        let mut known = Vec::new();
        let mut past = Vec::new();
        for (origin, seq) in after {
            let po = next(&mut params, Param::from(origin.as_str()));
            let ps = next(&mut params, Param::from(*seq));
            past.push(format!("({o} = {po} AND {s} > {ps})"));
            known.push(origin.as_str());
        }
        let unknown = if known.is_empty() {
            "1 = 1".to_string()
        } else {
            let list: Vec<String> = known.iter().map(|k| next(&mut params, Param::from(*k))).collect();
            format!("{o} NOT IN ({})", list.join(", "))
        };
        past.push(format!("({unknown})"));
        let sql = format!(
            "SELECT {} FROM {} WHERE {o} <> {} AND {} IN ({}) AND ({}) ORDER BY {o}, {s}{}",
            self.select_op_cols(),
            self.ops,
            self.p(1),
            self.q("scope"),
            scope_list.join(", "),
            past.join(" OR "),
            self.d.limit_offset(Some(limit), 0)
        );
        (sql, params)
    }

    /// `peer`.
    fn acked(&self) -> String {
        format!("SELECT {} FROM {} WHERE {} = {}", self.q("acked"), self.peer, self.q("peer"), self.p(1))
    }

    /// `acked`, `peer`.
    fn set_acked(&self) -> String {
        format!("UPDATE {} SET {} = {} WHERE {} = {}", self.peer, self.q("acked"), self.p(1), self.q("peer"), self.p(2))
    }

    /// `peer`, `acked`, `peer`.
    fn insert_acked(&self) -> String {
        format!(
            "INSERT INTO {t} ({pe}, {}) SELECT {}, {}{} WHERE NOT EXISTS (SELECT 1 FROM {t} WHERE {pe} = {})",
            self.q("acked"),
            self.p(1),
            self.p(2),
            self.dual(),
            self.p(3),
            t = self.peer,
            pe = self.q("peer"),
        )
    }

    fn all_writers(&self) -> String {
        format!("SELECT {}, {}, {} FROM {} ORDER BY {}", self.q("scope"), self.q("epoch"), self.q("writer"), self.epoch, self.q("scope"))
    }

    fn all_peers(&self) -> String {
        format!("SELECT {}, {} FROM {}", self.q("peer"), self.q("acked"), self.peer)
    }

    fn all_pullers_seen(&self) -> String {
        format!("SELECT {}, {}, {} FROM {}", self.q("node"), self.q("scopes"), self.q("seen"), self.puller)
    }

    fn ops_per_origin(&self) -> String {
        let (o, s) = (self.q("origin"), self.q("seq"));
        format!("SELECT {o}, COUNT(*), MIN({s}), MAX({s}) FROM {} GROUP BY {o} ORDER BY {o}", self.ops)
    }

    fn all_acked(&self) -> String {
        format!("SELECT {} FROM {}", self.q("acked"), self.peer)
    }

    /// `scopes`, `seen`, `node`.
    fn set_puller(&self) -> String {
        format!("UPDATE {} SET {} = {}, {} = {} WHERE {} = {}", self.puller, self.q("scopes"), self.p(1), self.q("seen"), self.p(2), self.q("node"), self.p(3))
    }

    /// `node`, `scopes`, `seen`, `node`.
    fn insert_puller(&self) -> String {
        format!(
            "INSERT INTO {t} ({n}, {}, {}) SELECT {}, {}, {}{} WHERE NOT EXISTS (SELECT 1 FROM {t} WHERE {n} = {})",
            self.q("scopes"),
            self.q("seen"),
            self.p(1),
            self.p(2),
            self.p(3),
            self.dual(),
            self.p(4),
            t = self.puller,
            n = self.q("node"),
        )
    }

    /// `seq`, `node`, `origin`.
    fn set_pulled(&self) -> String {
        format!("UPDATE {} SET {} = {} WHERE {} = {} AND {} = {}", self.pulled, self.q("seq"), self.p(1), self.q("node"), self.p(2), self.q("origin"), self.p(3))
    }

    /// `node`, `origin`, `seq`, `node`, `origin`.
    fn insert_pulled(&self) -> String {
        format!(
            "INSERT INTO {t} ({n}, {o}, {}) SELECT {}, {}, {}{} WHERE NOT EXISTS (SELECT 1 FROM {t} WHERE {n} = {} AND {o} = {})",
            self.q("seq"),
            self.p(1),
            self.p(2),
            self.p(3),
            self.dual(),
            self.p(4),
            self.p(5),
            t = self.pulled,
            n = self.q("node"),
            o = self.q("origin"),
        )
    }

    fn all_pullers(&self) -> String {
        format!("SELECT {}, {} FROM {}", self.q("node"), self.q("scopes"), self.puller)
    }

    fn all_pulled(&self) -> String {
        format!("SELECT {}, {}, {} FROM {}", self.q("node"), self.q("origin"), self.q("seq"), self.pulled)
    }

    fn op_groups(&self) -> String {
        let (o, sc) = (self.q("origin"), self.q("scope"));
        format!("SELECT {o}, {sc} FROM {} GROUP BY {o}, {sc}", self.ops)
    }

    /// `origin`, `scope`, `up to seq`, `written before`.
    fn delete_ops(&self) -> String {
        format!(
            "DELETE FROM {} WHERE {} = {} AND {} = {} AND {} <= {} AND {} < {}",
            self.ops,
            self.q("origin"),
            self.p(1),
            self.q("scope"),
            self.p(2),
            self.q("seq"),
            self.p(3),
            self.q("at"),
            self.p(4)
        )
    }

    /// `node`.
    fn forget_pulled(&self) -> String {
        format!("DELETE FROM {} WHERE {} = {}", self.pulled, self.q("node"), self.p(1))
    }

    /// `node`.
    fn forget_puller(&self) -> String {
        format!("DELETE FROM {} WHERE {} = {}", self.puller, self.q("node"), self.p(1))
    }
}
