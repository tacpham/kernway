//! [`SchemaSync`] — bring a database to its schema file (KEP-0009).

use std::fmt;
use std::future::Future;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use kernway_orm_core::error::OrmError;

use super::diff::{diff, Change, Safety};
use super::model::{rename_hints, SchemaModel};
use crate::{Param, SqlConn, SqlConnect};

/// The tables Kernway itself keeps in a managed database; never diffed.
pub const OWN_TABLES: [&str; 2] = ["kw_schema_history", "kw_schema_lock"];

/// What a backend provides for declarative schema management. Implemented by each
/// SQL driver's connection; proven by the schema conformance scenarios.
pub trait SchemaConn: SqlConn {
    /// The schema of `namespace` (a database / schema name), or of the connection's
    /// current one when `None`.
    fn introspect(&mut self, namespace: Option<&str>) -> impl Future<Output = Result<SchemaModel, OrmError>>;

    /// Create an empty scratch namespace on this server, its name starting with
    /// `prefix` (already checked by [`SchemaSync`]); returns its name. A backend
    /// whose scratch is not a named namespace (SQLite's own `main`) ignores it.
    fn create_scratch(&mut self, prefix: &str) -> impl Future<Output = Result<String, OrmError>>;

    /// Run `script` with `namespace` as the default for unqualified names, then put
    /// the connection's default back.
    fn run_in(&mut self, namespace: &str, script: &str) -> impl Future<Output = Result<(), OrmError>>;

    /// Drop a scratch namespace made by [`create_scratch`](Self::create_scratch).
    fn drop_scratch(&mut self, namespace: &str) -> impl Future<Output = Result<(), OrmError>>;

    /// Take the database-wide schema lock, waiting up to `timeout`; `false` on timeout.
    /// Held by this connection's session until released or the connection closes.
    fn acquire_schema_lock(&mut self, timeout: Duration) -> impl Future<Output = Result<bool, OrmError>>;

    /// Release the lock taken by [`acquire_schema_lock`](Self::acquire_schema_lock).
    fn release_schema_lock(&mut self) -> impl Future<Output = Result<(), OrmError>>;

    /// The statements that apply `change`, in order. `desired` and `actual` are the
    /// whole schemas the change was diffed from, for engines that must rebuild a table
    /// to alter it.
    fn render(change: &Change, desired: &SchemaModel, actual: &SchemaModel) -> Vec<String>
    where
        Self: Sized;

    /// The statements for a whole plan, in order. Defaults to [`render`](Self::render)
    /// per change; an engine that applies several changes to one table at once (SQLite's
    /// table rebuild) overrides it to group them.
    fn render_all(changes: &[Change], desired: &SchemaModel, actual: &SchemaModel) -> Vec<String>
    where
        Self: Sized,
    {
        changes.iter().flat_map(|c| Self::render(c, desired, actual)).collect()
    }

    /// Session settings to run on the work connection *before* the apply transaction
    /// begins, for a plan of `changes` (SQLite switches `foreign_keys` off for a table
    /// rebuild — the pragma is a no-op inside a transaction). Default: none. The work
    /// connection is the runner's own and is closed after the run.
    fn before_transaction(changes: &[Change], desired: &SchemaModel, actual: &SchemaModel) -> Vec<String>
    where
        Self: Sized,
    {
        let _ = (changes, desired, actual);
        Vec::new()
    }

    /// Whether DDL runs inside a transaction (rolled back as a whole on failure).
    fn transactional_ddl() -> bool
    where
        Self: Sized;

    /// `CREATE TABLE IF NOT EXISTS kw_schema_history (…)` in this dialect.
    fn history_ddl() -> &'static str
    where
        Self: Sized;
}

/// The desired schema, resolved by the database itself (see [`SchemaSync::prepare`]).
#[derive(Debug, Clone)]
pub struct Desired {
    model: SchemaModel,
}

impl Desired {
    /// The resolved model.
    #[must_use]
    pub fn model(&self) -> &SchemaModel {
        &self.model
    }
}

/// What a sync would do to one database.
#[derive(Debug, Clone, Default)]
pub struct Plan {
    /// Changes that will run: safe ones, plus held ones the operator allowed.
    pub apply: Vec<Change>,
    /// Changes held back, with why.
    pub held: Vec<(Change, &'static str)>,
    /// The SQL `apply` runs, in order.
    pub statements: Vec<String>,
}

impl Plan {
    /// Whether the database already matches (nothing to apply, nothing held).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.apply.is_empty() && self.held.is_empty()
    }
}

impl fmt::Display for Plan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_empty() {
            return f.write_str("schema up to date");
        }
        for s in &self.statements {
            writeln!(f, "{s};")?;
        }
        for (change, why) in &self.held {
            writeln!(f, "-- held back: {change} ({why}); allow with kernway.schema.allow-destructive = {}", change.key())?;
        }
        Ok(())
    }
}

/// What [`SchemaSync::apply`] did.
#[derive(Debug, Clone, Default)]
pub struct Report {
    /// Changes applied.
    pub applied: Vec<Change>,
    /// Changes held back, with why — logged, never fatal.
    pub held: Vec<(Change, &'static str)>,
}

/// Brings databases to one schema file ([KEP-0009]).
///
/// ```rust,ignore
/// static SHOP: &str = include_str!("../db/schema.sql");
/// let sync = SchemaSync::new(SHOP).allow(config_list("kernway.schema.allow-destructive"));
/// let desired = sync.prepare(&scratch_connect).await?;          // once
/// for tenant in tenants {
///     let report = sync.apply(&desired, &tenant.connect()).await?;
///     for (change, why) in &report.held { log::warn!("{}: held back {change}: {why}", tenant.slug); }
/// }
/// ```
///
/// [KEP-0009]: https://github.com/tacpham/kernway/blob/main/docs/kep/0009-declarative-schema.md
#[derive(Debug, Clone)]
pub struct SchemaSync {
    sql: String,
    allow: Vec<String>,
    ignore: Vec<String>,
    lock_timeout: Duration,
    scratch_prefix: String,
}

/// The scratch namespace's name prefix unless [`SchemaSync::scratch_prefix`] says otherwise.
pub const DEFAULT_SCRATCH_PREFIX: &str = "_kw_scratch_";

/// The longest prefix: 16 hex digits follow, and PostgreSQL names stop at 63 bytes
/// (MySQL's at 64).
const MAX_SCRATCH_PREFIX: usize = 63 - 16;

impl SchemaSync {
    /// A sync for the schema file `sql` (`CREATE TABLE` / `CREATE INDEX`, in the
    /// database's dialect).
    #[must_use]
    pub fn new(sql: impl Into<String>) -> Self {
        Self {
            sql: sql.into(),
            allow: Vec::new(),
            ignore: Vec::new(),
            lock_timeout: Duration::from_secs(60),
            scratch_prefix: DEFAULT_SCRATCH_PREFIX.to_string(),
        }
    }

    /// Allow these held-back changes by key (`drop-column:staff.legacy`, …).
    #[must_use]
    pub fn allow<I, S>(mut self, keys: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.allow.extend(keys.into_iter().map(Into::into));
        self
    }

    /// Tables in the database the schema file does not own (left alone, never
    /// reported as drops).
    #[must_use]
    pub fn ignore_tables<I, S>(mut self, tables: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.ignore.extend(tables.into_iter().map(Into::into));
        self
    }

    /// How long to wait for another instance's sync of the same database.
    #[must_use]
    pub fn lock_timeout(mut self, timeout: Duration) -> Self {
        self.lock_timeout = timeout;
        self
    }

    /// Name the scratch namespace [`prepare`](Self::prepare) creates
    /// `<prefix><16 hex digits>` (default [`DEFAULT_SCRATCH_PREFIX`]).
    ///
    /// For a database user granted rights by name pattern: MySQL checks
    /// `REFERENCES` on a scratch database too, so a user with
    /// `ALL ON `app\_%`.*` resolves a schema with foreign keys only in a scratch
    /// named `app_…`. Letters, digits and `_` only, at most 47 characters;
    /// anything else fails [`prepare`](Self::prepare). Conventionally read from
    /// `kernway.schema.scratch-prefix`. SQLite resolves in an in-memory `main`
    /// and ignores it.
    #[must_use]
    pub fn scratch_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.scratch_prefix = prefix.into();
        self
    }

    /// Resolve the desired schema: run the file in a scratch namespace on the
    /// server behind `connect`, read it back with the same catalog queries used on
    /// real databases, drop the scratch. A syntax error in the file surfaces here.
    pub async fn prepare<C>(&self, connect: &C) -> Result<Desired, OrmError>
    where
        C: SqlConnect,
        C::Sql: SchemaConn,
    {
        let prefix = &self.scratch_prefix;
        if prefix.is_empty()
            || prefix.len() > MAX_SCRATCH_PREFIX
            || !prefix.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        {
            return Err(OrmError::Query(format!(
                "scratch prefix `{prefix}`: use 1 to {MAX_SCRATCH_PREFIX} letters, digits or `_`"
            )));
        }
        let mut conn = connect.connect().await?;
        let scratch = conn.create_scratch(prefix).await?;
        let resolved = async {
            conn.run_in(&scratch, &self.sql).await?;
            conn.introspect(Some(&scratch)).await
        }
        .await;
        let dropped = conn.drop_scratch(&scratch).await;
        let mut model = resolved?;
        dropped?;
        for (table, column, old) in rename_hints(&self.sql) {
            if let Some(col) = model.tables.get_mut(&table).and_then(|t| t.columns.iter_mut().find(|c| c.name == column)) {
                col.renamed_from = Some(old);
            }
        }
        Ok(Desired { model })
    }

    /// What [`apply`](Self::apply) would do to the database behind `connect`,
    /// changing nothing.
    pub async fn plan<C>(&self, desired: &Desired, connect: &C) -> Result<Plan, OrmError>
    where
        C: SqlConnect,
        C::Sql: SchemaConn,
    {
        let mut conn = connect.connect().await?;
        let actual = conn.introspect(None).await?;
        Ok(self.plan_against::<C::Sql>(desired, &actual))
    }

    fn plan_against<S: SchemaConn>(&self, desired: &Desired, actual: &SchemaModel) -> Plan {
        let mut ignore: Vec<&str> = OWN_TABLES.to_vec();
        ignore.extend(self.ignore.iter().map(String::as_str));
        let mut plan = Plan::default();
        for change in diff(&desired.model, actual, &ignore) {
            match change.safety() {
                Safety::Held(why) if !self.allow.iter().any(|k| *k == change.key()) => plan.held.push((change, why)),
                _ => plan.apply.push(change),
            }
        }
        plan.statements = S::render_all(&plan.apply, &desired.model, actual);
        plan
    }

    /// Bring the database behind `connect` to the desired schema: take the schema
    /// lock (on its own connection, so DDL that commits implicitly cannot release
    /// it), diff under the lock, apply the safe changes and the allowed held ones,
    /// record them in `kw_schema_history`, release. Held-back changes are reported,
    /// never fatal. A failure stops the run; on databases without transactional DDL
    /// the statements before it stay applied and the next run diffs again.
    pub async fn apply<C>(&self, desired: &Desired, connect: &C) -> Result<Report, OrmError>
    where
        C: SqlConnect,
        C::Sql: SchemaConn,
    {
        let mut lock = connect.connect().await?;
        if !lock.acquire_schema_lock(self.lock_timeout).await? {
            return Err(OrmError::Query(format!("schema lock not acquired within {:?} (another instance is syncing)", self.lock_timeout)));
        }
        let result = self.apply_locked::<C>(desired, connect).await;
        let released = lock.release_schema_lock().await;
        let report = result?;
        released?;
        Ok(report)
    }

    async fn apply_locked<C>(&self, desired: &Desired, connect: &C) -> Result<Report, OrmError>
    where
        C: SqlConnect,
        C::Sql: SchemaConn,
    {
        let mut work = connect.connect().await?;
        let actual = work.introspect(None).await?;
        let plan = self.plan_against::<C::Sql>(desired, &actual);
        if plan.apply.is_empty() {
            return Ok(Report { applied: Vec::new(), held: plan.held });
        }
        let started = Instant::now();
        for statement in <C::Sql as SchemaConn>::before_transaction(&plan.apply, &desired.model, &actual) {
            work.execute(&statement, &[]).await?;
        }
        let transactional = <C::Sql as SchemaConn>::transactional_ddl();
        if transactional {
            work.begin().await?;
        }
        let ran = async {
            for statement in &plan.statements {
                work.execute(statement, &[]).await.map_err(|e| match e {
                    OrmError::Query(m) => OrmError::Query(format!("{statement}: {m}")),
                    other => other,
                })?;
            }
            Ok::<(), OrmError>(())
        }
        .await;
        if let Err(e) = ran {
            if transactional {
                let _ = work.rollback().await;
            }
            return Err(e);
        }
        work.execute(<C::Sql as SchemaConn>::history_ddl(), &[]).await?;
        let summary = plan.apply.iter().map(Change::key).collect::<Vec<_>>().join(", ");
        let at = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs());
        let d = <C::Sql as SqlConn>::dialect();
        let insert = format!(
            "INSERT INTO kw_schema_history (kind, name, statements, applied_at, duration_ms) VALUES ({})",
            (1..=5).map(|i| d.placeholder(i)).collect::<Vec<_>>().join(", ")
        );
        work.execute(
            &insert,
            &[
                Param::Str("apply".into()),
                Param::Str(truncate(&summary, 200)),
                Param::Str(plan.statements.join(";\n")),
                Param::Int(i64::try_from(at).unwrap_or(i64::MAX)),
                Param::Int(i64::try_from(started.elapsed().as_millis()).unwrap_or(i64::MAX)),
            ],
        )
        .await?;
        if transactional {
            work.commit().await?;
        }
        Ok(Report { applied: plan.apply, held: plan.held })
    }
}

/// The schema of the database behind `connect` as a schema file: the
/// `CREATE TABLE` / `CREATE INDEX` statements that build it, in its dialect —
/// for adopting [`SchemaSync`] on a database built some other way ([KEP-0009]).
/// Kernway's own tables and `ignore` are left out.
///
/// The file resolves back to the same model, so a sync against the database it
/// came from plans nothing. It carries no `kw: renamed-from` hints and no
/// comments; review it before committing it.
///
/// [KEP-0009]: https://github.com/tacpham/kernway/blob/main/docs/kep/0009-declarative-schema.md
pub async fn dump<C>(connect: &C, ignore: &[&str]) -> Result<String, OrmError>
where
    C: SqlConnect,
    C::Sql: SchemaConn,
{
    let mut conn = connect.connect().await?;
    let mut actual = conn.introspect(None).await?;
    actual.tables.retain(|name, _| !OWN_TABLES.contains(&name.as_str()) && !ignore.contains(&name.as_str()));
    let empty = SchemaModel::default();
    let changes = diff(&actual, &empty, &[]);
    let statements = <C::Sql as SchemaConn>::render_all(&changes, &actual, &empty);
    Ok(statements.iter().map(|s| format!("{s};\n")).collect::<Vec<_>>().join("\n"))
}

fn truncate(s: &str, max: usize) -> String {
    match s.char_indices().nth(max) {
        Some((i, _)) => s[..i].to_string(),
        None => s.to_string(),
    }
}
