//! The fluent query builder, shared by every SQL backend. Filter values are
//! always bound parameters; placeholders are numbered when the final
//! statement is assembled, so `?`, `$n` and `:n` dialects all work.

use crate::engine::{col_list, Sql};
use crate::param::{column_for_field, filter_param, Param};
use crate::{SqlConn, SqlConnect};
use kernway_orm_core::{entity::{ColumnDef, Entity}, error::OrmError, page::Page, query::{AggregateFn, Assign, QueryBuilder}, spec::Spec, BoxFuture};
use kernway_wire::Pool;
use serde::{de::DeserializeOwned, Serialize};
use std::marker::PhantomData;
use std::rc::Rc;

/// A piece of a predicate.
#[derive(Clone)]
pub(crate) enum Frag {
    Raw(&'static str),
    Ident(&'static str),
    Param(Param),
    /// `[qual]col IN (values)`, split and/or inlined to fit the backend's
    /// limits when rendered.
    In { qual: &'static str, col: &'static str, values: Vec<Param> },
    /// ` LIKE '%text%' ESCAPE '!'` with `text` matched literally. The pattern
    /// is built when rendered, because which characters are wildcards (and
    /// so must be escaped) depends on the backend.
    Contains(String),
}

/// Render a [`Spec`] over entity `U`'s fields into fragments, each column
/// prefixed with `qual` (`""`, or a table alias such as `"t1."`). An unknown
/// field records an error in `error` and renders as `1 = 0`.
pub(crate) fn spec_frags<U: Entity>(spec: &Spec, qual: &'static str, out: &mut Vec<Frag>, error: &mut Option<OrmError>) {
    let mut cmp = |f: &str, op: &'static str, v: &str, out: &mut Vec<Frag>| {
        if qcol::<U>(f, qual, out, error) {
            out.extend([Frag::Raw(op), Frag::Param(filter_param::<U>(f, v))]);
        }
    };
    match spec {
        Spec::Eq(f, v) => cmp(f, " = ", v, out),
        Spec::Ne(f, v) => cmp(f, " <> ", v, out),
        Spec::Gt(f, v) => cmp(f, " > ", v, out),
        Spec::Lt(f, v) => cmp(f, " < ", v, out),
        Spec::Gte(f, v) => cmp(f, " >= ", v, out),
        Spec::Lte(f, v) => cmp(f, " <= ", v, out),
        Spec::Like(f, v) => {
            if qcol::<U>(f, qual, out, error) {
                out.extend([Frag::Raw(" LIKE "), Frag::Param(Param::Str(v.clone()))]);
            }
        }
        Spec::Contains(f, v) => {
            if qcol::<U>(f, qual, out, error) {
                out.push(Frag::Contains(v.clone()));
            }
        }
        Spec::In(_, vs) if vs.is_empty() => out.push(Frag::Raw("1 = 0")),
        Spec::In(f, vs) => match column_for_field::<U>(f) {
            Some(c) => out.push(Frag::In { qual, col: c.name, values: vs.iter().map(|v| filter_param::<U>(f, v)).collect() }),
            None => {
                qcol::<U>(f, qual, out, error);
            }
        },
        Spec::Between(f, lo, hi) => {
            if qcol::<U>(f, qual, out, error) {
                out.extend([
                    Frag::Raw(" BETWEEN "),
                    Frag::Param(filter_param::<U>(f, lo)),
                    Frag::Raw(" AND "),
                    Frag::Param(filter_param::<U>(f, hi)),
                ]);
            }
        }
        Spec::IsNull(f) => {
            if qcol::<U>(f, qual, out, error) {
                out.push(Frag::Raw(" IS NULL"));
            }
        }
        Spec::IsNotNull(f) => {
            if qcol::<U>(f, qual, out, error) {
                out.push(Frag::Raw(" IS NOT NULL"));
            }
        }
        Spec::And(a, b) | Spec::Or(a, b) => {
            let op = if matches!(spec, Spec::And(..)) { " AND " } else { " OR " };
            out.push(Frag::Raw("("));
            spec_frags::<U>(a, qual, out, error);
            out.push(Frag::Raw(op));
            spec_frags::<U>(b, qual, out, error);
            out.push(Frag::Raw(")"));
        }
        Spec::Not(inner) => {
            out.push(Frag::Raw("NOT ("));
            spec_frags::<U>(inner, qual, out, error);
            out.push(Frag::Raw(")"));
        }
    }
}

/// Push `qual` + the quoted column of `U`'s field `f`; an unknown field
/// records an error and pushes `1 = 0` instead (returns false).
fn qcol<U: Entity>(f: &str, qual: &'static str, out: &mut Vec<Frag>, error: &mut Option<OrmError>) -> bool {
    match column_for_field::<U>(f) {
        Some(c) => {
            if !qual.is_empty() {
                out.push(Frag::Raw(qual));
            }
            out.push(Frag::Ident(c.name));
            true
        }
        None => {
            error.get_or_insert_with(|| OrmError::Query(format!("unknown field '{f}' for entity '{}'", U::table_name())));
            out.push(Frag::Raw("1 = 0"));
            false
        }
    }
}

/// Append predicate fragments to a statement.
pub(crate) fn push_frags(q: &mut Sql, frags: &[Frag]) {
    for f in frags {
        match f {
            Frag::Raw(s) => {
                q.push(s);
            }
            Frag::Ident(n) => {
                q.ident(n);
            }
            Frag::Param(p) => {
                q.param(p.clone());
            }
            Frag::In { qual, col, values } => push_in(q, qual, col, values),
            Frag::Contains(text) => {
                let pattern = contains_pattern(text, q.dialect().like_wildcards());
                q.push(" LIKE ").param(Param::Str(pattern)).push(" ESCAPE '!'");
            }
        }
    }
}

/// `%text%` with `text` literal: the backend's wildcards and the escape char
/// `!` are escaped. `!`, because every SQL backend takes it (a backslash means
/// different things in MySQL string literals). Only real wildcards are
/// escaped: Oracle refuses an escape before any other character (ORA-01424).
fn contains_pattern(text: &str, wildcards: &[char]) -> String {
    let mut pattern = String::with_capacity(text.len() + 2);
    pattern.push('%');
    for c in text.chars() {
        if c == '!' || wildcards.contains(&c) {
            pattern.push('!');
        }
        pattern.push(c);
    }
    pattern.push('%');
    pattern
}

/// `col IN (…)` within the backend's limits: lists longer than its `IN`
/// limit become `(col IN (…) OR col IN (…))`; integer lists too long to bind
/// are written as literals (numbers formatted here, never caller text).
fn push_in(q: &mut Sql, qual: &str, col: &'static str, values: &[Param]) {
    let d = q.dialect();
    let inline = values.len() > d.max_bind_params() / 2 && values.iter().all(|v| matches!(v, Param::Int(_) | Param::UInt(_)));
    let chunks: Vec<&[Param]> = values.chunks(d.max_in_list().max(1)).collect();
    if chunks.len() > 1 {
        q.push("(");
    }
    for (k, chunk) in chunks.iter().enumerate() {
        if k > 0 {
            q.push(" OR ");
        }
        q.push(qual).ident(col).push(" IN (");
        for (i, v) in chunk.iter().enumerate() {
            if i > 0 {
                q.push(", ");
            }
            match v {
                Param::Int(n) if inline => q.push(&n.to_string()),
                Param::UInt(n) if inline => q.push(&n.to_string()),
                _ => q.param(v.clone()),
            };
        }
        q.push(")");
    }
    if chunks.len() > 1 {
        q.push(")");
    }
}

/// The query builder over a pool of `C` connections.
pub struct SqlQueryBuilder<T, C: SqlConnect> {
    pool: Rc<Pool<C>>,
    predicates: Vec<Vec<Frag>>,
    order: Vec<(&'static str, bool)>,
    limit: Option<u64>,
    offset: u64,
    error: Option<OrmError>,
    _marker: PhantomData<T>,
}

impl<T, C> SqlQueryBuilder<T, C>
where
    T: Entity + Serialize + DeserializeOwned,
    C: SqlConnect,
{
    /// A builder over a shared pool.
    pub fn new(pool: Rc<Pool<C>>) -> Self {
        Self { pool, predicates: Vec::new(), order: Vec::new(), limit: None, offset: 0, error: None, _marker: PhantomData }
    }

    fn resolve(&mut self, field: &str) -> Option<&'static str> {
        match column_for_field::<T>(field) {
            Some(c) => Some(c.name),
            None => {
                self.error.get_or_insert_with(|| {
                    OrmError::Query(format!("unknown field '{field}' for entity '{}'", T::table_name()))
                });
                None
            }
        }
    }

    fn cmp(mut self: Box<Self>, field: &str, op: &'static str, value: &str) -> Box<Self> {
        if let Some(col) = self.resolve(field) {
            self.predicates.push(vec![Frag::Ident(col), Frag::Raw(op), Frag::Param(filter_param::<T>(field, value))]);
        }
        self
    }

    /// Render a [`Spec`] into fragments; unknown fields record an error.
    fn spec_frags(&mut self, spec: &Spec, out: &mut Vec<Frag>) {
        spec_frags::<T>(spec, "", out, &mut self.error);
    }

    fn where_into(&self, q: &mut Sql) {
        for (i, pred) in self.predicates.iter().enumerate() {
            q.push(if i == 0 { " WHERE " } else { " AND " });
            push_frags(q, pred);
        }
    }

    fn select_sql(&self) -> Sql {
        let d = <C::Sql as SqlConn>::dialect();
        let mut q = Sql::new(d);
        q.push("SELECT ").push(&col_list::<T>(d)).push(" FROM ").ident(T::table_name());
        self.where_into(&mut q);
        for (i, (col, asc)) in self.order.iter().enumerate() {
            q.push(if i == 0 { " ORDER BY " } else { ", " }).ident(col).push(if *asc { " ASC" } else { " DESC" });
        }
        let window = d.window(self.limit, self.offset, !self.order.is_empty());
        q.push(&window);
        q
    }

    fn count_sql(&self) -> Sql {
        let mut q = Sql::new(<C::Sql as SqlConn>::dialect());
        q.push("SELECT COUNT(*) FROM ").ident(T::table_name());
        self.where_into(&mut q);
        q
    }

    async fn rows(&self) -> Result<Vec<T>, OrmError> {
        let q = self.select_sql();
        let mut g = crate::db::checkout(&self.pool).await?;
        let r = g.select::<T>(&q.text, &q.params).await;
        crate::db::settle(&mut g, r)
    }

    async fn total(&self) -> Result<u64, OrmError> {
        let q = self.count_sql();
        let mut g = crate::db::checkout(&self.pool).await?;
        let r = g.select_count(&q.text, &q.params).await;
        crate::db::settle(&mut g, r)
    }

    fn take_error(&mut self) -> Result<(), OrmError> {
        self.error.take().map_or(Ok(()), Err)
    }
}

impl<T, C> QueryBuilder<T> for SqlQueryBuilder<T, C>
where
    T: Entity + Serialize + DeserializeOwned + 'static,
    T::Id: Serialize + DeserializeOwned,
    C: SqlConnect,
{
    fn filter_eq(self: Box<Self>, field: &'static str, value: &str) -> Box<dyn QueryBuilder<T>> {
        self.cmp(field, " = ", value)
    }
    fn filter_ne(self: Box<Self>, field: &'static str, value: &str) -> Box<dyn QueryBuilder<T>> {
        self.cmp(field, " <> ", value)
    }
    fn filter_gt(self: Box<Self>, field: &'static str, value: &str) -> Box<dyn QueryBuilder<T>> {
        self.cmp(field, " > ", value)
    }
    fn filter_lt(self: Box<Self>, field: &'static str, value: &str) -> Box<dyn QueryBuilder<T>> {
        self.cmp(field, " < ", value)
    }
    fn filter_gte(self: Box<Self>, field: &'static str, value: &str) -> Box<dyn QueryBuilder<T>> {
        self.cmp(field, " >= ", value)
    }
    fn filter_lte(self: Box<Self>, field: &'static str, value: &str) -> Box<dyn QueryBuilder<T>> {
        self.cmp(field, " <= ", value)
    }
    fn filter_like(mut self: Box<Self>, field: &'static str, pattern: &str) -> Box<dyn QueryBuilder<T>> {
        if let Some(col) = self.resolve(field) {
            self.predicates.push(vec![Frag::Ident(col), Frag::Raw(" LIKE "), Frag::Param(Param::Str(pattern.to_string()))]);
        }
        self
    }
    fn filter_in(mut self: Box<Self>, field: &'static str, values: Vec<String>) -> Box<dyn QueryBuilder<T>> {
        let mut frags = Vec::new();
        self.spec_frags(&Spec::In(field, values), &mut frags);
        self.predicates.push(frags);
        self
    }
    fn filter_between(mut self: Box<Self>, field: &'static str, from: &str, to: &str) -> Box<dyn QueryBuilder<T>> {
        let mut frags = Vec::new();
        self.spec_frags(&Spec::Between(field, from.to_string(), to.to_string()), &mut frags);
        self.predicates.push(frags);
        self
    }
    fn filter_is_null(mut self: Box<Self>, field: &'static str) -> Box<dyn QueryBuilder<T>> {
        if let Some(col) = self.resolve(field) {
            self.predicates.push(vec![Frag::Ident(col), Frag::Raw(" IS NULL")]);
        }
        self
    }
    fn filter_is_not_null(mut self: Box<Self>, field: &'static str) -> Box<dyn QueryBuilder<T>> {
        if let Some(col) = self.resolve(field) {
            self.predicates.push(vec![Frag::Ident(col), Frag::Raw(" IS NOT NULL")]);
        }
        self
    }
    /// Document-store field existence; a no-op for SQL tables (every column exists).
    fn filter_exists(self: Box<Self>, _field: &'static str) -> Box<dyn QueryBuilder<T>> {
        self
    }
    /// See [`filter_exists`](Self::filter_exists).
    fn filter_not_exists(self: Box<Self>, _field: &'static str) -> Box<dyn QueryBuilder<T>> {
        self
    }
    fn filter_spec(mut self: Box<Self>, spec: Spec) -> Box<dyn QueryBuilder<T>> {
        let mut frags = Vec::new();
        self.spec_frags(&spec, &mut frags);
        self.predicates.push(frags);
        self
    }
    fn order_by_asc(mut self: Box<Self>, field: &'static str) -> Box<dyn QueryBuilder<T>> {
        if let Some(col) = self.resolve(field) {
            self.order.push((col, true));
        }
        self
    }
    fn order_by_desc(mut self: Box<Self>, field: &'static str) -> Box<dyn QueryBuilder<T>> {
        if let Some(col) = self.resolve(field) {
            self.order.push((col, false));
        }
        self
    }
    fn limit(mut self: Box<Self>, n: u64) -> Box<dyn QueryBuilder<T>> {
        self.limit = Some(n);
        self
    }
    fn offset(mut self: Box<Self>, n: u64) -> Box<dyn QueryBuilder<T>> {
        self.offset = n;
        self
    }
    /// Relation loading is not implemented by the SQL backends; a no-op.
    fn with(self: Box<Self>, _relation: &'static str) -> Box<dyn QueryBuilder<T>> {
        self
    }
    fn fetch_all(mut self: Box<Self>) -> BoxFuture<'static, Result<Vec<T>, OrmError>> {
        Box::pin(async move {
            self.take_error()?;
            self.rows().await
        })
    }
    fn fetch_one(mut self: Box<Self>) -> BoxFuture<'static, Result<Option<T>, OrmError>> {
        Box::pin(async move {
            self.take_error()?;
            self.limit = Some(1);
            Ok(self.rows().await?.into_iter().next())
        })
    }
    fn fetch_count(mut self: Box<Self>) -> BoxFuture<'static, Result<u64, OrmError>> {
        Box::pin(async move {
            self.take_error()?;
            self.total().await
        })
    }
    fn fetch_aggregates(mut self: Box<Self>, requests: Vec<(&'static str, AggregateFn)>) -> BoxFuture<'static, Result<Vec<Option<f64>>, OrmError>> {
        Box::pin(async move {
            let cols: Vec<Option<&'static str>> = requests.iter().map(|(f, _)| self.resolve(f)).collect();
            self.take_error()?;
            if requests.is_empty() {
                return Ok(Vec::new());
            }
            let mut q = Sql::new(<C::Sql as SqlConn>::dialect());
            q.push("SELECT ");
            for (i, ((_, agg), col)) in requests.iter().zip(&cols).enumerate() {
                if i > 0 {
                    q.push(", ");
                }
                let f = match agg {
                    AggregateFn::Sum => "SUM(",
                    // `1.0 *`: SQL Server averages an integer column in integer
                    // arithmetic (AVG(11, 20) = 15), the others do not.
                    AggregateFn::Avg => "AVG(1.0 * ",
                    AggregateFn::Min => "MIN(",
                    AggregateFn::Max => "MAX(",
                    AggregateFn::Count => "COUNT(",
                };
                q.push(f).ident(col.unwrap_or_default()).push(")");
            }
            q.push(" FROM ").ident(T::table_name());
            self.where_into(&mut q);
            let mut out = vec![None; requests.len()];
            let mut g = crate::db::checkout(&self.pool).await?;
            let r = g
                .query_each(&q.text, &q.params, |row| {
                    for (slot, v) in out.iter_mut().zip(row) {
                        *slot = number(&v);
                    }
                    Ok(())
                })
                .await;
            crate::db::settle(&mut g, r)?;
            Ok(out)
        })
    }
    fn fetch_count_estimate(mut self: Box<Self>) -> BoxFuture<'static, Result<u64, OrmError>> {
        Box::pin(async move {
            self.take_error()?;
            let d = <C::Sql as SqlConn>::dialect();
            let Some((prefix, keys)) = d.explain_rows() else {
                return Err(OrmError::Unsupported(format!("row estimates on {}", d.name())));
            };
            let mut q = Sql::new(d);
            q.push(prefix).push("SELECT * FROM ").ident(T::table_name());
            self.where_into(&mut q);
            let mut plan: Option<String> = None;
            let mut g = crate::db::checkout(&self.pool).await?;
            let r = g
                .query_each(&q.text, &q.params, |row| {
                    if plan.is_none() {
                        plan = row.into_iter().next().and_then(|v| match v {
                            crate::Value::Json(t) | crate::Value::Text(t) => Some(t),
                            crate::Value::Bytes(b) => String::from_utf8(b).ok(),
                            _ => None,
                        });
                    }
                    Ok(())
                })
                .await;
            crate::db::settle(&mut g, r)?;
            let plan = plan.ok_or_else(|| OrmError::Query("EXPLAIN returned no plan".into()))?;
            let json: serde_json::Value = serde_json::from_str(&plan).map_err(|e| OrmError::Query(format!("EXPLAIN plan: {e}")))?;
            keys.iter()
                .find_map(|k| plan_number(&json, k))
                .map(|n| n.max(0.0).round() as u64)
                .ok_or_else(|| OrmError::Query(format!("EXPLAIN plan has none of {keys:?}")))
        })
    }
    fn update_all(mut self: Box<Self>, changes: Vec<Assign>) -> BoxFuture<'static, Result<u64, OrmError>> {
        Box::pin(async move {
            self.take_error()?;
            if changes.is_empty() {
                return Err(OrmError::Query("update_all with no changes".into()));
            }
            let version = T::version_field().and_then(column_for_field::<T>);
            let mut q = Sql::new(<C::Sql as SqlConn>::dialect());
            q.push("UPDATE ").ident(T::table_name()).push(" SET ");
            for (i, change) in changes.iter().enumerate() {
                let col = assignable::<T>(change.field())?;
                if i > 0 {
                    q.push(", ");
                }
                q.ident(col.name).push(" = ");
                match change {
                    Assign::Set(f, v) => {
                        q.param(filter_param::<T>(f, v));
                    }
                    Assign::SetNull(_) => {
                        q.push("NULL");
                    }
                    Assign::Add(_, d) => {
                        q.ident(col.name).push(" + ").param(Param::Int(*d));
                    }
                    Assign::AddFloat(_, d) => {
                        q.ident(col.name).push(" + ").param(Param::Float(*d));
                    }
                }
            }
            if let Some(v) = version {
                q.push(", ").ident(v.name).push(" = ").ident(v.name).push(" + 1");
            }
            self.where_into(&mut q);
            let mut g = crate::db::checkout(&self.pool).await?;
            let r = g.execute(&q.text, &q.params).await;
            crate::db::settle(&mut g, r)
        })
    }
    fn fetch_page(mut self: Box<Self>, page: u64, size: u64) -> BoxFuture<'static, Result<Page<T>, OrmError>> {
        Box::pin(async move {
            self.take_error()?;
            let total = self.total().await?;
            if size == 0 {
                return Ok(Page::new(Vec::new(), total, page, size));
            }
            self.offset = page.saturating_mul(size);
            self.limit = Some(size);
            let items = self.rows().await?;
            Ok(Page::new(items, total, page, size))
        })
    }
}

/// An aggregate's value as a number (`None` for NULL). Decimals come as text.
/// The column an [`Assign`] may write: known, not the key, not the version.
fn assignable<T: Entity>(field: &str) -> Result<&'static ColumnDef, OrmError> {
    let col = column_for_field::<T>(field).ok_or_else(|| OrmError::Query(format!("unknown field '{field}' for entity '{}'", T::table_name())))?;
    if col.primary_key || T::version_field() == Some(col.field) {
        return Err(OrmError::Query(format!("update_all cannot assign '{field}': the key and the #[version] are the ORM's")));
    }
    Ok(col)
}

/// The first `key` in a JSON plan (depth first), as a number — plans give it
/// as a number or as numeric text.
fn plan_number(plan: &serde_json::Value, key: &str) -> Option<f64> {
    match plan {
        serde_json::Value::Object(m) => {
            if let Some(v) = m.get(key) {
                if let Some(n) = v.as_f64().or_else(|| v.as_str().and_then(|s| s.trim().parse().ok())) {
                    return Some(n);
                }
            }
            m.values().find_map(|v| plan_number(v, key))
        }
        serde_json::Value::Array(a) => a.iter().find_map(|v| plan_number(v, key)),
        _ => None,
    }
}

fn number(v: &crate::Value) -> Option<f64> {
    match v {
        crate::Value::Int(i) => Some(*i as f64),
        crate::Value::UInt(u) => Some(*u as f64),
        crate::Value::Float(f) => Some(*f),
        crate::Value::Decimal(t) | crate::Value::Text(t) => t.trim().parse().ok(),
        _ => None,
    }
}

#[cfg(test)]
mod contains_tests {
    use super::contains_pattern;

    #[test]
    fn only_the_backends_wildcards_and_the_escape_char_are_escaped() {
        let standard = ['%', '_'];
        assert_eq!(contains_pattern("50% off", &standard), "%50!% off%");
        assert_eq!(contains_pattern("a_b", &standard), "%a!_b%");
        // Oracle refuses `!` before anything but a wildcard or `!` (ORA-01424).
        assert_eq!(contains_pattern("say! [now]", &standard), "%say!! [now]%");
        assert_eq!(contains_pattern("say! [now]", &['%', '_', '[']), "%say!! ![now]%");
    }
}
