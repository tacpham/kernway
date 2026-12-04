//! List endpoints in the shape of kernway-ui's backend contract (section 2).
//!
//! The crate root's [`QuerySpec`](crate::QuerySpec) takes JSON:API and compact
//! syntaxes with 0-based pages. This module is the kernway-ui profile: what a
//! kernway-ui data table sends and expects back.
//!
//! ```rust,ignore
//! static ITEMS: LazyLock<ListSpec> = LazyLock::new(|| {
//!     ListSpec::new()
//!         .sortable("code").sortable_as("createdAt", "created_at")
//!         .filterable("code").filterable("qty").filterable("status")
//!         .search(&["code", "name"])
//! });
//!
//! async fn list(req: Request, repo: &dyn Repository<Item>) -> Response {
//!     let query = match ITEMS.parse(&req.query) {
//!         Ok(q) => q,
//!         Err(e) => return Problem::bad_request(e.to_string()).into_response(),
//!     };
//!     match query.fetch(repo).await {
//!         Ok(page) => json(StatusCode::OK, &page),
//!         Err(_) => Problem::internal("listing failed").into_response(),
//!     }
//! }
//! ```
//!
//! [`ListSpec::parse`] reads `page` (from 1) / `size`, `offset` / `limit`, or
//! `cursor` / `limit` (a keyset seek; no `total`, `nextCursor` instead);
//! `sort=a,-b`; `q`; `filter[f]=v` and `filter[f][op]=v` (`eq ne lt lte gt gte in
//! contains`). Each client mistake the contract names makes it return a
//! [`ListError`] (send it as a `400`) that lists every problem. Those mistakes
//! are: a field not declared sortable or filterable, an unknown operator, a
//! `page` below 1, `q` without search fields, an aggregate not declared, a foreign cursor. A
//! filter is never dropped silently. A `size` / `limit` above the maximum is
//! lowered to it, and the response gives the size actually used.
//! [`ListQuery::fetch`] runs the query. The filters and the free-text search
//! (`contains` over the search fields, OR-ed) apply to both the rows and the
//! total. The sort always ends on the id, so equal rows keep their order
//! across pages.
//!
//! Bulk actions (`POST /{res}/actions/{a}`) and exports take a [`Selection`];
//! [`ListSpec::selection`] turns it into one [`Spec`] under the same whitelist,
//! and the action answers a [`BulkResult`]. Reference fields go out as
//! [`Reference`] (`{ id, label }`).
//!
//! The parts can be used one at a time. [`ListQuery::apply`] adds the query to
//! a builder you already have. The parsed [`filters`](ListQuery::filters) and
//! [`sort`](ListQuery::sort) are public fields.

use std::fmt;

use kernway_core::fields::QueryParams;
use kernway_orm_core::query::AggregateFn;
use kernway_orm_core::{Entity, OrmError, QueryBuilder, Repository, Spec};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// One declared field: its name in the API, its entity field, what it allows.
#[derive(Debug, Clone)]
struct Field {
    api: &'static str,
    field: &'static str,
    sortable: bool,
    filterable: bool,
    aggregatable: bool,
}

/// What a list endpoint accepts ([module docs](self)).
#[derive(Debug, Clone)]
pub struct ListSpec {
    fields: Vec<Field>,
    search: Vec<&'static str>,
    id: &'static str,
    default_size: u64,
    max_size: u64,
    estimate_above: Option<u64>,
}

impl Default for ListSpec {
    fn default() -> Self {
        Self::new()
    }
}

impl ListSpec {
    /// Nothing sortable or filterable yet; id field `id`; size 20 by default, at most 500.
    #[must_use]
    pub fn new() -> Self {
        Self { fields: Vec::new(), search: Vec::new(), id: "id", default_size: 20, max_size: 500, estimate_above: None }
    }

    fn mark(mut self, api: &'static str, field: &'static str, sortable: bool, filterable: bool) -> Self {
        let f = self.mark_field(api, field);
        f.sortable |= sortable;
        f.filterable |= filterable;
        self
    }

    fn mark_field(&mut self, api: &'static str, field: &'static str) -> &mut Field {
        let i = match self.fields.iter().position(|f| f.api == api) {
            Some(i) => i,
            None => {
                self.fields.push(Field { api, field, sortable: false, filterable: false, aggregatable: false });
                self.fields.len() - 1
            }
        };
        let f = &mut self.fields[i];
        f.field = field;
        f
    }

    /// Allow `aggregate=field:sum` (and `avg`, `min`, `max`, `count`) on `field`.
    #[must_use]
    pub fn aggregatable(mut self, field: &'static str) -> Self {
        self.mark_field(field, field).aggregatable = true;
        self
    }

    /// Allow `sort` on `field` (same name in the API and the entity).
    #[must_use]
    pub fn sortable(self, field: &'static str) -> Self {
        self.mark(field, field, true, false)
    }

    /// Allow `sort` on API name `api`, which is entity field `field` (`createdAt` → `created_at`).
    #[must_use]
    pub fn sortable_as(self, api: &'static str, field: &'static str) -> Self {
        self.mark(api, field, true, false)
    }

    /// Allow `filter[field]…` on `field`.
    #[must_use]
    pub fn filterable(self, field: &'static str) -> Self {
        self.mark(field, field, false, true)
    }

    /// Allow `filter[api]…`, on entity field `field`.
    #[must_use]
    pub fn filterable_as(self, api: &'static str, field: &'static str) -> Self {
        self.mark(api, field, false, true)
    }

    /// Fields `q` searches (text contained in any of them). Without any, `q` is a `400`.
    #[must_use]
    pub fn search(mut self, fields: &[&'static str]) -> Self {
        self.search = fields.to_vec();
        self
    }

    /// The entity's id field (default `id`) — the final sort key.
    #[must_use]
    pub fn id(mut self, field: &'static str) -> Self {
        self.id = field;
        self
    }

    /// Page size when the client gives none (default 20).
    #[must_use]
    pub fn default_size(mut self, n: u64) -> Self {
        self.default_size = n.max(1);
        self
    }

    /// Largest page the server returns (default 500).
    #[must_use]
    pub fn max_size(mut self, n: u64) -> Self {
        self.max_size = n.max(1);
        self
    }

    /// For a very large table in `offset`/`limit` mode: when the backend's
    /// estimate of the matching rows ([`QueryBuilder::fetch_count_estimate`])
    /// is above `rows`, return the estimate as `total` with `"totalExact": false`
    /// instead of counting. At or below it — or where the backend gives no
    /// estimate — the total is counted exactly. Off by default: every total is
    /// exact. `pages` mode always counts (a page count must be right).
    #[must_use]
    pub fn estimate_total_above(mut self, rows: u64) -> Self {
        self.estimate_above = Some(rows);
        self
    }

    /// A declared sortable field, or the id (always sortable: it ends every sort anyway).
    fn sortable_field(&self, api: &str) -> Option<&'static str> {
        let declared = self.fields.iter().find(|f| f.api == api && f.sortable).map(|f| f.field);
        declared.or((api == self.id).then_some(self.id))
    }

    /// A declared filterable field, or the id (always filterable: pickers fetch the
    /// labels of chosen values with `filter[id][in]=5,9`).
    fn filterable_field(&self, api: &str) -> Option<&'static str> {
        let declared = self.fields.iter().find(|f| f.api == api && f.filterable).map(|f| f.field);
        declared.or((api == self.id).then_some(self.id))
    }

    /// The rows a bulk action or export targets (contract section 2.2), as one spec:
    /// the listed `ids`, or every row matching `q` and `filter` (same whitelist as the
    /// list) except `except`. A filter the list would refuse is refused here too.
    pub fn selection(&self, selection: &Selection) -> Result<Spec, ListError> {
        let id = self.id;
        let in_ids = |ids: &[Value]| Spec::In(id, ids.iter().map(scalar).collect());
        match selection {
            Selection::Ids { ids } => Ok(in_ids(ids)),
            Selection::All { all, q, filter, except } => {
                let mut bad = Vec::new();
                if !*all {
                    bad.push("\"all\" must be true (or send \"ids\")".to_string());
                }
                let mut parts = Vec::new();
                for (name, cond) in filter {
                    match cond {
                        Value::Object(ops) => {
                            for (op, v) in ops {
                                match leaf(self, name, op, &as_filter_value(v)) {
                                    Ok(spec) => parts.push(spec),
                                    Err(e) => bad.push(e),
                                }
                            }
                        }
                        v => match leaf(self, name, "eq", &as_filter_value(v)) {
                            Ok(spec) => parts.push(spec),
                            Err(e) => bad.push(e),
                        },
                    }
                }
                match q.as_deref().filter(|q| !q.is_empty()) {
                    Some(_) if self.search.is_empty() => bad.push("q (search) is not supported by this endpoint".into()),
                    Some(text) => parts.extend(
                        self.search.iter().map(|f| Spec::Contains(f, text.to_string())).reduce(|a, b| Spec::Or(Box::new(a), Box::new(b))),
                    ),
                    None => {}
                }
                if !bad.is_empty() {
                    return Err(ListError(bad));
                }
                if !except.is_empty() {
                    parts.push(Spec::Not(Box::new(in_ids(except))));
                }
                // Nothing to narrow by: every row (`id IS NOT NULL` holds for all).
                Ok(parts.into_iter().reduce(|a, b| Spec::And(Box::new(a), Box::new(b))).unwrap_or(Spec::IsNotNull(id)))
            }
        }
    }

    /// Read a list request's (decoded) query parameters.
    pub fn parse(&self, params: &QueryParams) -> Result<ListQuery, ListError> {
        let mut bad: Vec<String> = Vec::new();
        let mut page = None;
        let mut size = None;
        let mut offset = None;
        let mut limit = None;
        let mut sort = Vec::new();
        let mut q = None;
        let mut filters = Vec::new();
        let mut fields = None;
        let mut cursor: Option<String> = None;
        let mut aggregates = Vec::new();

        for (key, value) in params.iter() {
            let (key, value) = (key.to_string(), value.to_string());
            let number = |bad: &mut Vec<String>, name: &str| match value.parse::<u64>() {
                Ok(n) => Some(n),
                Err(_) => {
                    bad.push(format!("{name} must be a whole number, got {value:?}"));
                    None
                }
            };
            match key.as_str() {
                "page" => page = number(&mut bad, "page"),
                "size" => size = number(&mut bad, "size"),
                "offset" => offset = number(&mut bad, "offset"),
                "limit" => limit = number(&mut bad, "limit"),
                "q" => q = Some(value).filter(|v| !v.is_empty()),
                "fields" => fields = Some(value.split(',').filter(|f| !f.is_empty()).map(str::to_string).collect()),
                "sort" => {
                    for term in value.split(',').filter(|t| !t.is_empty()) {
                        let (name, ascending) = term.strip_prefix('-').map_or((term, true), |n| (n, false));
                        match self.sortable_field(name) {
                            Some(field) => sort.push((field, ascending)),
                            None => bad.push(format!("cannot sort by {name:?}")),
                        }
                    }
                }
                "cursor" => cursor = Some(value),
                "aggregate" => {
                    for term in value.split(',').filter(|t| !t.is_empty()) {
                        let (name, op) = term.split_once(':').unwrap_or((term, ""));
                        let field = self.fields.iter().find(|f| f.api == name && f.aggregatable);
                        match (field, AggregateFn::parse(op)) {
                            (None, _) => bad.push(format!("cannot aggregate {name:?}")),
                            (_, None) => bad.push(format!("unknown aggregate {op:?} on {name:?} (sum, avg, min, max, count)")),
                            (Some(f), Some(agg)) => aggregates.push((f.api, f.field, agg)),
                        }
                    }
                }
                k if k.starts_with("filter[") => match filter(self, k, &value) {
                    Ok(spec) => filters.push(spec),
                    Err(e) => bad.push(e),
                },
                // Other parameters belong to the handler (or are ignored, as on any URL).
                _ => {}
            }
        }
        if page == Some(0) {
            bad.push("page starts at 1".into());
        }
        if q.is_some() && self.search.is_empty() {
            bad.push("q (search) is not supported by this endpoint".into());
        }
        if (page.is_some() || size.is_some()) && (offset.is_some() || limit.is_some()) {
            bad.push("use page/size or offset/limit, not both".into());
        }
        if cursor.is_some() && (page.is_some() || size.is_some() || offset.is_some()) {
            bad.push("use cursor with limit only".into());
        }
        if !sort.iter().any(|(f, _)| *f == self.id) {
            sort.push((self.id, true));
        }
        let after = match cursor.as_deref() {
            Some(c) if !c.is_empty() => match decode_cursor(c, &sort) {
                Ok(values) => Some(values),
                Err(e) => {
                    bad.push(e);
                    None
                }
            },
            _ => None,
        };
        if !bad.is_empty() {
            return Err(ListError(bad));
        }
        let paging = if cursor.is_some() {
            Paging::Cursor { after, limit: limit.unwrap_or(self.default_size).clamp(1, self.max_size) }
        } else if offset.is_some() || limit.is_some() {
            Paging::Offset { offset: offset.unwrap_or(0), limit: limit.unwrap_or(self.default_size).clamp(1, self.max_size) }
        } else {
            Paging::Pages { page: page.unwrap_or(1), size: size.unwrap_or(self.default_size).clamp(1, self.max_size) }
        };
        let search = q.map(|text| (self.search.clone(), text));
        Ok(ListQuery { paging, sort, filters, search, fields, aggregates, estimate_above: self.estimate_above })
    }
}

/// `filter[f]` / `filter[f][op]` with its value, as a [`Spec`].
fn filter(spec: &ListSpec, key: &str, value: &str) -> Result<Spec, String> {
    let inner = key.strip_prefix("filter[").unwrap_or(key);
    let (name, rest) = inner.split_once(']').ok_or_else(|| format!("malformed {key:?}"))?;
    let op = match rest {
        "" => "eq",
        r => r.strip_prefix('[').and_then(|r| r.strip_suffix(']')).ok_or_else(|| format!("malformed {key:?}"))?,
    };
    leaf(spec, name, op, value)
}

/// One filter condition: `name` must be filterable, `op` known.
fn leaf(spec: &ListSpec, name: &str, op: &str, value: &str) -> Result<Spec, String> {
    let field = spec.filterable_field(name).ok_or_else(|| format!("cannot filter by {name:?}"))?;
    let v = value.to_string();
    Ok(match op {
        "eq" => Spec::Eq(field, v),
        "ne" => Spec::Ne(field, v),
        "lt" => Spec::Lt(field, v),
        "lte" => Spec::Lte(field, v),
        "gt" => Spec::Gt(field, v),
        "gte" => Spec::Gte(field, v),
        "in" => Spec::In(field, value.split(',').map(str::to_string).collect()),
        "contains" => Spec::Contains(field, v),
        other => return Err(format!("unknown filter operator {other:?} on {name:?}")),
    })
}

/// Why a list request was refused: each mistake, in a sentence. Answer `400`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListError(pub Vec<String>);

impl fmt::Display for ListError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0.join("; "))
    }
}

impl std::error::Error for ListError {}

/// The rows a bulk action or export applies to (contract section 2.2).
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(untagged)]
pub enum Selection {
    /// `{ "ids": [...] }`: exactly these.
    Ids {
        /// The ids (numbers or strings).
        ids: Vec<Value>,
    },
    /// `{ "all": true, "q": ..., "filter": {...}, "except": [...] }`: every row
    /// matching at execution time, except some.
    All {
        /// Must be `true`.
        all: bool,
        /// Free-text search, as the list's `q`.
        #[serde(default)]
        q: Option<String>,
        /// `{ "status": "active", "total": { "gte": 100 } }`: the list's filters as JSON.
        #[serde(default)]
        filter: Map<String, Value>,
        /// Ids left out.
        #[serde(default)]
        except: Vec<Value>,
    },
}

/// A JSON id or filter value as the text a [`Spec`] carries.
fn scalar(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// A JSON filter value; an array (for `in`) is the list's comma-separated form.
fn as_filter_value(v: &Value) -> String {
    match v {
        Value::Array(items) => items.iter().map(scalar).collect::<Vec<_>>().join(","),
        other => scalar(other),
    }
}

/// What a bulk action answers (`200`): how many rows it did, and each that failed.
#[derive(Debug, Clone, Default, Serialize)]
pub struct BulkResult {
    /// Rows the action succeeded on.
    pub done: u64,
    /// Rows it failed on, each with a problem (`{ type, title, status, … }`).
    pub failed: Vec<BulkFailure>,
}

/// One row a bulk action failed on.
#[derive(Debug, Clone, Serialize)]
pub struct BulkFailure {
    /// The row's id.
    pub id: Value,
    /// Why, as an RFC 9457 problem object.
    pub error: Value,
}

/// A reference field as the contract returns it: `{ "id": 5, "label": "District 1" }`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reference<I> {
    /// The referenced record's id (all the client sends back).
    pub id: I,
    /// Its display text.
    pub label: String,
}

/// A cursor: the sort it belongs to and the last row's values under it.
#[derive(Serialize, Deserialize)]
struct Cursor {
    s: Vec<String>,
    v: Vec<Value>,
}

fn encode_cursor(sort: &[(&'static str, bool)], values: Vec<Value>) -> String {
    let fields = sort.iter().map(|(f, asc)| if *asc { (*f).to_string() } else { format!("-{f}") }).collect();
    let json = serde_json::to_vec(&Cursor { s: fields, v: values }).unwrap_or_default();
    kernway_codec::base64::url_encode(&json)
}

/// The sort values a cursor carries, checked against this request's sort.
fn decode_cursor(raw: &str, sort: &[(&'static str, bool)]) -> Result<Vec<String>, String> {
    let bytes = kernway_codec::base64::url_decode(raw).ok_or("cursor is not one this endpoint issued")?;
    let c: Cursor = serde_json::from_slice(&bytes).map_err(|_| "cursor is not one this endpoint issued".to_string())?;
    let fields: Vec<String> = sort.iter().map(|(f, asc)| if *asc { (*f).to_string() } else { format!("-{f}") }).collect();
    if c.s != fields || c.v.len() != fields.len() {
        return Err("cursor belongs to another sort: start again without one".into());
    }
    if c.v.iter().any(Value::is_null) {
        return Err("cursor carries a null sort value".into());
    }
    Ok(c.v.iter().map(scalar).collect())
}

/// Rows after `values` in `sort` order: `(k1 > v1) OR (k1 = v1 AND k2 > v2) OR …`
/// (`<` for descending keys) — a keyset seek every backend can run.
fn after_spec(sort: &[(&'static str, bool)], values: &[String]) -> Option<Spec> {
    let mut any: Option<Spec> = None;
    for i in 0..sort.len().min(values.len()) {
        let (field, asc) = sort[i];
        let mut term = if asc { Spec::Gt(field, values[i].clone()) } else { Spec::Lt(field, values[i].clone()) };
        for j in (0..i).rev() {
            term = Spec::And(Box::new(Spec::Eq(sort[j].0, values[j].clone())), Box::new(term));
        }
        any = Some(match any {
            Some(a) => Spec::Or(Box::new(a), Box::new(term)),
            None => term,
        });
    }
    any
}

/// How a request pages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Paging {
    /// `page` (from 1) and `size`.
    Pages {
        /// Page number, from 1.
        page: u64,
        /// Rows per page, after the server's maximum.
        size: u64,
    },
    /// `offset` and `limit` (virtual and infinite tables).
    Offset {
        /// Rows to skip.
        offset: u64,
        /// Rows to return, after the server's maximum.
        limit: u64,
    },
    /// `cursor` (empty for the first block) and `limit`: a keyset seek, the same
    /// cost at any depth. No `total` (counting millions of rows is what it avoids).
    Cursor {
        /// The last row's sort values (`None`: from the start).
        after: Option<Vec<String>>,
        /// Rows to return, after the server's maximum.
        limit: u64,
    },
}

/// A parsed, checked list request ([`ListSpec::parse`]).
#[derive(Debug, Clone)]
pub struct ListQuery {
    /// Which rows.
    pub paging: Paging,
    /// `(entity field, ascending)`, ending with the id.
    pub sort: Vec<(&'static str, bool)>,
    /// One spec per `filter[…]` parameter; all must hold.
    pub filters: Vec<Spec>,
    /// `q`: the search fields and the text.
    pub search: Option<(Vec<&'static str>, String)>,
    /// `fields=id,label`, if the client asked for only some columns.
    pub fields: Option<Vec<String>>,
    /// `aggregate=total:sum,…`: `(API name, entity field, function)`.
    pub aggregates: Vec<(&'static str, &'static str, AggregateFn)>,
    /// [`ListSpec::estimate_total_above`]: estimate the offset-mode total above this many rows.
    pub estimate_above: Option<u64>,
}

impl ListQuery {
    /// The filters and search as one spec (`None`: every row).
    #[must_use]
    pub fn spec(&self) -> Option<Spec> {
        let mut all: Vec<Spec> = self.filters.clone();
        if let Some((fields, text)) = &self.search {
            let any = fields.iter().map(|f| Spec::Contains(f, text.clone())).reduce(|a, b| Spec::Or(Box::new(a), Box::new(b)));
            all.extend(any);
        }
        all.into_iter().reduce(|a, b| Spec::And(Box::new(a), Box::new(b)))
    }

    /// Add the filters, search and sort to `query` (not the paging).
    pub fn apply<T: Entity>(&self, mut query: Box<dyn QueryBuilder<T>>) -> Box<dyn QueryBuilder<T>> {
        if let Some(spec) = self.spec() {
            query = query.filter_spec(spec);
        }
        for (field, ascending) in &self.sort {
            query = if *ascending { query.order_by_asc(field) } else { query.order_by_desc(field) };
        }
        query
    }

    /// Run the request against `repo`: the page of rows, the total matching, and
    /// the requested aggregates over every matching row.
    pub async fn fetch<T: Entity + Serialize>(&self, repo: &dyn Repository<T>) -> Result<ListPage<T>, OrmError> {
        let mut page = self.fetch_rows(repo).await?;
        if !self.aggregates.is_empty() {
            let mut query = repo.query();
            if let Some(spec) = self.spec() {
                query = query.filter_spec(spec);
            }
            let values = query.fetch_aggregates(self.aggregates.iter().map(|(_, f, a)| (*f, *a)).collect()).await?;
            let mut out = Map::new();
            for ((api, _, agg), v) in self.aggregates.iter().zip(values) {
                let entry = out.entry(api.to_string()).or_insert_with(|| Value::Object(Map::new()));
                if let Value::Object(m) = entry {
                    m.insert(agg.name().into(), v.and_then(serde_json::Number::from_f64).map_or(Value::Null, Value::Number));
                }
            }
            page.aggregates = Some(out);
        }
        Ok(page)
    }

    async fn fetch_rows<T: Entity + Serialize>(&self, repo: &dyn Repository<T>) -> Result<ListPage<T>, OrmError> {
        match self.paging.clone() {
            Paging::Pages { page, size } => {
                let found = self.apply(repo.query()).fetch_page(page - 1, size).await?;
                Ok(ListPage { items: found.items, total: Some(found.total), page: Some(page), size: Some(size), ..ListPage::empty() })
            }
            Paging::Cursor { after, limit } => {
                let mut query = self.apply(repo.query());
                if let Some(seek) = after.as_deref().and_then(|v| after_spec(&self.sort, v)) {
                    query = query.filter_spec(seek);
                }
                // One row more than asked says whether another block follows.
                let mut items = query.limit(limit + 1).fetch_all().await?;
                let more = items.len() as u64 > limit;
                items.truncate(limit as usize);
                let next = match items.last().filter(|_| more) {
                    Some(last) => Some(self.cursor_after(last)?),
                    None => None,
                };
                Ok(ListPage { items, limit: Some(limit), next_cursor: Some(next), ..ListPage::empty() })
            }
            Paging::Offset { offset, limit } => {
                let (total, exact) = self.total(repo).await?;
                let items = self.apply(repo.query()).offset(offset).limit(limit).fetch_all().await?;
                let total_exact = if exact { None } else { Some(false) };
                Ok(ListPage { items, total: Some(total), total_exact, offset: Some(offset), limit: Some(limit), ..ListPage::empty() })
            }
        }
    }

    /// The matching rows: the backend's estimate when it is above
    /// [`estimate_above`](Self::estimate_above) (`false`: not exact), else counted.
    async fn total<T: Entity>(&self, repo: &dyn Repository<T>) -> Result<(u64, bool), OrmError> {
        let matching = || match self.spec() {
            Some(spec) => repo.query().filter_spec(spec),
            None => repo.query(),
        };
        if let Some(above) = self.estimate_above {
            match matching().fetch_count_estimate().await {
                Ok(n) if n > above => return Ok((n, false)),
                Ok(_) | Err(OrmError::Unsupported(_)) => {}
                Err(e) => return Err(e),
            }
        }
        Ok((matching().fetch_count().await?, true))
    }

    /// The cursor of the block after `row`.
    fn cursor_after<T: Serialize>(&self, row: &T) -> Result<String, OrmError> {
        let obj = serde_json::to_value(row).map_err(|e| OrmError::TypeConversion(e.to_string()))?;
        let mut values = Vec::with_capacity(self.sort.len());
        for (field, _) in &self.sort {
            match obj.get(*field) {
                Some(v) if !v.is_null() => values.push(v.clone()),
                _ => return Err(OrmError::Unsupported(format!("cursor paging over {field}, which is null on a row: sort by non-null fields"))),
            }
        }
        Ok(encode_cursor(&self.sort, values))
    }
}

/// One page of a list, as the contract returns it: `{ items, total, page, size }`, or
/// `{ items, total, offset, limit }` in offset mode.
#[derive(Debug, Clone, Serialize)]
pub struct ListPage<T> {
    /// The rows.
    pub items: Vec<T>,
    /// Rows matching the filters, all pages together (not in cursor mode).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total: Option<u64>,
    /// `Some(false)` when `total` is an estimate ([`ListSpec::estimate_total_above`]);
    /// absent when it was counted.
    #[serde(rename = "totalExact", skip_serializing_if = "Option::is_none")]
    pub total_exact: Option<bool>,
    /// The page number (pages mode).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub page: Option<u64>,
    /// The page size used (pages mode).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    /// Rows skipped (offset mode).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub offset: Option<u64>,
    /// The limit used (offset and cursor modes).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u64>,
    /// Cursor mode: the cursor of the next block, `null` when this was the last.
    #[serde(rename = "nextCursor", skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<Option<String>>,
    /// `{ "total": { "sum": 12345 } }` when the request asked for aggregates.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub aggregates: Option<Map<String, Value>>,
}

impl<T> ListPage<T> {
    fn empty() -> Self {
        ListPage { items: Vec::new(), total: None, total_exact: None, page: None, size: None, offset: None, limit: None, next_cursor: None, aggregates: None }
    }

    /// The same page with each row converted (entity → API record, `{id, label}`…).
    pub fn map<U>(self, f: impl FnMut(T) -> U) -> ListPage<U> {
        ListPage {
            items: self.items.into_iter().map(f).collect(),
            total: self.total,
            total_exact: self.total_exact,
            page: self.page,
            size: self.size,
            offset: self.offset,
            limit: self.limit,
            next_cursor: self.next_cursor,
            aggregates: self.aggregates,
        }
    }
}


#[cfg(test)]
mod tests {
    use super::*;
    use kernway_orm_macro::entity;
    use kernway_orm_memory::InMemoryRepository;
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
    #[entity(table = "items")]
    struct Item {
        #[id(strategy = "auto")]
        id: u64,
        code: String,
        name: String,
        qty: i64,
        status: String,
    }

    fn spec() -> ListSpec {
        ListSpec::new()
            .sortable("code")
            .sortable_as("count", "qty")
            .filterable("code")
            .filterable("qty")
            .filterable("status")
            .search(&["code", "name"])
            .aggregatable("qty")
            .max_size(100)
    }

    fn q(pairs: &[(&str, &str)]) -> QueryParams {
        let mut p = QueryParams::new();
        for (k, v) in pairs {
            p.append(k, v);
        }
        p
    }

    fn block_on<F: std::future::Future>(f: F) -> F::Output {
        rt_core::Executor::new().unwrap().block_on(f).unwrap()
    }

    fn seed() -> Box<dyn Repository<Item>> {
        let repo: Box<dyn Repository<Item>> = Box::new(InMemoryRepository::<Item>::new());
        let rows = [
            ("A-1", "Apple", 5, "active"),
            ("B-1", "Banana", 5, "active"),
            ("C-1", "Cherry", 5, "archived"),
            ("D-1", "Durian 50%", 9, "active"),
            ("E-1", "Elder", 1, "active"),
            ("F-1", "Fig", 5, "active"),
        ];
        for (code, name, qty, status) in rows {
            block_on(repo.save(Item { id: 0, code: code.into(), name: name.into(), qty, status: status.into() })).unwrap();
        }
        repo
    }

    #[test]
    fn a_selection_is_the_ids_or_the_filtered_rows_minus_the_exceptions() {
        let repo = seed();
        let rows = |body: serde_json::Value| -> Result<Vec<String>, ListError> {
            let spec = spec().selection(&serde_json::from_value(body).unwrap())?;
            let mut found = block_on(repo.query().filter_spec(spec).order_by_asc("id").fetch_all()).unwrap();
            found.sort_by_key(|i| i.id);
            Ok(found.into_iter().map(|i| i.code).collect())
        };
        assert_eq!(rows(serde_json::json!({ "ids": [1, 3] })).unwrap(), ["A-1", "C-1"]);
        assert_eq!(
            rows(serde_json::json!({ "all": true, "filter": { "status": "active", "qty": { "gte": 5 } }, "except": [2] })).unwrap(),
            ["A-1", "D-1", "F-1"]
        );
        assert_eq!(rows(serde_json::json!({ "all": true, "q": "an" })).unwrap(), ["B-1", "D-1"]);
        assert_eq!(rows(serde_json::json!({ "all": true, "filter": { "code": { "in": ["E-1", "F-1"] } } })).unwrap(), ["E-1", "F-1"]);
        assert_eq!(rows(serde_json::json!({ "all": true })).unwrap().len(), 6);
        let refused = rows(serde_json::json!({ "all": true, "filter": { "name": "x", "qty": { "near": 1 } } })).unwrap_err().to_string();
        assert!(refused.contains("cannot filter by \"name\"") && refused.contains("unknown filter operator \"near\""), "{refused}");
    }

    #[test]
    fn cursor_blocks_walk_every_row_once_in_sort_order() {
        let repo = seed();
        let block = |sort: &str, cursor: &str| {
            let query = spec().parse(&q(&[("sort", sort), ("limit", "4"), ("cursor", cursor), ("filter[qty][gte]", "1")])).unwrap();
            block_on(query.fetch(&*repo)).unwrap()
        };
        for (sort, want) in [("count", ["E-1", "A-1", "B-1", "C-1", "F-1", "D-1"]), ("-count", ["D-1", "A-1", "B-1", "C-1", "F-1", "E-1"])] {
            let first = block(sort, "");
            let next = first.next_cursor.clone().flatten().expect("a second block");
            let second = block(sort, &next);
            assert_eq!(second.next_cursor, Some(None), "the last block says so");
            let all: Vec<&str> = codes(&first).into_iter().chain(codes(&second)).collect();
            assert_eq!(all, want, "sort {sort}: ties on qty broken by id, no repeat, no gap");
            let json = serde_json::to_value(&second).unwrap();
            assert_eq!((json.get("total"), &json["nextCursor"], &json["limit"]), (None, &serde_json::Value::Null, &serde_json::json!(4)));
            // A cursor is bound to its sort.
            let other = if sort == "count" { "-count" } else { "count" };
            let refused = spec().parse(&q(&[("sort", other), ("cursor", &next)])).unwrap_err().to_string();
            assert!(refused.contains("another sort"), "{refused}");
        }
    }

    #[test]
    fn aggregates_cover_every_matching_row_not_just_the_page() {
        let repo = seed();
        let query = spec().parse(&q(&[("filter[status]", "active"), ("size", "1"), ("aggregate", "qty:sum,qty:max")])).unwrap();
        let page = block_on(query.fetch(&*repo)).unwrap();
        assert_eq!(page.items.len(), 1);
        let json = serde_json::to_value(&page).unwrap();
        assert_eq!(json["aggregates"], serde_json::json!({ "qty": { "sum": 25.0, "max": 9.0 } }), "5+5+9+1+5 over the 5 active rows");
        let refused = spec().parse(&q(&[("aggregate", "code:sum,qty:median")])).unwrap_err().to_string();
        assert!(refused.contains("cannot aggregate \"code\"") && refused.contains("unknown aggregate \"median\""), "{refused}");
    }

    #[test]
    fn the_id_is_always_filterable_so_pickers_can_fetch_labels() {
        let query = spec().parse(&q(&[("filter[id][in]", "5,9"), ("fields", "id,label")])).unwrap();
        assert_eq!(query.filters, vec![Spec::In("id", vec!["5".into(), "9".into()])]);
        assert_eq!(query.fields, Some(vec!["id".to_string(), "label".to_string()]));
        let r = serde_json::to_value(Reference { id: 5, label: "District 1".into() }).unwrap();
        assert_eq!(r, serde_json::json!({ "id": 5, "label": "District 1" }));
        let b = serde_json::to_value(BulkResult { done: 2, failed: vec![BulkFailure { id: "a7".into(), error: serde_json::json!({ "status": 409 }) }] }).unwrap();
        assert_eq!(b, serde_json::json!({ "done": 2, "failed": [{ "id": "a7", "error": { "status": 409 } }] }));
    }

    fn codes(page: &ListPage<Item>) -> Vec<&str> {
        page.items.iter().map(|i| i.code.as_str()).collect()
    }

    #[test]
    fn a_full_query_parses_into_filters_sort_and_paging() {
        let query = spec()
            .parse(&q(&[
                ("page", "2"),
                ("size", "500"),
                ("sort", "-count,code"),
                ("q", "an"),
                ("filter[status]", "active"),
                ("filter[qty][gte]", "100"),
                ("filter[code][in]", "A,B"),
            ]))
            .unwrap();
        assert_eq!(query.paging, Paging::Pages { page: 2, size: 100 }, "size lowered to the maximum");
        assert_eq!(query.sort, vec![("qty", false), ("code", true), ("id", true)], "the id ends every sort");
        assert_eq!(
            query.filters,
            vec![Spec::Eq("status", "active".into()), Spec::Gte("qty", "100".into()), Spec::In("code", vec!["A".into(), "B".into()])]
        );
        assert_eq!(query.search, Some((vec!["code", "name"], "an".into())));
    }

    #[test]
    fn what_the_contract_calls_a_client_mistake_is_refused_naming_it() {
        let err = |pairs: &[(&str, &str)]| spec().parse(&q(pairs)).unwrap_err().to_string();
        let all = err(&[("sort", "name"), ("filter[name]", "x"), ("filter[qty][near]", "3"), ("page", "0")]);
        for part in ["cannot sort by \"name\"", "cannot filter by \"name\"", "unknown filter operator \"near\"", "page starts at 1"] {
            assert!(all.contains(part), "{all}");
        }
        assert!(err(&[("size", "ten")]).contains("size must be a whole number"));
        assert!(err(&[("cursor", "abc")]).contains("cursor is not one this endpoint issued"));
        assert!(err(&[("cursor", ""), ("page", "2")]).contains("cursor with limit only"));
        assert!(err(&[("page", "1"), ("limit", "5")]).contains("not both"));
        assert!(ListSpec::new().parse(&q(&[("q", "x")])).unwrap_err().to_string().contains("search"));
    }

    #[test]
    fn offset_mode_and_defaults() {
        let query = spec().parse(&q(&[("offset", "40"), ("limit", "10"), ("sort", "id")])).unwrap();
        assert_eq!(query.paging, Paging::Offset { offset: 40, limit: 10 });
        assert_eq!(query.sort, vec![("id", true)], "no second id when the client sorted by it");
        assert_eq!(spec().parse(&q(&[])).unwrap().paging, Paging::Pages { page: 1, size: 20 });
    }

    #[test]
    fn a_large_estimate_stands_in_for_the_total_only_when_asked() {
        let repo = seed();
        let window = |spec: ListSpec, pairs: &[(&str, &str)]| block_on(spec.parse(&q(pairs)).unwrap().fetch(&*repo)).unwrap();
        let counted = window(spec(), &[("offset", "0"), ("limit", "2")]);
        assert_eq!((counted.total, counted.total_exact), (Some(6), None), "off by default: counted");
        let estimated = window(spec().estimate_total_above(5), &[("offset", "0"), ("limit", "2")]);
        assert_eq!((estimated.total, estimated.total_exact), (Some(6), Some(false)));
        assert_eq!(serde_json::to_value(&estimated).unwrap()["totalExact"], serde_json::json!(false));
        let small = window(spec().estimate_total_above(5), &[("offset", "0"), ("limit", "2"), ("filter[status]", "active")]);
        assert_eq!((small.total, small.total_exact), (Some(5), None), "at the threshold it is counted");
        assert!(serde_json::to_value(&small).unwrap().get("totalExact").is_none());
        let pages = window(spec().estimate_total_above(1), &[("page", "1"), ("size", "2")]);
        assert_eq!((pages.total, pages.total_exact), (Some(6), None), "pages mode always counts");
    }

    #[test]
    fn pages_of_equal_rows_neither_repeat_nor_skip() {
        let repo = seed();
        let page = |n: &str| block_on(spec().parse(&q(&[("sort", "count"), ("size", "2"), ("page", n)])).unwrap().fetch(&*repo)).unwrap();
        let (one, two, three) = (page("1"), page("2"), page("3"));
        assert_eq!(codes(&one), ["E-1", "A-1"], "qty 1, then the qty-5 rows by id");
        assert_eq!(codes(&two), ["B-1", "C-1"]);
        assert_eq!(codes(&three), ["F-1", "D-1"]);
        assert_eq!((one.total, one.page, one.size), (Some(6), Some(1), Some(2)));
        let json = serde_json::to_value(&one).unwrap();
        assert_eq!(json.as_object().unwrap().keys().collect::<Vec<_>>(), ["items", "page", "size", "total"]);
    }

    #[test]
    fn filters_and_search_narrow_the_rows_and_the_total() {
        let repo = seed();
        let run = |pairs: &[(&str, &str)]| block_on(spec().parse(&q(pairs)).unwrap().fetch(&*repo)).unwrap();
        let active = run(&[("filter[status]", "active"), ("filter[qty][gte]", "5"), ("size", "2")]);
        assert_eq!((codes(&active), active.total), (vec!["A-1", "B-1"], Some(4)));
        let searched = run(&[("q", "an")]);
        assert_eq!(codes(&searched), ["B-1", "D-1"], "Banana and Durian, by name");
        assert_eq!(codes(&run(&[("q", "C-")])), ["C-1"], "or by code");
        assert_eq!(codes(&run(&[("q", "50%")])), ["D-1"], "% is a percent sign");
        let window = run(&[("offset", "4"), ("limit", "10")]);
        assert_eq!((codes(&window), window.total, window.offset), (vec!["E-1", "F-1"], Some(6), Some(4)));
    }
}
