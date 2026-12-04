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
//! [`ListSpec::parse`] reads `page` (from 1) / `size`, or `offset` / `limit`;
//! `sort=a,-b`; `q`; `filter[f]=v` and `filter[f][op]=v` (`eq ne lt lte gt gte in
//! contains`). Each client mistake the contract names makes it return a
//! [`ListError`] (send it as a `400`) that lists every problem. Those mistakes
//! are: a field not declared sortable or filterable, an unknown operator, a
//! `page` below 1, `q` without search fields, and `cursor` or `aggregate`. A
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
}

/// What a list endpoint accepts ([module docs](self)).
#[derive(Debug, Clone)]
pub struct ListSpec {
    fields: Vec<Field>,
    search: Vec<&'static str>,
    id: &'static str,
    default_size: u64,
    max_size: u64,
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
        Self { fields: Vec::new(), search: Vec::new(), id: "id", default_size: 20, max_size: 500 }
    }

    fn mark(mut self, api: &'static str, field: &'static str, sortable: bool, filterable: bool) -> Self {
        match self.fields.iter_mut().find(|f| f.api == api) {
            Some(f) => {
                f.field = field;
                f.sortable |= sortable;
                f.filterable |= filterable;
            }
            None => self.fields.push(Field { api, field, sortable, filterable }),
        }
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
                "cursor" | "aggregate" => bad.push(format!("{key} is not supported by this endpoint")),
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
        if !bad.is_empty() {
            return Err(ListError(bad));
        }
        let paging = if offset.is_some() || limit.is_some() {
            Paging::Offset { offset: offset.unwrap_or(0), limit: limit.unwrap_or(self.default_size).clamp(1, self.max_size) }
        } else {
            Paging::Pages { page: page.unwrap_or(1), size: size.unwrap_or(self.default_size).clamp(1, self.max_size) }
        };
        if !sort.iter().any(|(f, _)| *f == self.id) {
            sort.push((self.id, true));
        }
        let search = q.map(|text| (self.search.clone(), text));
        Ok(ListQuery { paging, sort, filters, search, fields })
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

/// How a request pages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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

    /// Run the request against `repo`: the page of rows and the total matching.
    pub async fn fetch<T: Entity>(&self, repo: &dyn Repository<T>) -> Result<ListPage<T>, OrmError> {
        match self.paging {
            Paging::Pages { page, size } => {
                let found = self.apply(repo.query()).fetch_page(page - 1, size).await?;
                Ok(ListPage { items: found.items, total: found.total, page: Some(page), size: Some(size), offset: None, limit: None })
            }
            Paging::Offset { offset, limit } => {
                let mut counting = repo.query();
                if let Some(spec) = self.spec() {
                    counting = counting.filter_spec(spec);
                }
                let total = counting.fetch_count().await?;
                let items = self.apply(repo.query()).offset(offset).limit(limit).fetch_all().await?;
                Ok(ListPage { items, total, page: None, size: None, offset: Some(offset), limit: Some(limit) })
            }
        }
    }
}

/// One page of a list, as the contract returns it: `{ items, total, page, size }`, or
/// `{ items, total, offset, limit }` in offset mode.
#[derive(Debug, Clone, Serialize)]
pub struct ListPage<T> {
    /// The rows.
    pub items: Vec<T>,
    /// Rows matching the filters, all pages together.
    pub total: u64,
    /// The page number (pages mode).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub page: Option<u64>,
    /// The page size used (pages mode).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    /// Rows skipped (offset mode).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub offset: Option<u64>,
    /// The limit used (offset mode).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u64>,
}

impl<T> ListPage<T> {
    /// The same page with each row converted (entity → API record, `{id, label}`…).
    pub fn map<U>(self, f: impl FnMut(T) -> U) -> ListPage<U> {
        ListPage { items: self.items.into_iter().map(f).collect(), total: self.total, page: self.page, size: self.size, offset: self.offset, limit: self.limit }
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
        assert!(err(&[("cursor", "abc")]).contains("cursor is not supported"));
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
    fn pages_of_equal_rows_neither_repeat_nor_skip() {
        let repo = seed();
        let page = |n: &str| block_on(spec().parse(&q(&[("sort", "count"), ("size", "2"), ("page", n)])).unwrap().fetch(&*repo)).unwrap();
        let (one, two, three) = (page("1"), page("2"), page("3"));
        assert_eq!(codes(&one), ["E-1", "A-1"], "qty 1, then the qty-5 rows by id");
        assert_eq!(codes(&two), ["B-1", "C-1"]);
        assert_eq!(codes(&three), ["F-1", "D-1"]);
        assert_eq!((one.total, one.page, one.size), (6, Some(1), Some(2)));
        let json = serde_json::to_value(&one).unwrap();
        assert_eq!(json.as_object().unwrap().keys().collect::<Vec<_>>(), ["items", "page", "size", "total"]);
    }

    #[test]
    fn filters_and_search_narrow_the_rows_and_the_total() {
        let repo = seed();
        let run = |pairs: &[(&str, &str)]| block_on(spec().parse(&q(pairs)).unwrap().fetch(&*repo)).unwrap();
        let active = run(&[("filter[status]", "active"), ("filter[qty][gte]", "5"), ("size", "2")]);
        assert_eq!((codes(&active), active.total), (vec!["A-1", "B-1"], 4));
        let searched = run(&[("q", "an")]);
        assert_eq!(codes(&searched), ["B-1", "D-1"], "Banana and Durian, by name");
        assert_eq!(codes(&run(&[("q", "C-")])), ["C-1"], "or by code");
        assert_eq!(codes(&run(&[("q", "50%")])), ["D-1"], "% is a percent sign");
        let window = run(&[("offset", "4"), ("limit", "10")]);
        assert_eq!((codes(&window), window.total, window.offset), (vec!["E-1", "F-1"], 6, Some(4)));
    }
}
