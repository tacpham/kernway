use crate::{entity::Entity, error::OrmError, page::Page, spec::Spec, BoxFuture};

/// Fluent, chainable query builder.
/// Equivalent to CriteriaBuilder + TypedQuery in JPA.
///
/// Chaining methods stay synchronous; terminal methods return boxed futures.
pub trait QueryBuilder<T: Entity> {
    // --- Filters ---
    // Every fluent filter narrows the result; they combine with AND. For OR and
    // nested boolean logic, use [`filter_spec`](Self::filter_spec) with a
    // composable [`Spec`].

    /// `field = value`.
    fn filter_eq(self: Box<Self>, field: &'static str, value: &str) -> Box<dyn QueryBuilder<T>>;
    /// `field <> value`.
    fn filter_ne(self: Box<Self>, field: &'static str, value: &str) -> Box<dyn QueryBuilder<T>>;
    /// `field > value`.
    fn filter_gt(self: Box<Self>, field: &'static str, value: &str) -> Box<dyn QueryBuilder<T>>;
    /// `field < value`.
    fn filter_lt(self: Box<Self>, field: &'static str, value: &str) -> Box<dyn QueryBuilder<T>>;
    /// `field LIKE pattern` — `%` and `_` carry their usual SQL meaning.
    fn filter_like(self: Box<Self>, field: &'static str, pattern: &str)
        -> Box<dyn QueryBuilder<T>>;
    /// `field >= value` (greater than or equal).
    fn filter_gte(self: Box<Self>, field: &'static str, value: &str) -> Box<dyn QueryBuilder<T>>;
    /// `field <= value` (less than or equal).
    fn filter_lte(self: Box<Self>, field: &'static str, value: &str) -> Box<dyn QueryBuilder<T>>;
    /// `field IN (v1, v2, …)` — match any value in the list.
    fn filter_in(self: Box<Self>, field: &'static str, values: Vec<String>) -> Box<dyn QueryBuilder<T>>;
    /// `field BETWEEN from AND to` — inclusive range.
    fn filter_between(
        self: Box<Self>,
        field: &'static str,
        from: &str,
        to: &str,
    ) -> Box<dyn QueryBuilder<T>>;
    /// `field IS NULL`.
    fn filter_is_null(self: Box<Self>, field: &'static str) -> Box<dyn QueryBuilder<T>>;
    /// `field IS NOT NULL`.
    fn filter_is_not_null(self: Box<Self>, field: &'static str) -> Box<dyn QueryBuilder<T>>;
    /// `field EXISTS` — the attribute is PRESENT on the document (distinct from IS NOT NULL, which
    /// also matches documents missing the field). Backends without native support no-op it.
    fn filter_exists(self: Box<Self>, field: &'static str) -> Box<dyn QueryBuilder<T>>;
    /// `field NOT EXISTS` — the attribute is ABSENT. Backends without support no-op it.
    fn filter_not_exists(self: Box<Self>, field: &'static str) -> Box<dyn QueryBuilder<T>>;

    /// Filter by a composable [`Spec`] — the way to express
    /// `OR` and nested boolean logic. It combines with any fluent filters (which
    /// stay `AND`-ed) with `AND`.
    ///
    /// ```ignore
    /// repo.query()
    ///     .filter_spec(Spec::eq("role", "ADMIN")
    ///         .and(Spec::gt("age", "18").or(Spec::eq("vip", "true"))))
    ///     .fetch_all().await?;
    /// ```
    fn filter_spec(self: Box<Self>, spec: Spec) -> Box<dyn QueryBuilder<T>>;

    // --- Ordering ---

    /// Append `ORDER BY field ASC`. Repeated calls order by each in turn.
    fn order_by_asc(self: Box<Self>, field: &'static str) -> Box<dyn QueryBuilder<T>>;
    /// Append `ORDER BY field DESC`.
    fn order_by_desc(self: Box<Self>, field: &'static str) -> Box<dyn QueryBuilder<T>>;

    // --- Pagination ---

    /// Cap the number of rows returned.
    fn limit(self: Box<Self>, n: u64) -> Box<dyn QueryBuilder<T>>;
    /// Skip `n` rows. Pair with an explicit ordering — without one the skipped
    /// set is whatever the backend felt like returning.
    fn offset(self: Box<Self>, n: u64) -> Box<dyn QueryBuilder<T>>;

    // --- Eager loading (avoid N+1) ---

    /// Load `relation` in the same round trip instead of lazily.
    ///
    /// This is the explicit alternative to JPA's lazy loading: Rust has no
    /// bytecode proxies, so a relation you did not ask for is simply not
    /// loaded — and an N+1 can never happen behind your back.
    fn with(self: Box<Self>, relation: &'static str) -> Box<dyn QueryBuilder<T>>;

    // --- Terminal operations ---

    /// Execute and return all matching records.
    fn fetch_all(self: Box<Self>) -> BoxFuture<'static, Result<Vec<T>, OrmError>>;

    /// Execute and return the first matching record.
    fn fetch_one(self: Box<Self>) -> BoxFuture<'static, Result<Option<T>, OrmError>>;

    /// Count matching records.
    fn fetch_count(self: Box<Self>) -> BoxFuture<'static, Result<u64, OrmError>>;

    /// Paginated result. `page` is 0-indexed.
    fn fetch_page(
        self: Box<Self>,
        page: u64,
        size: u64,
    ) -> BoxFuture<'static, Result<Page<T>, OrmError>>;

    /// Aggregates over **every** matching record (limit, offset and order are
    /// ignored), one result per request in order: `None` when there is nothing to
    /// aggregate (no rows, or only nulls). A table's totals row. Backends that can
    /// compute them override this; the default refuses ([`OrmError::Unsupported`]).
    fn fetch_aggregates(
        self: Box<Self>,
        requests: Vec<(&'static str, AggregateFn)>,
    ) -> BoxFuture<'static, Result<Vec<Option<f64>>, OrmError>> {
        let _ = requests;
        Box::pin(async { Err(OrmError::Unsupported("fetch_aggregates".into())) })
    }

    /// How many records match, **estimated** — from the planner's statistics or
    /// the collection's metadata, without counting. Much cheaper than
    /// [`fetch_count`](Self::fetch_count) on a very large table, and as accurate
    /// as the statistics are (it can be far off right after a bulk load). For a
    /// "≈ 12 million rows" total, never for a decision that needs the exact
    /// number. Backends that cannot estimate refuse ([`OrmError::Unsupported`]):
    /// count instead.
    fn fetch_count_estimate(self: Box<Self>) -> BoxFuture<'static, Result<u64, OrmError>> {
        Box::pin(async { Err(OrmError::Unsupported("fetch_count_estimate".into())) })
    }

    /// Change **every** matching record in one atomic statement, without reading
    /// it first; returns how many records matched. Limit, offset and order are
    /// ignored.
    ///
    /// The filters are the condition, checked and applied together, so two
    /// cashiers selling the last item cannot both succeed:
    ///
    /// ```ignore
    /// let sold = repo.query()
    ///     .filter_eq("id", "42")
    ///     .filter_gte("stock", "2")
    ///     .update_all(vec![Assign::Add("stock", -2)])
    ///     .await?;
    /// if sold == 0 { /* not enough stock (or no such product) */ }
    /// ```
    ///
    /// No lost update, no version conflict to retry: the database does the
    /// arithmetic. An entity with a `#[version]` has it bumped too, so a form
    /// opened before still sees the record as changed. Assigning the primary
    /// key or the version field is refused. Backends that cannot do this
    /// refuse ([`OrmError::Unsupported`]).
    fn update_all(self: Box<Self>, changes: Vec<Assign>) -> BoxFuture<'static, Result<u64, OrmError>> {
        let _ = changes;
        Box::pin(async { Err(OrmError::Unsupported("update_all".into())) })
    }
}

/// One change in [`QueryBuilder::update_all`].
#[derive(Debug, Clone, PartialEq)]
pub enum Assign {
    /// `field = value` — the value as text, typed by the column as a filter value is.
    Set(&'static str, String),
    /// `field = NULL`.
    SetNull(&'static str),
    /// `field = field + delta` on an integer column (negative to subtract).
    Add(&'static str, i64),
    /// `field = field + delta` on a floating-point column.
    AddFloat(&'static str, f64),
}

impl Assign {
    /// The field this change writes.
    #[must_use]
    pub fn field(&self) -> &'static str {
        match self {
            Assign::Set(f, _) | Assign::SetNull(f) | Assign::Add(f, _) | Assign::AddFloat(f, _) => f,
        }
    }
}

/// An aggregate over one field ([`QueryBuilder::fetch_aggregates`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregateFn {
    /// Sum of the values.
    Sum,
    /// Mean of the values.
    Avg,
    /// Smallest value.
    Min,
    /// Largest value.
    Max,
    /// Number of non-null values.
    Count,
}

impl AggregateFn {
    /// From its name in an API (`sum`, `avg`, `min`, `max`, `count`).
    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        Some(match name {
            "sum" => Self::Sum,
            "avg" => Self::Avg,
            "min" => Self::Min,
            "max" => Self::Max,
            "count" => Self::Count,
            _ => return None,
        })
    }

    /// Its name in an API.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Sum => "sum",
            Self::Avg => "avg",
            Self::Min => "min",
            Self::Max => "max",
            Self::Count => "count",
        }
    }
}
