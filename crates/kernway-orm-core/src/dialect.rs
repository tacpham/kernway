//! `SqlDialect` — the SQL-syntax adapter for relational backends.
//!
//! Every SQL database speaks a slightly different dialect:
//! - Placeholders: SQLite/MySQL use `?`; PostgreSQL uses `$1`, `$2`, …
//! - Auto-increment: SQLite uses `AUTOINCREMENT`; MySQL `AUTO_INCREMENT`; PostgreSQL `SERIAL` / `GENERATED ALWAYS AS IDENTITY`
//! - Identifier quoting: standard SQL uses `"name"`; MySQL uses backticks
//! - `INSERT … RETURNING`: supported in PostgreSQL and SQLite ≥ 3.35; absent in MySQL
//!
//! A backend crate implements `SqlDialect` for its database and passes the
//! dialect into a shared `SqlRepositoryBase` (if the framework provides one)
//! or uses it in its own query-building logic. This means MySQL, PostgreSQL,
//! Oracle, and SQLite all share the same `CREATE TABLE` generator — only the
//! dialect object differs.
//!
//! Non-SQL backends (Meilisearch, MongoDB, Redis) do **not** use this trait
//! at all; they implement `Repository<T>` directly.

use crate::entity::{ColumnDef, ColumnType};

/// SQL syntax adapter.
///
/// Implement this for your database to get shared DDL / DML generation from
/// the SQL utilities in this module.
pub trait SqlDialect: Send + Sync + 'static {
    /// Human-readable name used in logging and error messages.
    fn name(&self) -> &'static str;

    /// Parameter placeholder for the nth bind value (1-indexed).
    ///
    /// - SQLite / MySQL: always returns `"?"` (ignores `index`)
    /// - PostgreSQL: returns `"$1"`, `"$2"`, …
    /// - Oracle: returns `":1"`, `":2"`, …
    fn placeholder(&self, index: usize) -> String;

    /// DDL keyword to declare an auto-increment primary key column.
    ///
    /// Examples: `"AUTOINCREMENT"` (SQLite), `"AUTO_INCREMENT"` (MySQL),
    /// `""` (PostgreSQL uses `SERIAL` or `GENERATED ALWAYS`).
    fn auto_increment_keyword(&self) -> &'static str;

    /// Whether `INSERT INTO … RETURNING id` is supported.
    ///
    /// When `true` the driver can recover the generated primary key from the
    /// INSERT statement itself. When `false` it must fall back to
    /// `last_insert_rowid()` or an equivalent.
    fn supports_returning(&self) -> bool;

    /// Wrap an identifier in the appropriate quote characters.
    ///
    /// Standard SQL and PostgreSQL use `"name"`; MySQL uses `` `name` ``.
    fn quote_identifier(&self, name: &str) -> String {
        format!("\"{}\"", name)
    }

    /// Map a [`ColumnType`] to the SQL type keyword for this dialect.
    fn col_type_ddl(&self, col_type: &ColumnType) -> &'static str;

    /// The SQL type for one column in `CREATE TABLE`. Defaults to
    /// [`col_type_ddl`](Self::col_type_ddl); a backend overrides it when the
    /// type depends on more than the column type (e.g. a key column that
    /// cannot be an unbounded text type).
    fn column_ddl(&self, col: &ColumnDef) -> String {
        self.col_type_ddl(&col.col_type).to_string()
    }

    /// Clause appended to a `SELECT` to take a pessimistic row lock, or `""`
    /// when the backend has none.
    ///
    /// PostgreSQL and MySQL/InnoDB return `"FOR UPDATE"`; SQLite (one writer,
    /// serialised) returns `""`. The transaction layer appends this to lock the
    /// rows a read-modify-write is about to change — see
    /// [`TxRepository::find_by_id_for_update`](crate::transaction::TxRepository::find_by_id_for_update).
    /// Default is `""`, so a dialect that omits it simply performs a plain read.
    fn lock_for_update_suffix(&self) -> &'static str {
        ""
    }

    /// A table hint placed right after the table name in a locking read, for
    /// databases that lock with hints rather than a trailing clause (SQL
    /// Server: `WITH (UPDLOCK, ROWLOCK)`). Default `""`.
    fn lock_table_hint(&self) -> &'static str {
        ""
    }

    /// The row window for a query, knowing whether it has an `ORDER BY`
    /// (SQL Server's `OFFSET … FETCH` is only valid after one, so it adds
    /// `ORDER BY (SELECT NULL)` when there is none). Defaults to
    /// [`limit_offset`](Self::limit_offset).
    fn window(&self, limit: Option<u64>, offset: u64, ordered: bool) -> String {
        let _ = ordered;
        self.limit_offset(limit, offset)
    }

    /// A cheap statement that proves the connection is alive.
    fn ping_sql(&self) -> &'static str {
        "SELECT 1"
    }

    /// Whether the database stores an empty string / empty binary value as
    /// NULL (Oracle). Text and binary columns then get no `NOT NULL`, so an
    /// empty `String` / `Vec<u8>` can be saved (and reads back empty).
    fn empty_string_is_null(&self) -> bool {
        false
    }

    /// The most bind parameters one statement may carry. Batch calls split
    /// their work to stay under it. Default: SQLite's 32,766.
    fn max_bind_params(&self) -> usize {
        32_766
    }

    /// The most values one `IN (…)` list may hold (Oracle: 1,000). Longer
    /// lists are split into `(c IN (…) OR c IN (…))`.
    fn max_in_list(&self) -> usize {
        usize::MAX
    }

    /// The row-window clause appended to a `SELECT` (empty when neither is
    /// set). Default: `LIMIT n` / `OFFSET m` as MySQL, PostgreSQL and SQLite
    /// write it; Oracle overrides with `OFFSET m ROWS FETCH NEXT n ROWS ONLY`.
    fn limit_offset(&self, limit: Option<u64>, offset: u64) -> String {
        match (limit, offset) {
            (None, 0) => String::new(),
            (Some(n), 0) => format!(" LIMIT {n}"),
            (Some(n), m) => format!(" LIMIT {n} OFFSET {m}"),
            (None, m) => format!(" OFFSET {m}"),
        }
    }

    /// The characters `LIKE` treats as wildcards here, escaped when a
    /// pattern must match text literally. Standard SQL: `%` and `_`; SQL
    /// Server adds `[`.
    fn like_wildcards(&self) -> &'static [char] {
        &['%', '_']
    }

    /// How to ask the planner how many rows a `SELECT` would return without
    /// running it: the prefix that turns the statement into a JSON plan
    /// (`"EXPLAIN (FORMAT JSON) "`) and the plan keys that hold the estimate,
    /// tried in order. `None` (the default): this database gives no estimates.
    fn explain_rows(&self) -> Option<(&'static str, &'static [&'static str])> {
        None
    }

    /// Build a `CREATE TABLE IF NOT EXISTS` statement.
    ///
    /// Default implementation uses [`Self::quote_identifier`],
    /// [`Self::col_type_ddl`], and [`Self::auto_increment_keyword`] — override
    /// only when the dialect needs something special (e.g. PostgreSQL `SERIAL`).
    fn create_table_sql(&self, table: &str, cols: &[ColumnDef]) -> String {
        // A composite key (several #[id] columns) must be declared once as a
        // table-level `PRIMARY KEY (a, b)`, not per-column (that is invalid SQL).
        let pk: Vec<&ColumnDef> = cols.iter().filter(|c| c.primary_key).collect();
        let composite = pk.len() > 1;

        let mut parts = Vec::new();
        for col in cols {
            let sql_type = self.column_ddl(col);
            let mut def = format!("{} {}", self.quote_identifier(col.name), sql_type);
            if col.primary_key {
                if composite {
                    // Columns are NOT NULL; the key itself is declared below.
                    def.push_str(" NOT NULL");
                } else {
                    def.push_str(" PRIMARY KEY");
                    let ai = self.auto_increment_keyword();
                    if col.auto && !ai.is_empty() {
                        def.push(' ');
                        def.push_str(ai);
                    }
                }
            } else {
                let text = matches!(col.col_type, ColumnType::Text | ColumnType::Unknown | ColumnType::Binary);
                if !col.nullable && !(text && self.empty_string_is_null()) {
                    def.push_str(" NOT NULL");
                }
                if col.unique {
                    def.push_str(" UNIQUE");
                }
            }
            parts.push(def);
        }
        if composite {
            let names: Vec<String> = pk.iter().map(|c| self.quote_identifier(c.name)).collect();
            parts.push(format!("PRIMARY KEY ({})", names.join(", ")));
        }
        format!(
            "CREATE TABLE IF NOT EXISTS {} (\n  {}\n)",
            self.quote_identifier(table),
            parts.join(",\n  ")
        )
    }

    /// Build a `SELECT col1, col2, … FROM table` statement (no WHERE).
    fn select_all_sql(&self, table: &str, cols: &[ColumnDef]) -> String {
        let col_list: Vec<String> = cols
            .iter()
            .map(|c| self.quote_identifier(c.name))
            .collect();
        format!(
            "SELECT {} FROM {}",
            col_list.join(", "),
            self.quote_identifier(table)
        )
    }

    /// Build an `INSERT INTO … VALUES (?, ?, …)` statement, skipping auto columns.
    fn insert_sql(&self, table: &str, cols: &[ColumnDef]) -> String {
        let writable: Vec<&ColumnDef> = cols.iter().filter(|c| !c.auto).collect();
        let names: Vec<String> = writable
            .iter()
            .map(|c| self.quote_identifier(c.name))
            .collect();
        let placeholders: Vec<String> = (1..=writable.len()).map(|i| self.placeholder(i)).collect();
        format!(
            "INSERT INTO {} ({}) VALUES ({})",
            self.quote_identifier(table),
            names.join(", "),
            placeholders.join(", ")
        )
    }

    /// Build an `UPDATE table SET col = ?, … WHERE pk = ?` statement.
    fn update_sql(&self, table: &str, cols: &[ColumnDef]) -> String {
        let pk = cols
            .iter()
            .find(|c| c.primary_key)
            .map(|c| c.name)
            .unwrap_or("id");
        let updatable: Vec<&ColumnDef> = cols.iter().filter(|c| !c.primary_key && !c.auto).collect();
        let assignments: Vec<String> = updatable
            .iter()
            .enumerate()
            .map(|(i, c)| {
                format!(
                    "{} = {}",
                    self.quote_identifier(c.name),
                    self.placeholder(i + 1)
                )
            })
            .collect();
        format!(
            "UPDATE {} SET {} WHERE {} = {}",
            self.quote_identifier(table),
            assignments.join(", "),
            self.quote_identifier(pk),
            self.placeholder(updatable.len() + 1)
        )
    }

    /// Build a `DELETE FROM table WHERE pk = ?` statement.
    fn delete_sql(&self, table: &str, pk_col: &str) -> String {
        format!(
            "DELETE FROM {} WHERE {} = {}",
            self.quote_identifier(table),
            self.quote_identifier(pk_col),
            self.placeholder(1)
        )
    }
}
