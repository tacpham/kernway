//! MySQL SQL dialect.

use kernway_orm_core::{dialect::SqlDialect, entity::{ColumnDef, ColumnType}};

/// MySQL SQL dialect adapter.
pub struct MySqlDialect;

impl SqlDialect for MySqlDialect {
    fn name(&self) -> &'static str {
        "mysql"
    }

    fn placeholder(&self, _index: usize) -> String {
        "?".to_string()
    }

    fn auto_increment_keyword(&self) -> &'static str {
        "AUTO_INCREMENT"
    }

    /// The protocol counts parameters in 16 bits.
    fn max_bind_params(&self) -> usize {
        65_535
    }

    fn supports_returning(&self) -> bool {
        false
    }

    fn quote_identifier(&self, name: &str) -> String {
        format!("`{}`", name)
    }

    /// Text keys and unique columns become `VARCHAR(255)`: MySQL cannot index
    /// an unbounded `LONGTEXT` without a prefix length.
    fn column_ddl(&self, col: &ColumnDef) -> String {
        let text = matches!(col.col_type, ColumnType::Text | ColumnType::Unknown);
        if text && (col.primary_key || col.unique) {
            "VARCHAR(255)".to_string()
        } else {
            self.col_type_ddl(&col.col_type).to_string()
        }
    }

    fn col_type_ddl(&self, col_type: &ColumnType) -> &'static str {
        match col_type {
            ColumnType::Integer => "INT",
            ColumnType::BigInt => "BIGINT",
            ColumnType::Boolean => "TINYINT(1)",
            ColumnType::Float => "DOUBLE",
            ColumnType::Text | ColumnType::Unknown => "LONGTEXT",
            ColumnType::Timestamp => "DATETIME",
            ColumnType::Json => "JSON",
            ColumnType::Binary => "LONGBLOB",
        }
    }

    fn lock_for_update_suffix(&self) -> &'static str {
        "FOR UPDATE"
    }

    /// `rows_produced_per_join` (JSON plan format 1, the default);
    /// `estimated_rows` (format 2, MySQL 9).
    fn explain_rows(&self) -> Option<(&'static str, &'static [&'static str])> {
        // MariaDB's JSON plan has neither MySQL key; its estimate is `rows`.
        Some(("EXPLAIN FORMAT=JSON ", &["rows_produced_per_join", "estimated_rows", "rows"]))
    }

    /// MySQL has no `OFFSET` without `LIMIT`; the documented idiom is the
    /// largest row count.
    fn limit_offset(&self, limit: Option<u64>, offset: u64) -> String {
        match (limit, offset) {
            (None, 0) => String::new(),
            (Some(n), 0) => format!(" LIMIT {n}"),
            (n, m) => format!(" LIMIT {} OFFSET {m}", n.unwrap_or(u64::MAX)),
        }
    }
}
