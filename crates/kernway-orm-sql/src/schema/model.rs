//! The schema model both sides of a diff are read into (KEP-0009).

use std::collections::BTreeMap;

/// A database's tables, by name.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SchemaModel {
    /// Tables by name.
    pub tables: BTreeMap<String, Table>,
}

/// One table.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Table {
    /// Table name.
    pub name: String,
    /// Columns in declaration order.
    pub columns: Vec<Column>,
    /// Primary-key column names, in key order (empty: no primary key).
    pub primary_key: Vec<String>,
    /// Secondary indexes (unique or not) by name, excluding the primary key.
    pub indexes: BTreeMap<String, Index>,
    /// Foreign keys by constraint name.
    pub foreign_keys: BTreeMap<String, ForeignKey>,
}

impl Table {
    /// The column named `name`.
    #[must_use]
    pub fn column(&self, name: &str) -> Option<&Column> {
        self.columns.iter().find(|c| c.name == name)
    }
}

/// One column, as the database reports it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Column {
    /// Column name.
    pub name: String,
    /// The full type as the catalog spells it, lowercased (`varchar(100)`,
    /// `bigint`, `decimal(10,2)`).
    pub sql_type: String,
    /// Whether NULL is allowed.
    pub nullable: bool,
    /// The default expression as the catalog spells it, if any.
    pub default: Option<String>,
    /// Whether the database generates the value (auto-increment / identity).
    pub auto_increment: bool,
    /// From a `-- kw: renamed-from <old>` hint in the schema file: the column's
    /// previous name. Only ever set on the desired side.
    pub renamed_from: Option<String>,
}

/// A secondary index.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Index {
    /// Index name.
    pub name: String,
    /// Indexed columns, in order.
    pub columns: Vec<String>,
    /// Whether it enforces uniqueness.
    pub unique: bool,
}

/// A foreign-key constraint.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ForeignKey {
    /// Constraint name.
    pub name: String,
    /// Referencing columns, in order.
    pub columns: Vec<String>,
    /// Referenced table.
    pub ref_table: String,
    /// Referenced columns, in order.
    pub ref_columns: Vec<String>,
    /// `ON DELETE` action as the catalog spells it (`cascade`, `set null`, …), if any
    /// other than the default.
    pub on_delete: Option<String>,
}

/// Read `-- kw: renamed-from <old>` hints out of a schema file: `(table, new column,
/// old column)` for each. The hint sits on the column's own line, inside its
/// `CREATE TABLE` (the only place the file's text, not the database, is consulted).
#[must_use]
pub fn rename_hints(schema_sql: &str) -> Vec<(String, String, String)> {
    let mut hints = Vec::new();
    let mut table: Option<String> = None;
    for line in schema_sql.lines() {
        let lower = line.to_ascii_lowercase();
        if let Some(rest) = lower.trim_start().strip_prefix("create table") {
            let rest = rest.trim_start().trim_start_matches("if not exists").trim_start();
            table = first_identifier(&line[line.len() - rest.len()..]);
            continue;
        }
        let Some(at) = lower.find("kw: renamed-from") else { continue };
        let (Some(table), Some(new)) = (table.clone(), first_identifier(&line[..at])) else { continue };
        let old = first_identifier(&line[at + "kw: renamed-from".len()..]);
        if let Some(old) = old {
            hints.push((table, new, old));
        }
    }
    hints
}

/// The first identifier in `s`, unquoted (backticks, double quotes, brackets).
fn first_identifier(s: &str) -> Option<String> {
    let s = s.trim_start().trim_start_matches(['`', '"', '[']);
    let ident: String = s.chars().take_while(|c| c.is_alphanumeric() || *c == '_' || *c == '$').collect();
    (!ident.is_empty()).then(|| ident.to_ascii_lowercase())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rename_hints_are_found_per_table() {
        let sql = "
            CREATE TABLE IF NOT EXISTS staff (
              id BIGINT NOT NULL PRIMARY KEY,
              phone_number VARCHAR(20) NULL,   -- kw: renamed-from phone
              `display` VARCHAR(50) -- KW: renamed-from nick
            );
            create table \"orders\" (
              total_cents BIGINT NOT NULL -- kw: renamed-from total
            );
            -- a stray kw: renamed-from outside any column means nothing useful
        ";
        assert_eq!(
            rename_hints(sql),
            vec![
                ("staff".into(), "phone_number".into(), "phone".into()),
                ("staff".into(), "display".into(), "nick".into()),
                ("orders".into(), "total_cents".into(), "total".into()),
            ]
        );
    }
}
