//! Declarative schema support (KEP-0009) for MySQL and MariaDB: catalog
//! introspection from `information_schema`, `ALTER` rendering, a scratch database for
//! resolving the schema file, and `GET_LOCK` as the schema lock.

use std::collections::BTreeMap;
use std::time::Duration;

use kernway_orm_core::error::OrmError;
use kernway_orm_sql::schema::{Change, Column, ForeignKey, Index, SchemaConn, SchemaModel, Table};
use kernway_orm_sql::{Param, SqlConn};

use crate::protocol::Conn;

/// `` `name` `` with backticks doubled.
fn q(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

fn text(v: &kernway_orm_sql::Value) -> Option<String> {
    v.to_text()
}

/// A random-enough suffix for a scratch database name.
fn suffix() -> String {
    use std::hash::{BuildHasher, RandomState};
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_nanos());
    format!("{:016x}", RandomState::new().hash_one((nanos, std::thread::current().id())))
}

/// A column's definition as `ALTER`/`CREATE` spell it.
fn column_def(c: &Column) -> String {
    let mut def = format!("{} {}", q(&c.name), c.sql_type);
    def.push_str(if c.nullable { " NULL" } else { " NOT NULL" });
    if let Some(d) = &c.default {
        def.push_str(" DEFAULT ");
        def.push_str(d);
    }
    if c.auto_increment {
        def.push_str(" AUTO_INCREMENT");
    }
    def
}

fn cols(names: &[String]) -> String {
    names.iter().map(|n| q(n)).collect::<Vec<_>>().join(", ")
}

fn fk_def(fk: &ForeignKey) -> String {
    let mut def = format!(
        "CONSTRAINT {} FOREIGN KEY ({}) REFERENCES {} ({})",
        q(&fk.name),
        cols(&fk.columns),
        q(&fk.ref_table),
        cols(&fk.ref_columns)
    );
    if let Some(action) = &fk.on_delete {
        def.push_str(" ON DELETE ");
        def.push_str(&action.to_ascii_uppercase());
    }
    def
}

fn create_index(table: &str, idx: &Index) -> String {
    format!("CREATE {}INDEX {} ON {} ({})", if idx.unique { "UNIQUE " } else { "" }, q(&idx.name), q(table), cols(&idx.columns))
}

/// The default as SQL to put after `DEFAULT`. MySQL's catalog stores a literal
/// unquoted and an expression flagged `DEFAULT_GENERATED`; MariaDB's stores SQL
/// already (`'abc'`, `0`, `current_timestamp()`, and `NULL` for no default).
fn default_sql(raw: Option<String>, extra: &str, mariadb: bool) -> Option<String> {
    let raw = raw?;
    if mariadb {
        return (!raw.eq_ignore_ascii_case("null")).then_some(raw);
    }
    if extra.contains("default_generated") {
        let upper = raw.to_ascii_uppercase();
        return Some(if upper.starts_with("CURRENT_TIMESTAMP") || upper.starts_with("NOW(") { raw } else { format!("({raw})") });
    }
    Some(format!("'{}'", raw.replace('\\', "\\\\").replace('\'', "''")))
}

impl SchemaConn for Conn {
    async fn introspect(&mut self, namespace: Option<&str>) -> Result<SchemaModel, OrmError> {
        let db = match namespace {
            Some(ns) => ns.to_string(),
            None => SqlConn::query_rows(self, "SELECT DATABASE()", &[])
                .await?
                .rows
                .first()
                .and_then(|r| r.first())
                .and_then(text)
                .ok_or_else(|| OrmError::Query("no current database to introspect".into()))?,
        };
        let version = SqlConn::query_rows(self, "SELECT VERSION()", &[]).await?;
        let mariadb = version.rows.first().and_then(|r| r.first()).and_then(text).is_some_and(|v| v.to_ascii_lowercase().contains("mariadb"));
        let p = || [Param::Str(db.clone())];

        let mut model = SchemaModel::default();
        let tables = SqlConn::query_rows(self, "SELECT table_name FROM information_schema.tables WHERE table_schema = ? AND table_type = 'BASE TABLE'", &p()).await?;
        for row in &tables.rows {
            if let Some(name) = row.first().and_then(text) {
                model.tables.insert(name.clone(), Table { name, ..Table::default() });
            }
        }

        let columns = SqlConn::query_rows(
            self,
            "SELECT table_name, column_name, column_type, is_nullable, column_default, extra \
             FROM information_schema.columns WHERE table_schema = ? ORDER BY table_name, ordinal_position",
            &p(),
        )
        .await?;
        for row in &columns.rows {
            let get = |i: usize| row.get(i).and_then(text);
            let (Some(table), Some(name), Some(ty)) = (get(0), get(1), get(2)) else { continue };
            let extra = get(5).unwrap_or_default().to_ascii_lowercase();
            let mut sql_type = ty.to_ascii_lowercase();
            // `ON UPDATE CURRENT_TIMESTAMP` is part of what the column is.
            if let Some(at) = extra.find("on update ") {
                sql_type.push(' ');
                sql_type.push_str(&extra[at..]);
            }
            let column = Column {
                name,
                sql_type,
                nullable: get(3).is_some_and(|n| n.eq_ignore_ascii_case("yes")),
                default: default_sql(get(4), &extra, mariadb),
                auto_increment: extra.contains("auto_increment"),
                renamed_from: None,
            };
            if let Some(t) = model.tables.get_mut(&table) {
                t.columns.push(column);
            }
        }

        let stats = SqlConn::query_rows(
            self,
            "SELECT table_name, index_name, non_unique, column_name \
             FROM information_schema.statistics WHERE table_schema = ? ORDER BY table_name, index_name, seq_in_index",
            &p(),
        )
        .await?;
        for row in &stats.rows {
            let get = |i: usize| row.get(i).and_then(text);
            let (Some(table), Some(index), Some(column)) = (get(0), get(1), get(3)) else { continue };
            let unique = row.get(2).and_then(kernway_orm_sql::Value::as_i64) == Some(0);
            let Some(t) = model.tables.get_mut(&table) else { continue };
            if index == "PRIMARY" {
                t.primary_key.push(column);
            } else {
                t.indexes.entry(index.clone()).or_insert_with(|| Index { name: index, columns: Vec::new(), unique }).columns.push(column);
            }
        }

        let fks = SqlConn::query_rows(
            self,
            "SELECT k.table_name, k.constraint_name, k.column_name, k.referenced_table_name, k.referenced_column_name, r.delete_rule \
             FROM information_schema.key_column_usage k \
             JOIN information_schema.referential_constraints r \
               ON r.constraint_schema = k.constraint_schema AND r.constraint_name = k.constraint_name AND r.table_name = k.table_name \
             WHERE k.table_schema = ? AND k.referenced_table_name IS NOT NULL \
             ORDER BY k.table_name, k.constraint_name, k.ordinal_position",
            &p(),
        )
        .await?;
        let mut by_name: BTreeMap<(String, String), ForeignKey> = BTreeMap::new();
        for row in &fks.rows {
            let get = |i: usize| row.get(i).and_then(text);
            let (Some(table), Some(name), Some(column), Some(ref_table), Some(ref_column)) = (get(0), get(1), get(2), get(3), get(4)) else { continue };
            let rule = get(5).unwrap_or_default().to_ascii_lowercase();
            let fk = by_name.entry((table, name.clone())).or_insert_with(|| ForeignKey {
                name,
                ref_table,
                on_delete: (!matches!(rule.as_str(), "" | "restrict" | "no action")).then_some(rule),
                ..ForeignKey::default()
            });
            fk.columns.push(column);
            fk.ref_columns.push(ref_column);
        }
        for ((table, name), fk) in by_name {
            if let Some(t) = model.tables.get_mut(&table) {
                // InnoDB creates an index for a foreign key that has none, named after
                // the constraint. It comes and goes with the key, so it is not part
                // of the schema the file describes.
                if t.indexes.get(&name).is_some_and(|i| i.columns.starts_with(&fk.columns) && !i.unique) {
                    t.indexes.remove(&name);
                }
                t.foreign_keys.insert(name, fk);
            }
        }
        Ok(model)
    }

    async fn create_scratch(&mut self, prefix: &str) -> Result<String, OrmError> {
        let name = format!("{prefix}{}", suffix());
        SqlConn::execute(self, &format!("CREATE DATABASE {}", q(&name)), &[]).await?;
        Ok(name)
    }

    async fn run_in(&mut self, namespace: &str, script: &str) -> Result<(), OrmError> {
        let current = SqlConn::query_rows(self, "SELECT DATABASE()", &[]).await?.rows.first().and_then(|r| r.first()).and_then(text);
        SqlConn::execute(self, &format!("USE {}", q(namespace)), &[]).await?;
        let ran = SqlConn::execute_script(self, script).await;
        if let Some(db) = current {
            SqlConn::execute(self, &format!("USE {}", q(&db)), &[]).await?;
        }
        ran
    }

    async fn drop_scratch(&mut self, namespace: &str) -> Result<(), OrmError> {
        SqlConn::execute(self, &format!("DROP DATABASE IF EXISTS {}", q(namespace)), &[]).await.map(|_| ())
    }

    async fn acquire_schema_lock(&mut self, timeout: Duration) -> Result<bool, OrmError> {
        // GET_LOCK names are server-wide: carry the database name.
        let got = SqlConn::query_rows(self, "SELECT GET_LOCK(CONCAT(DATABASE(), '.kw_schema'), ?)", &[Param::Int(i64::try_from(timeout.as_secs()).unwrap_or(i64::MAX))]).await?;
        Ok(got.rows.first().and_then(|r| r.first()).and_then(kernway_orm_sql::Value::as_i64) == Some(1))
    }

    async fn release_schema_lock(&mut self) -> Result<(), OrmError> {
        SqlConn::query_rows(self, "SELECT RELEASE_LOCK(CONCAT(DATABASE(), '.kw_schema'))", &[]).await.map(|_| ())
    }

    fn render(change: &Change, _desired: &SchemaModel, _actual: &SchemaModel) -> Vec<String> {
        match change {
            Change::CreateTable(t) => {
                let mut parts: Vec<String> = t.columns.iter().map(column_def).collect();
                if !t.primary_key.is_empty() {
                    parts.push(format!("PRIMARY KEY ({})", cols(&t.primary_key)));
                }
                vec![format!("CREATE TABLE {} (\n  {}\n)", q(&t.name), parts.join(",\n  "))]
            }
            Change::AddColumn { table, column } => vec![format!("ALTER TABLE {} ADD COLUMN {}", q(table), column_def(column))],
            Change::RenameColumn { table, from, to } => vec![format!("ALTER TABLE {} CHANGE COLUMN {} {}", q(table), q(&from.name), column_def(to))],
            Change::AlterColumn { table, to, .. } => vec![format!("ALTER TABLE {} MODIFY COLUMN {}", q(table), column_def(to))],
            Change::CreateIndex { table, index } => vec![create_index(table, index)],
            Change::RecreateIndex { table, index } => vec![format!("DROP INDEX {} ON {}", q(&index.name), q(table)), create_index(table, index)],
            Change::AddForeignKey { table, fk, .. } => vec![format!("ALTER TABLE {} ADD {}", q(table), fk_def(fk))],
            Change::RecreateForeignKey { table, fk } => vec![
                format!("ALTER TABLE {} DROP FOREIGN KEY {}", q(table), q(&fk.name)),
                format!("ALTER TABLE {} ADD {}", q(table), fk_def(fk)),
            ],
            Change::DropIndex { table, name } => vec![format!("DROP INDEX {} ON {}", q(name), q(table))],
            Change::DropForeignKey { table, name } => vec![format!("ALTER TABLE {} DROP FOREIGN KEY {}", q(table), q(name))],
            Change::DropColumn { table, column } => vec![format!("ALTER TABLE {} DROP COLUMN {}", q(table), q(column))],
            Change::DropTable(t) => vec![format!("DROP TABLE {}", q(t))],
            Change::ChangePrimaryKey { table, to, .. } => {
                let add = if to.is_empty() { String::new() } else { format!(", ADD PRIMARY KEY ({})", cols(to)) };
                vec![format!("ALTER TABLE {} DROP PRIMARY KEY{add}", q(table))]
            }
        }
    }

    fn transactional_ddl() -> bool {
        false
    }

    fn history_ddl() -> &'static str {
        "CREATE TABLE IF NOT EXISTS kw_schema_history (\
           id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, \
           kind VARCHAR(16) NOT NULL, \
           name VARCHAR(200) NOT NULL, \
           statements LONGTEXT NOT NULL, \
           applied_at BIGINT NOT NULL, \
           duration_ms BIGINT NOT NULL)"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_rendered_as_sql() {
        assert_eq!(default_sql(Some("abc".into()), "", false).as_deref(), Some("'abc'"));
        assert_eq!(default_sql(Some("it's".into()), "", false).as_deref(), Some("'it''s'"));
        assert_eq!(default_sql(Some("CURRENT_TIMESTAMP".into()), "default_generated", false).as_deref(), Some("CURRENT_TIMESTAMP"));
        assert_eq!(default_sql(Some("uuid()".into()), "default_generated", false).as_deref(), Some("(uuid())"));
        assert_eq!(default_sql(None, "", false), None);
        assert_eq!(default_sql(Some("'abc'".into()), "", true).as_deref(), Some("'abc'"));
        assert_eq!(default_sql(Some("NULL".into()), "", true), None);
    }

    #[test]
    fn changes_render_to_mysql() {
        let c = Column { name: "pin".into(), sql_type: "varchar(8)".into(), nullable: true, ..Column::default() };
        assert_eq!(<Conn as SchemaConn>::render(&Change::AddColumn { table: "staff".into(), column: c.clone() }, &SchemaModel::default(), &SchemaModel::default()), ["ALTER TABLE `staff` ADD COLUMN `pin` varchar(8) NULL"]);
        assert_eq!(
            <Conn as SchemaConn>::render(&Change::RenameColumn { table: "staff".into(), from: Column { name: "code".into(), ..c.clone() }, to: c }, &SchemaModel::default(), &SchemaModel::default()),
            ["ALTER TABLE `staff` CHANGE COLUMN `code` `pin` varchar(8) NULL"]
        );
        let idx = Index { name: "ix".into(), columns: vec!["a".into(), "b".into()], unique: true };
        assert_eq!(<Conn as SchemaConn>::render(&Change::RecreateIndex { table: "t".into(), index: idx }, &SchemaModel::default(), &SchemaModel::default()), ["DROP INDEX `ix` ON `t`", "CREATE UNIQUE INDEX `ix` ON `t` (`a`, `b`)"]);
    }
}
