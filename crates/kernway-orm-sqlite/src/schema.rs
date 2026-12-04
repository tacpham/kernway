//! Declarative schema support (KEP-0009) for SQLite: catalog introspection from
//! the `pragma_*` table-valued functions, `ALTER TABLE` rendering, and a schema lock
//! held on a small side file.
//!
//! # Resolving the schema file
//!
//! SQLite has no way to make an unqualified `CREATE TABLE` land anywhere but `main`,
//! so the schema file is resolved in a database of its own:
//! [`SchemaSync::prepare`](kernway_orm_sql::schema::SchemaSync::prepare) must be given
//! a connector to an **empty** database — normally a fresh in-memory one — and
//! [`plan`](kernway_orm_sql::schema::SchemaSync::plan) /
//! [`apply`](kernway_orm_sql::schema::SchemaSync::apply) the real database's:
//!
//! ```rust,ignore
//! let sync = SchemaSync::new(include_str!("../db/schema.sql"));
//! let desired = sync.prepare(&SqliteConnect(SqliteConfig::memory())).await?;
//! sync.apply(&desired, &SqliteConnect(SqliteConfig::file("shop.db"))).await?;
//! ```
//!
//! `create_scratch` refuses a database that already holds anything, so the real
//! database can never be used (and emptied) as the scratch by mistake; the scratch's
//! tables are dropped again afterwards, so a temp file can be reused.
//!
//! # The schema lock
//!
//! The runner reads the database, then applies under the lock — and SQLite's own
//! write lock cannot serve, because the lock must be held by one connection while
//! another one does the work. The lock is therefore a write transaction on a side
//! database next to the real one (`<file>-kwlock`, attached as `kw_lock`): the first
//! instance holds it open, the others wait in SQLite's busy handler for up to the
//! lock timeout. The operating system drops the lock with the process, so a crashed
//! instance never leaves it stuck. The side file stays empty and may be deleted
//! while nothing syncs.
//!
//! An in-memory database has no file to put a side database next to; its lock is a
//! row in its own `kw_schema_lock` table, polled for. It lives and dies with the
//! process like the database itself, but a sync abandoned mid-way (its future
//! dropped) leaves the row behind until that `kw_schema_lock` row is deleted.
//!
//! # What SQLite cannot do in place: the table rebuild
//!
//! SQLite's `ALTER TABLE` adds, renames and drops columns and renames tables. Every
//! other change — a column's type, nullability or default; adding, replacing or
//! dropping a foreign key; the primary key; a rename that also changes the column;
//! a column `ADD COLUMN` refuses (NOT NULL without a default, a default that is
//! not a constant, a rowid alias); dropping a key, indexed or referencing column —
//! rebuilds the table, once per table however many of its changes the plan holds,
//! following <https://www.sqlite.org/lang_altertable.html#otheralter>:
//!
//! 1. `CREATE TABLE "_kw_new_<t>"` in the new shape (keys and foreign keys inline);
//! 2. copy the rows of the columns both shapes have (a renamed column from its old
//!    name);
//! 3. `DROP TABLE <t>`, then rename the new table to `<t>` (with
//!    `legacy_alter_table` on, so views and triggers naming `<t>` are left alone);
//! 4. create the table's indexes;
//! 5. after every change of the run, `foreign_key_check` on the rebuilt tables and
//!    the tables referencing them; a violation fails the run.
//!
//! The new shape is the database's table with the plan's changes to it made — only
//! those, so a held-back change (a column drop not yet allowed) is not slipped in by
//! the rebuild. Changes SQLite does in place on a table that is rebuilt are part of
//! the rebuild, not run separately.
//!
//! Foreign keys must be off while the old table is dropped, or rows referencing it
//! would be cascaded away; `PRAGMA foreign_keys` cannot change inside a transaction,
//! so a plan with a rebuild switches it off in `before_transaction`, which the runner
//! runs before it begins. The run stays one transaction, rolled back whole on failure.
//! The work connection is the runner's own and is closed after the run. Triggers on a
//! rebuilt table are not modelled and are dropped with it.
//!
//! A foreign key of a table created in the same run is declared in its
//! `CREATE TABLE`, so its `add-foreign-key` renders nothing.
//!
//! # How the catalog maps to the model
//!
//! - Types are the declared type text, lowercased and whitespace-normalised
//!   (`VARCHAR (10)` → `varchar(10)`); SQLite keeps it as written.
//! - `auto_increment` marks the rowid alias (a lone `INTEGER PRIMARY KEY`), rendered
//!   back as `INTEGER PRIMARY KEY`. The `AUTOINCREMENT` keyword (rowids never
//!   reused) is not part of the model and is not re-created.
//! - A `UNIQUE` column or table constraint is reported as a unique index named
//!   `<table>_<columns>_key`, so it diffs against a `CREATE UNIQUE INDEX` of that
//!   name; dropping one that came from a constraint needs a rebuild.
//! - Foreign keys have no names in SQLite's catalog: a table-level
//!   `CONSTRAINT <name> FOREIGN KEY` keeps its name (read from the table's SQL);
//!   any other is named `fk_<table>_<columns>`.
//! - Not modelled, so neither diffed nor re-created: partial and expression
//!   indexes, `CHECK` constraints, collations, generated columns, `WITHOUT ROWID` /
//!   `STRICT`, `ON UPDATE` actions, virtual tables (and their shadow tables), views
//!   and triggers.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use kernway_orm_core::error::OrmError;
use kernway_orm_sql::schema::{Change, Column, ForeignKey, Index, SchemaConn, SchemaModel, Table};
use kernway_orm_sql::{Param, SqlConn, Value};

use crate::SqliteConn;

/// The schema the scratch is resolved in (SQLite's only target for unqualified DDL).
const SCRATCH: &str = "main";

/// The alias the lock's side database is attached under.
const LOCK_DB: &str = "kw_lock";

/// The temporary table holding this connection's row-lock token.
const ROW_TOKEN: &str = "kw_schema_lock_token";

/// A token unique to one lock holder.
fn token() -> String {
    use std::hash::{BuildHasher, RandomState};
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_nanos());
    format!("{:016x}", RandomState::new().hash_one((nanos, std::thread::current().id())))
}

/// `"name"` with double quotes doubled.
fn q(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// `'text'` with single quotes doubled.
fn lit(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

fn text(v: &Value) -> Option<String> {
    v.to_text()
}

/// A declared type as the model spells it: lowercased, runs of whitespace as one
/// space, none around parentheses and commas (`DECIMAL ( 10, 2 )` → `decimal(10,2)`).
fn normalise_type(t: &str) -> String {
    let mut s = t.split_whitespace().collect::<Vec<_>>().join(" ").to_ascii_lowercase();
    for (from, to) in [(" (", "("), ("( ", "("), (" )", ")"), (" ,", ","), (", ", ",")] {
        while s.contains(from) {
            s = s.replace(from, to);
        }
    }
    s
}

/// Whether `d` (a default as `pragma_table_info` reports it) can follow `DEFAULT`
/// bare; anything else is an expression and goes in parentheses (the catalog
/// reports `DEFAULT (expr)` without them).
fn is_literal(d: &str) -> bool {
    let d = d.trim();
    let upper = d.to_ascii_uppercase();
    if matches!(upper.as_str(), "NULL" | "TRUE" | "FALSE" | "CURRENT_TIME" | "CURRENT_DATE" | "CURRENT_TIMESTAMP") {
        return true;
    }
    let quoted = |s: &str| s.len() >= 2 && s.starts_with('\'') && s.ends_with('\'') && !s[1..s.len() - 1].replace("''", "").contains('\'');
    if quoted(d) || ((upper.starts_with("X'")) && quoted(&d[1..])) {
        return true;
    }
    let num = d.strip_prefix(['-', '+']).unwrap_or(d);
    !num.is_empty()
        && (num.parse::<f64>().is_ok() && num.chars().all(|c| c.is_ascii_digit() || matches!(c, '.' | 'e' | 'E' | '-' | '+'))
            || num.strip_prefix("0x").or_else(|| num.strip_prefix("0X")).is_some_and(|h| !h.is_empty() && h.chars().all(|c| c.is_ascii_hexdigit())))
}

fn default_sql(d: &str) -> String {
    if is_literal(d) {
        d.to_string()
    } else {
        format!("({d})")
    }
}

/// A column's definition as `CREATE TABLE` / `ADD COLUMN` spell it.
fn column_def(c: &Column) -> String {
    let mut def = q(&c.name);
    if !c.sql_type.is_empty() {
        def.push(' ');
        def.push_str(&c.sql_type);
    }
    if !c.nullable {
        def.push_str(" NOT NULL");
    }
    if let Some(d) = &c.default {
        def.push_str(" DEFAULT ");
        def.push_str(&default_sql(d));
    }
    def
}

fn cols(names: &[String]) -> String {
    names.iter().map(|n| q(n)).collect::<Vec<_>>().join(", ")
}

fn fk_def(fk: &ForeignKey) -> String {
    let mut def = format!("CONSTRAINT {} FOREIGN KEY ({}) REFERENCES {} ({})", q(&fk.name), cols(&fk.columns), q(&fk.ref_table), cols(&fk.ref_columns));
    if let Some(action) = &fk.on_delete {
        def.push_str(" ON DELETE ");
        def.push_str(&action.to_ascii_uppercase());
    }
    def
}

fn create_table(t: &Table) -> String {
    // A lone auto-increment key is the rowid alias, which only `INTEGER PRIMARY KEY`
    // on the column itself (or its table-level twin) makes.
    let rowid = match t.primary_key.as_slice() {
        [only] => t.column(only).filter(|c| c.auto_increment).map(|c| c.name.clone()),
        _ => None,
    };
    let mut parts: Vec<String> = t
        .columns
        .iter()
        .map(|c| {
            if rowid.as_deref() == Some(c.name.as_str()) {
                let mut def = format!("{} INTEGER PRIMARY KEY", q(&c.name));
                if !c.nullable {
                    def.push_str(" NOT NULL");
                }
                if let Some(d) = &c.default {
                    def.push_str(" DEFAULT ");
                    def.push_str(&default_sql(d));
                }
                def
            } else {
                column_def(c)
            }
        })
        .collect();
    if rowid.is_none() && !t.primary_key.is_empty() {
        parts.push(format!("PRIMARY KEY ({})", cols(&t.primary_key)));
    }
    parts.extend(t.foreign_keys.values().map(fk_def));
    format!("CREATE TABLE {} (\n  {}\n)", q(&t.name), parts.join(",\n  "))
}

fn create_index(table: &str, idx: &Index) -> String {
    format!("CREATE {}INDEX {} ON {} ({})", if idx.unique { "UNIQUE " } else { "" }, q(&idx.name), q(table), cols(&idx.columns))
}

/// Statements that do nothing when `ok` (a SQL boolean) holds, and otherwise fail
/// with `why`: a temporary table whose named `CHECK` is the message.
fn guard(ok: &str, why: &str) -> Vec<String> {
    vec![
        format!("CREATE TEMP TABLE kw_schema_guard (ok INTEGER CONSTRAINT {} CHECK (ok))", q(&format!("kernway: {why}"))),
        format!("INSERT INTO temp.kw_schema_guard (ok) SELECT {ok}"),
        "DROP TABLE temp.kw_schema_guard".to_string(),
    ]
}

/// The prefix the rebuilt table is created under before it takes the old one's name.
const REBUILD_PREFIX: &str = "_kw_new_";

/// The table a change to an existing table belongs to (`None` for a new table).
fn table_of(change: &Change) -> Option<&str> {
    match change {
        Change::CreateTable(_) => None,
        Change::AddColumn { table, .. }
        | Change::RenameColumn { table, .. }
        | Change::AlterColumn { table, .. }
        | Change::CreateIndex { table, .. }
        | Change::RecreateIndex { table, .. }
        | Change::RecreateForeignKey { table, .. }
        | Change::DropIndex { table, .. }
        | Change::DropForeignKey { table, .. }
        | Change::DropColumn { table, .. }
        | Change::ChangePrimaryKey { table, .. } => Some(table),
        Change::AddForeignKey { table, new_table, .. } => (!new_table).then_some(table.as_str()),
        Change::DropTable(t) => Some(t),
    }
}

/// Whether `ADD COLUMN` can add `c` as it is: no rowid alias, and a default (needed
/// when NOT NULL) that is a constant — not `CURRENT_*`, not an expression.
fn addable_in_place(c: &Column) -> bool {
    let constant = |d: &str| is_literal(d) && !d.trim().to_ascii_uppercase().starts_with("CURRENT_");
    !c.auto_increment
        && match &c.default {
            Some(d) => constant(d),
            None => c.nullable,
        }
}

/// Whether SQLite's `ALTER TABLE` cannot make `change`, so its table is rebuilt.
fn needs_rebuild(change: &Change, actual: &SchemaModel) -> bool {
    match change {
        Change::AlterColumn { .. }
        | Change::RecreateForeignKey { .. }
        | Change::DropForeignKey { .. }
        | Change::ChangePrimaryKey { .. } => true,
        Change::AddForeignKey { new_table, .. } => !new_table,
        Change::RenameColumn { from, to, .. } => {
            from.sql_type != to.sql_type || from.nullable != to.nullable || from.default != to.default || from.auto_increment != to.auto_increment
        }
        Change::AddColumn { column, .. } => !addable_in_place(column),
        // `DROP COLUMN` refuses a key column, or one a foreign key or an index uses.
        Change::DropColumn { table, column } => actual.tables.get(table).is_some_and(|t| {
            t.primary_key.contains(column)
                || t.foreign_keys.values().any(|f| f.columns.contains(column))
                || t.indexes.values().any(|i| i.columns.contains(column))
        }),
        _ => false,
    }
}

/// The statement(s) for a change SQLite makes in place.
fn render_in_place(change: &Change) -> Vec<String> {
    match change {
        Change::CreateTable(t) => vec![create_table(t)],
        Change::AddColumn { table, column } => vec![format!("ALTER TABLE {} ADD COLUMN {}", q(table), column_def(column))],
        Change::RenameColumn { table, from, to } => vec![format!("ALTER TABLE {} RENAME COLUMN {} TO {}", q(table), q(&from.name), q(&to.name))],
        Change::CreateIndex { table, index } => vec![create_index(table, index)],
        Change::RecreateIndex { table, index } => vec![format!("DROP INDEX {}", q(&index.name)), create_index(table, index)],
        // Declared in the new table's `CREATE TABLE`.
        Change::AddForeignKey { new_table: true, .. } => Vec::new(),
        Change::DropIndex { name, .. } => vec![format!("DROP INDEX {}", q(name))],
        Change::DropColumn { table, column } => vec![format!("ALTER TABLE {} DROP COLUMN {}", q(table), q(column))],
        Change::DropTable(t) => vec![format!("DROP TABLE {}", q(t))],
        // Only reached through a rebuild; listed for completeness.
        Change::AlterColumn { .. } | Change::AddForeignKey { .. } | Change::RecreateForeignKey { .. } | Change::DropForeignKey { .. } | Change::ChangePrimaryKey { .. } => {
            Vec::new()
        }
    }
}

/// Rename column `from` to `to` everywhere the table names it.
fn rename_in(t: &mut Table, from: &str, to: &str) {
    let swap = |names: &mut Vec<String>| names.iter_mut().filter(|n| *n == from).for_each(|n| *n = to.to_string());
    swap(&mut t.primary_key);
    t.indexes.values_mut().for_each(|i| swap(&mut i.columns));
    t.foreign_keys.values_mut().for_each(|f| swap(&mut f.columns));
}

/// The table SQLite's documented rebuild (<https://www.sqlite.org/lang_altertable.html#otheralter>)
/// turns `name` into: the database's table with this plan's changes to it made —
/// and only those, so a held-back change (a column drop not yet allowed) is not
/// made by the rebuild either. Also returns, per target column, the old column its
/// rows are copied from.
fn rebuild_target(name: &str, changes: &[Change], desired: &SchemaModel, actual: &SchemaModel) -> Option<(Table, Vec<(String, String)>)> {
    let mut t = actual.tables.get(name)?.clone();
    let mut source: BTreeMap<String, String> = t.columns.iter().map(|c| (c.name.clone(), c.name.clone())).collect();
    for change in changes.iter().filter(|c| table_of(c) == Some(name)) {
        match change {
            Change::AddColumn { column, .. } => t.columns.push(column.clone()),
            Change::RenameColumn { from, to, .. } => {
                if let Some(c) = t.columns.iter_mut().find(|c| c.name == from.name) {
                    *c = Column { renamed_from: None, ..to.clone() };
                }
                if let Some(src) = source.remove(&from.name) {
                    source.insert(to.name.clone(), src);
                }
                rename_in(&mut t, &from.name, &to.name);
            }
            Change::AlterColumn { to, .. } => {
                if let Some(c) = t.columns.iter_mut().find(|c| c.name == to.name) {
                    *c = Column { renamed_from: None, ..to.clone() };
                }
            }
            Change::DropColumn { column, .. } => {
                t.columns.retain(|c| c.name != *column);
                source.remove(column);
            }
            Change::CreateIndex { index, .. } | Change::RecreateIndex { index, .. } => {
                t.indexes.insert(index.name.clone(), index.clone());
            }
            Change::DropIndex { name, .. } => {
                t.indexes.remove(name);
            }
            Change::AddForeignKey { fk, .. } | Change::RecreateForeignKey { fk, .. } => {
                t.foreign_keys.insert(fk.name.clone(), fk.clone());
            }
            Change::DropForeignKey { name, .. } => {
                t.foreign_keys.remove(name);
            }
            Change::ChangePrimaryKey { to, .. } => t.primary_key = to.clone(),
            Change::CreateTable(_) | Change::DropTable(_) => {}
        }
    }
    // Columns in the file's order; any the plan keeps but the file no longer has
    // (a held drop) after them.
    if let Some(want) = desired.tables.get(name) {
        let rank = |c: &Column| want.columns.iter().position(|w| w.name == c.name).unwrap_or(usize::MAX);
        t.columns.sort_by_key(rank);
    }
    let copy = t.columns.iter().filter_map(|c| source.get(&c.name).map(|src| (c.name.clone(), src.clone()))).collect();
    Some((t, copy))
}

/// One table's rebuild: create the new shape under a temporary name, copy the rows,
/// drop the old table, give the new one its name, create its indexes.
fn rebuild(name: &str, changes: &[Change], desired: &SchemaModel, actual: &SchemaModel) -> Vec<String> {
    let Some((target, copy)) = rebuild_target(name, changes, desired, actual) else {
        return Vec::new();
    };
    let temp = format!("{REBUILD_PREFIX}{name}");
    let mut out = vec![create_table(&Table { name: temp.clone(), ..target.clone() })];
    if !copy.is_empty() {
        let (to, from): (Vec<String>, Vec<String>) = copy.into_iter().unzip();
        out.push(format!("INSERT INTO {} ({}) SELECT {} FROM {}", q(&temp), cols(&to), cols(&from), q(name)));
    }
    out.push(format!("DROP TABLE {}", q(name)));
    // Views and triggers naming the table are left as written (they name it again
    // once the rename is done); foreign keys are off, so none is rewritten either.
    out.push("PRAGMA legacy_alter_table = ON".to_string());
    out.push(format!("ALTER TABLE {} RENAME TO {}", q(&temp), q(name)));
    out.push("PRAGMA legacy_alter_table = OFF".to_string());
    out.extend(target.indexes.values().map(|i| create_index(name, i)));
    out
}

/// Every change, in the plan's order; the tables SQLite cannot alter in place are
/// rebuilt instead, once each, where their first change stands.
/// The tables a plan rebuilds.
fn rebuilt_tables<'a>(changes: &'a [Change], actual: &SchemaModel) -> Vec<&'a str> {
    let mut names: Vec<&str> = changes.iter().filter(|c| needs_rebuild(c, actual)).filter_map(table_of).collect();
    names.sort_unstable();
    names.dedup();
    names
}

fn render_plan(changes: &[Change], desired: &SchemaModel, actual: &SchemaModel) -> Vec<String> {
    let rebuilt = rebuilt_tables(changes, actual);
    if rebuilt.is_empty() {
        return changes.iter().flat_map(render_in_place).collect();
    }
    // Foreign keys are off for this run (`before_transaction`), so dropping the old
    // table does not cascade to the rows that reference it; a check at the end proves
    // the rebuilt tables still satisfy every key.
    let mut out: Vec<String> = Vec::new();
    let mut done: Vec<&str> = Vec::new();
    for change in changes {
        match table_of(change) {
            Some(t) if rebuilt.contains(&t) => {
                if !done.contains(&t) {
                    done.push(t);
                    out.extend(rebuild(t, changes, desired, actual));
                }
            }
            _ => out.extend(render_in_place(change)),
        }
    }
    // Then the documented `foreign_key_check`: the rebuilt tables' rows against
    // their keys, and the rows of tables that reference them.
    let mut checked: Vec<&str> = rebuilt.clone();
    for (name, t) in &desired.tables {
        if t.foreign_keys.values().any(|f| rebuilt.contains(&f.ref_table.as_str())) && !checked.contains(&name.as_str()) && actual.tables.contains_key(name) {
            checked.push(name);
        }
    }
    for t in checked {
        out.extend(guard(
            &format!("NOT EXISTS (SELECT 1 FROM pragma_foreign_key_check({}))", lit(t)),
            &format!("after rebuilding, rows of {t} break a foreign key (PRAGMA foreign_key_check)"),
        ));
    }
    out
}

/// A lexical token of a `CREATE TABLE` statement, enough to find constraint names.
#[derive(Debug, PartialEq)]
enum Tok {
    /// A bare word or a quoted identifier, unquoted.
    Word(String),
    /// Any other single character (string literals become `'`).
    Punct(char),
}

fn tokens(sql: &str) -> Vec<Tok> {
    let mut out = Vec::new();
    let mut it = sql.chars().peekable();
    while let Some(c) = it.next() {
        match c {
            c if c.is_whitespace() => {}
            '-' if it.peek() == Some(&'-') => {
                for c in it.by_ref() {
                    if c == '\n' {
                        break;
                    }
                }
            }
            '/' if it.peek() == Some(&'*') => {
                it.next();
                let mut prev = ' ';
                for c in it.by_ref() {
                    if prev == '*' && c == '/' {
                        break;
                    }
                    prev = c;
                }
            }
            '"' | '`' | '[' | '\'' => {
                let close = if c == '[' { ']' } else { c };
                let mut s = String::new();
                while let Some(c) = it.next() {
                    if c == close {
                        if close != ']' && it.peek() == Some(&close) {
                            it.next();
                            s.push(c);
                            continue;
                        }
                        break;
                    }
                    s.push(c);
                }
                out.push(if c == '\'' { Tok::Punct('\'') } else { Tok::Word(s) });
            }
            c if c.is_alphanumeric() || c == '_' || c == '$' => {
                let mut s = String::from(c);
                while let Some(&n) = it.peek() {
                    if n.is_alphanumeric() || n == '_' || n == '$' {
                        s.push(n);
                        it.next();
                    } else {
                        break;
                    }
                }
                out.push(Tok::Word(s));
            }
            other => out.push(Tok::Punct(other)),
        }
    }
    out
}

/// Names given to table-level foreign keys in a `CREATE TABLE`
/// (`CONSTRAINT <name> FOREIGN KEY (<columns>)`): lowercased columns → name.
fn foreign_key_names(create_sql: &str) -> BTreeMap<Vec<String>, String> {
    let toks = tokens(create_sql);
    let word = |i: usize, w: &str| matches!(toks.get(i), Some(Tok::Word(s)) if s.eq_ignore_ascii_case(w));
    let mut names = BTreeMap::new();
    for i in 0..toks.len() {
        let (true, Some(Tok::Word(name))) = (word(i, "constraint"), toks.get(i + 1)) else { continue };
        if !(word(i + 2, "foreign") && word(i + 3, "key") && toks.get(i + 4) == Some(&Tok::Punct('('))) {
            continue;
        }
        let mut columns = Vec::new();
        for t in &toks[i + 5..] {
            match t {
                Tok::Word(c) => columns.push(c.to_ascii_lowercase()),
                Tok::Punct(',') => {}
                Tok::Punct(_) => break,
            }
        }
        names.entry(columns).or_insert_with(|| name.clone());
    }
    names
}

impl SqliteConn {
    /// The lock of a database without a file: a row in its own `kw_schema_lock`,
    /// polled for on the connection thread. This connection's token sits in a
    /// temporary table, so [`release_schema_lock`](SchemaConn::release_schema_lock)
    /// deletes only its own row.
    async fn acquire_row_lock(&mut self, timeout: Duration) -> Result<bool, OrmError> {
        SqlConn::execute(self, "CREATE TABLE IF NOT EXISTS main.kw_schema_lock (id INTEGER PRIMARY KEY, holder TEXT NOT NULL, acquired_at INTEGER NOT NULL)", &[])
            .await?;
        let token = token();
        SqlConn::execute(self, &format!("CREATE TEMP TABLE IF NOT EXISTS {ROW_TOKEN} (token TEXT NOT NULL)"), &[]).await?;
        SqlConn::execute(self, &format!("DELETE FROM temp.{ROW_TOKEN}"), &[]).await?;
        SqlConn::execute(self, &format!("INSERT INTO temp.{ROW_TOKEN} (token) VALUES (?1)"), &[Param::Str(token.clone())]).await?;
        let got = self
            .run(move |ctx| {
                let deadline = Instant::now() + timeout;
                let insert = "INSERT INTO main.kw_schema_lock (id, holder, acquired_at) VALUES (1, ?1, unixepoch())";
                loop {
                    match ctx.execute(insert, &[Param::Str(token.clone())]) {
                        Ok(_) => return Ok(true),
                        Err(e) if matches!(e, OrmError::UniqueViolation { .. }) || is_busy(&e) => {
                            if Instant::now() >= deadline {
                                return Ok(false);
                            }
                            std::thread::sleep(Duration::from_millis(5));
                        }
                        Err(e) => return Err(e),
                    }
                }
            })
            .await;
        if !matches!(got, Ok(true)) {
            SqlConn::execute(self, &format!("DROP TABLE IF EXISTS temp.{ROW_TOKEN}"), &[]).await?;
        }
        got
    }

    async fn rows(&mut self, sql: &str, params: &[Param]) -> Result<Vec<Vec<Value>>, OrmError> {
        Ok(SqlConn::query_rows(self, sql, params).await?.rows)
    }

    async fn primary_key(&mut self, schema: &str, table: &str) -> Result<Vec<String>, OrmError> {
        let rows = self
            .rows("SELECT name FROM pragma_table_info(?1, ?2) WHERE pk > 0 ORDER BY pk", &[Param::Str(table.into()), Param::Str(schema.into())])
            .await?;
        Ok(rows.iter().filter_map(|r| r.first().and_then(text)).collect())
    }

    async fn introspect_table(&mut self, schema: &str, name: &str, rowid_table: bool) -> Result<Table, OrmError> {
        let p = || [Param::Str(name.into()), Param::Str(schema.into())];
        let mut table = Table { name: name.to_string(), ..Table::default() };

        let columns = self.rows("SELECT name, type, \"notnull\", dflt_value, pk FROM pragma_table_info(?1, ?2) ORDER BY cid", &p()).await?;
        let mut pk: Vec<(i64, String)> = Vec::new();
        for row in &columns {
            let get = |i: usize| row.get(i).and_then(text);
            let Some(col) = get(0) else { continue };
            let position = row.get(4).and_then(Value::as_i64).unwrap_or(0);
            if position > 0 {
                pk.push((position, col.clone()));
            }
            table.columns.push(Column {
                name: col,
                sql_type: normalise_type(&get(1).unwrap_or_default()),
                nullable: row.get(2).and_then(Value::as_i64) == Some(0),
                default: get(3),
                auto_increment: false,
                renamed_from: None,
            });
        }
        pk.sort();
        table.primary_key = pk.into_iter().map(|(_, c)| c).collect();
        // The rowid alias: exactly `INTEGER` (not `INT`, not `BIGINT`) as the sole key.
        if let ([only], true) = (table.primary_key.as_slice(), rowid_table) {
            let only = only.clone();
            if let Some(c) = table.columns.iter_mut().find(|c| c.name == only && c.sql_type == "integer") {
                c.auto_increment = true;
            }
        }

        let indexes = self.rows("SELECT name, \"unique\", origin, partial FROM pragma_index_list(?1, ?2)", &p()).await?;
        for row in &indexes {
            let get = |i: usize| row.get(i).and_then(text);
            let (Some(index), Some(origin)) = (get(0), get(2)) else { continue };
            if origin == "pk" || row.get(3).and_then(Value::as_i64) == Some(1) {
                continue;
            }
            let info = self.rows("SELECT name FROM pragma_index_info(?1, ?2) ORDER BY seqno", &[Param::Str(index.clone()), Param::Str(schema.into())]).await?;
            let columns: Option<Vec<String>> = info.iter().map(|r| r.first().and_then(text)).collect();
            // An expression index has a column without a name.
            let Some(columns) = columns else { continue };
            let index = if origin == "u" { format!("{name}_{}_key", columns.join("_")) } else { index };
            let unique = row.get(1).and_then(Value::as_i64) == Some(1);
            table.indexes.insert(index.clone(), Index { name: index, columns, unique });
        }

        let fks = self.rows("SELECT id, \"table\", \"from\", \"to\", on_delete FROM pragma_foreign_key_list(?1, ?2) ORDER BY id, seq", &p()).await?;
        let mut by_id: BTreeMap<i64, ForeignKey> = BTreeMap::new();
        let mut unresolved: Vec<i64> = Vec::new();
        for row in &fks {
            let get = |i: usize| row.get(i).and_then(text);
            let (Some(id), Some(ref_table), Some(from)) = (row.first().and_then(Value::as_i64), get(1), get(2)) else { continue };
            let rule = get(4).unwrap_or_default().to_ascii_lowercase();
            let fk = by_id.entry(id).or_insert_with(|| ForeignKey {
                ref_table,
                on_delete: (!matches!(rule.as_str(), "" | "no action")).then_some(rule),
                ..ForeignKey::default()
            });
            fk.columns.push(from);
            match get(3) {
                Some(to) => fk.ref_columns.push(to),
                // `REFERENCES parent` without columns: the parent's primary key.
                None if !unresolved.contains(&id) => unresolved.push(id),
                None => {}
            }
        }
        for id in unresolved {
            if let Some(fk) = by_id.get_mut(&id) {
                fk.ref_columns = self.primary_key(schema, &fk.ref_table.clone()).await?;
            }
        }
        if !by_id.is_empty() {
            let sql = self
                .rows(&format!("SELECT sql FROM {}.sqlite_master WHERE type = 'table' AND name = ?1", q(schema)), &[Param::Str(name.into())])
                .await?
                .first()
                .and_then(|r| r.first())
                .and_then(text)
                .unwrap_or_default();
            let named = foreign_key_names(&sql);
            for mut fk in by_id.into_values() {
                let key: Vec<String> = fk.columns.iter().map(|c| c.to_ascii_lowercase()).collect();
                let mut fk_name = named.get(&key).cloned().unwrap_or_else(|| format!("fk_{name}_{}", fk.columns.join("_")));
                let base = fk_name.clone();
                let mut n = 2;
                while table.foreign_keys.contains_key(&fk_name) {
                    fk_name = format!("{base}_{n}");
                    n += 1;
                }
                fk.name = fk_name.clone();
                table.foreign_keys.insert(fk_name, fk);
            }
        }
        Ok(table)
    }
}

/// Whether `e` is SQLite giving up on a lock (busy timeout reached).
fn is_busy(e: &OrmError) -> bool {
    matches!(e, OrmError::Query(m) | OrmError::Connection(m) if m.contains("database is locked") || m.contains("database table is locked"))
}

impl SchemaConn for SqliteConn {
    async fn introspect(&mut self, namespace: Option<&str>) -> Result<SchemaModel, OrmError> {
        let schema = namespace.unwrap_or("main").to_string();
        let tables = self
            .rows(
                "SELECT name, wr FROM pragma_table_list WHERE schema = ?1 AND type = 'table' AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' ORDER BY name",
                &[Param::Str(schema.clone())],
            )
            .await?;
        let mut model = SchemaModel::default();
        for row in &tables {
            let Some(name) = row.first().and_then(text) else { continue };
            let rowid_table = row.get(1).and_then(Value::as_i64) == Some(0);
            let table = self.introspect_table(&schema, &name, rowid_table).await?;
            model.tables.insert(name, table);
        }
        Ok(model)
    }

    /// The scratch is this connection's own `main`, which must be empty: give
    /// [`SchemaSync::prepare`](kernway_orm_sql::schema::SchemaSync::prepare) a
    /// connector to a fresh in-memory database.
    async fn create_scratch(&mut self, _prefix: &str) -> Result<String, OrmError> {
        let used = self.rows("SELECT count(*) FROM main.sqlite_master WHERE name NOT LIKE 'sqlite\\_%' ESCAPE '\\'", &[]).await?;
        let n = used.first().and_then(|r| r.first()).and_then(Value::as_i64).unwrap_or(0);
        if n > 0 {
            return Err(OrmError::Query(format!(
                "the schema file is resolved in an empty database, and this one has {n} object(s): \
                 prepare SQLite against an empty in-memory database (SqliteConfig::memory())"
            )));
        }
        Ok(SCRATCH.to_string())
    }

    async fn run_in(&mut self, namespace: &str, script: &str) -> Result<(), OrmError> {
        if namespace != SCRATCH {
            return Err(OrmError::Query(format!("SQLite resolves the schema file in `main` only, not `{namespace}`")));
        }
        SqlConn::execute_script(self, script).await
    }

    /// Drops what [`run_in`](SchemaConn::run_in) made (views, then tables with
    /// their indexes and triggers), leaving the scratch empty for reuse.
    async fn drop_scratch(&mut self, namespace: &str) -> Result<(), OrmError> {
        if namespace != SCRATCH {
            return Ok(());
        }
        let objects = self
            .rows("SELECT type, name FROM main.sqlite_master WHERE type IN ('view', 'table') AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' ORDER BY type DESC", &[])
            .await?;
        for row in &objects {
            let (Some(kind), Some(name)) = (row.first().and_then(text), row.get(1).and_then(text)) else { continue };
            let kind = if kind == "view" { "VIEW" } else { "TABLE" };
            SqlConn::execute(self, &format!("DROP {kind} IF EXISTS main.{}", q(&name)), &[]).await?;
        }
        Ok(())
    }

    async fn acquire_schema_lock(&mut self, timeout: Duration) -> Result<bool, OrmError> {
        let file = self
            .rows("SELECT file FROM pragma_database_list WHERE name = 'main'", &[])
            .await?
            .first()
            .and_then(|r| r.first())
            .and_then(text)
            .unwrap_or_default();
        // An in-memory database (shared by a driver's connections) has no file to
        // put the side database next to.
        if file.is_empty() {
            return self.acquire_row_lock(timeout).await;
        }
        SqlConn::execute(self, &format!("ATTACH ?1 AS {LOCK_DB}"), &[Param::Str(format!("{file}-kwlock"))]).await?;
        let previous = self.rows("PRAGMA busy_timeout", &[]).await?.first().and_then(|r| r.first()).and_then(Value::as_i64).unwrap_or(0);
        let wait = i64::try_from(timeout.as_millis()).unwrap_or(i64::MAX).min(i64::from(i32::MAX));
        SqlConn::execute(self, &format!("PRAGMA busy_timeout = {wait}"), &[]).await?;
        // A deferred transaction writing only the side database: the write lock is
        // taken there, never on `main`, so the sync itself can write.
        let taken = async {
            SqlConn::execute(self, "BEGIN DEFERRED", &[]).await?;
            SqlConn::execute(self, &format!("CREATE TABLE IF NOT EXISTS {LOCK_DB}.kw_schema_lock (id INTEGER PRIMARY KEY)"), &[]).await?;
            SqlConn::execute(self, &format!("INSERT OR REPLACE INTO {LOCK_DB}.kw_schema_lock (id) VALUES (1)"), &[]).await
        }
        .await;
        SqlConn::execute(self, &format!("PRAGMA busy_timeout = {previous}"), &[]).await?;
        match taken {
            Ok(_) => Ok(true),
            Err(e) => {
                self.release_schema_lock().await?;
                if is_busy(&e) {
                    Ok(false)
                } else {
                    Err(e)
                }
            }
        }
    }

    async fn release_schema_lock(&mut self) -> Result<(), OrmError> {
        let attached = !self.rows(&format!("SELECT 1 FROM pragma_database_list WHERE name = '{LOCK_DB}'"), &[]).await?.is_empty();
        if attached {
            // Nothing to keep: rolling back drops the lock (the side file stays empty).
            if let Err(e) = SqlConn::execute(self, "ROLLBACK", &[]).await {
                if !matches!(&e, OrmError::Query(m) if m.contains("no transaction is active")) {
                    return Err(e);
                }
            }
            SqlConn::execute(self, &format!("DETACH {LOCK_DB}"), &[]).await?;
        }
        let row_lock = !self.rows(&format!("SELECT 1 FROM temp.sqlite_master WHERE name = '{ROW_TOKEN}'"), &[]).await?.is_empty();
        if row_lock {
            SqlConn::execute(self, &format!("DELETE FROM main.kw_schema_lock WHERE holder = (SELECT token FROM temp.{ROW_TOKEN})"), &[]).await?;
            SqlConn::execute(self, &format!("DROP TABLE temp.{ROW_TOKEN}"), &[]).await?;
        }
        Ok(())
    }

    /// [`render_all`](SchemaConn::render_all) of this one change.
    fn render(change: &Change, desired: &SchemaModel, actual: &SchemaModel) -> Vec<String> {
        render_plan(std::slice::from_ref(change), desired, actual)
    }

    /// The plan's changes; a table SQLite cannot alter in place (a column's type,
    /// nullability or default, a foreign key, the primary key, a column `ADD COLUMN`
    /// refuses) is rebuilt once with all of this plan's changes to it.
    fn render_all(changes: &[Change], desired: &SchemaModel, actual: &SchemaModel) -> Vec<String> {
        render_plan(changes, desired, actual)
    }

    fn before_transaction(changes: &[Change], _desired: &SchemaModel, actual: &SchemaModel) -> Vec<String> {
        // `PRAGMA foreign_keys` is a no-op inside a transaction; a rebuild's DROP of the
        // old table would otherwise cascade to the rows that reference it.
        if rebuilt_tables(changes, actual).is_empty() {
            Vec::new()
        } else {
            vec!["PRAGMA foreign_keys = OFF".to_string()]
        }
    }

    fn transactional_ddl() -> bool {
        true
    }

    fn history_ddl() -> &'static str {
        "CREATE TABLE IF NOT EXISTS kw_schema_history (\
           id INTEGER PRIMARY KEY, \
           kind TEXT NOT NULL, \
           name TEXT NOT NULL, \
           statements TEXT NOT NULL, \
           applied_at INTEGER NOT NULL, \
           duration_ms INTEGER NOT NULL)"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn render(change: &Change) -> Vec<String> {
        <SqliteConn as SchemaConn>::render(change, &SchemaModel::default(), &SchemaModel::default())
    }

    fn col(name: &str, ty: &str, nullable: bool) -> Column {
        Column { name: name.into(), sql_type: ty.into(), nullable, ..Column::default() }
    }

    /// `staff (id integer rowid, name varchar(50) not null, phone, legacy)` with an
    /// index on `name`, as the database has it.
    fn staff() -> SchemaModel {
        let id = Column { auto_increment: true, ..col("id", "integer", true) };
        let mut t = Table {
            name: "staff".into(),
            columns: vec![id, col("name", "varchar(50)", false), col("phone", "varchar(20)", true), col("legacy", "int", true)],
            primary_key: vec!["id".into()],
            ..Table::default()
        };
        t.indexes.insert("staff_name".into(), Index { name: "staff_name".into(), columns: vec!["name".into()], unique: false });
        SchemaModel { tables: [("staff".to_string(), t)].into_iter().collect() }
    }

    #[test]
    fn types_are_normalised() {
        assert_eq!(normalise_type("VARCHAR( 10 )"), "varchar(10)");
        assert_eq!(normalise_type("DECIMAL (10 , 2)"), "decimal(10,2)");
        assert_eq!(normalise_type("  unsigned   BIG\tINT "), "unsigned big int");
        assert_eq!(normalise_type(""), "");
    }

    #[test]
    fn defaults_keep_literals_bare_and_wrap_expressions() {
        for d in ["0", "-1", "+2.5", "1e3", "0x1F", "'abc'", "'it''s'", "X'00ff'", "NULL", "CURRENT_TIMESTAMP", "true"] {
            assert_eq!(default_sql(d), d, "{d}");
        }
        assert_eq!(default_sql("datetime('now')"), "(datetime('now'))");
        assert_eq!(default_sql("'a' || 'b'"), "('a' || 'b')");
        assert_eq!(default_sql("1 + 1"), "(1 + 1)");
    }

    #[test]
    fn foreign_key_names_come_from_table_constraints() {
        let sql = "CREATE TABLE shift (\n id INTEGER PRIMARY KEY, -- CONSTRAINT nope FOREIGN KEY (x)\n staff_id INT, \"Room A\" INT,\n \
                   CONSTRAINT shift_staff FOREIGN KEY (staff_id) REFERENCES staff (id) ON DELETE CASCADE,\n \
                   constraint [two] foreign key (\"Room A\", staff_id) references room)";
        let names = foreign_key_names(sql);
        assert_eq!(names.get(&vec!["staff_id".to_string()]).map(String::as_str), Some("shift_staff"));
        assert_eq!(names.get(&vec!["room a".to_string(), "staff_id".to_string()]).map(String::as_str), Some("two"));
        assert_eq!(names.len(), 2);
    }

    #[test]
    fn a_new_table_carries_its_key_and_foreign_keys() {
        let id = Column { name: "id".into(), sql_type: "integer".into(), nullable: true, auto_increment: true, ..Column::default() };
        let staff = Column { name: "staff_id".into(), sql_type: "bigint".into(), ..Column::default() };
        let note = Column { name: "note".into(), sql_type: "text".into(), nullable: true, default: Some("'-'".into()), ..Column::default() };
        let mut t = Table { name: "shift".into(), columns: vec![id, staff, note], primary_key: vec!["id".into()], ..Table::default() };
        let fk = ForeignKey { name: "shift_staff".into(), columns: vec!["staff_id".into()], ref_table: "staff".into(), ref_columns: vec!["id".into()], on_delete: Some("cascade".into()) };
        t.foreign_keys.insert(fk.name.clone(), fk);
        assert_eq!(
            render(&Change::CreateTable(t.clone())),
            ["CREATE TABLE \"shift\" (\n  \"id\" INTEGER PRIMARY KEY,\n  \"staff_id\" bigint NOT NULL,\n  \"note\" text DEFAULT '-',\n  \
              CONSTRAINT \"shift_staff\" FOREIGN KEY (\"staff_id\") REFERENCES \"staff\" (\"id\") ON DELETE CASCADE\n)"]
        );
        // A composite key is a table constraint.
        t.primary_key = vec!["id".into(), "staff_id".into()];
        t.foreign_keys.clear();
        assert!(render(&Change::CreateTable(t))[0].ends_with("\"note\" text DEFAULT '-',\n  PRIMARY KEY (\"id\", \"staff_id\")\n)"));
    }

    #[test]
    fn changes_render_to_sqlite() {
        let c = col("pin", "varchar(8)", true);
        assert_eq!(render(&Change::AddColumn { table: "staff".into(), column: c.clone() }), ["ALTER TABLE \"staff\" ADD COLUMN \"pin\" varchar(8)"]);
        let code = col("code", "varchar(8)", true);
        assert_eq!(
            render(&Change::RenameColumn { table: "staff".into(), from: code, to: c.clone() }),
            ["ALTER TABLE \"staff\" RENAME COLUMN \"code\" TO \"pin\""]
        );
        let idx = Index { name: "ix".into(), columns: vec!["a".into(), "b".into()], unique: true };
        assert_eq!(render(&Change::RecreateIndex { table: "t".into(), index: idx }), ["DROP INDEX \"ix\"", "CREATE UNIQUE INDEX \"ix\" ON \"t\" (\"a\", \"b\")"]);
        assert_eq!(render(&Change::DropColumn { table: "t".into(), column: "x".into() }), ["ALTER TABLE \"t\" DROP COLUMN \"x\""]);
        let fk = ForeignKey { name: "f".into(), columns: vec!["a".into()], ref_table: "p".into(), ref_columns: vec!["x".into()], on_delete: None };
        assert!(render(&Change::AddForeignKey { table: "t".into(), fk, new_table: true }).is_empty(), "declared by its CREATE TABLE");
    }

    #[test]
    fn what_alter_table_cannot_do_rebuilds_the_table_once() {
        let actual = staff();
        let mut want = actual.tables["staff"].clone();
        want.columns[1] = col("name", "varchar(100)", false);
        want.columns[2] = Column { renamed_from: Some("phone".into()), ..col("phone_number", "varchar(30)", true) };
        want.columns.push(Column { default: Some("CURRENT_TIMESTAMP".into()), ..col("seen", "text", true) });
        let desired = SchemaModel { tables: [("staff".to_string(), want.clone())].into_iter().collect() };
        let changes = vec![
            Change::AlterColumn { table: "staff".into(), from: actual.tables["staff"].columns[1].clone(), to: want.columns[1].clone() },
            Change::RenameColumn { table: "staff".into(), from: col("phone", "varchar(20)", true), to: want.columns[2].clone() },
            Change::AddColumn { table: "staff".into(), column: want.columns[4].clone() },
        ];
        let sql = <SqliteConn as SchemaConn>::render_all(&changes, &desired, &actual);
        assert_eq!(<SqliteConn as SchemaConn>::before_transaction(&changes, &desired, &actual), ["PRAGMA foreign_keys = OFF"]);
        assert_eq!(
            sql[0],
            "CREATE TABLE \"_kw_new_staff\" (\n  \"id\" INTEGER PRIMARY KEY,\n  \"name\" varchar(100) NOT NULL,\n  \"phone_number\" varchar(30),\n  \
             \"legacy\" int,\n  \"seen\" text DEFAULT CURRENT_TIMESTAMP\n)"
        );
        assert_eq!(
            sql[1],
            "INSERT INTO \"_kw_new_staff\" (\"id\", \"name\", \"phone_number\", \"legacy\") SELECT \"id\", \"name\", \"phone\", \"legacy\" FROM \"staff\""
        );
        assert_eq!(
            sql[2..7],
            [
                "DROP TABLE \"staff\"",
                "PRAGMA legacy_alter_table = ON",
                "ALTER TABLE \"_kw_new_staff\" RENAME TO \"staff\"",
                "PRAGMA legacy_alter_table = OFF",
                "CREATE INDEX \"staff_name\" ON \"staff\" (\"name\")",
            ]
        );
        assert!(sql[8].contains("pragma_foreign_key_check('staff')"), "{sql:#?}");
        assert_eq!(sql.len(), 10, "one rebuild, then the check: {sql:#?}");
    }

    #[test]
    fn a_held_drop_is_not_made_by_a_rebuild() {
        let actual = staff();
        let mut want = actual.tables["staff"].clone();
        want.columns.retain(|c| c.name != "legacy");
        want.columns[1] = col("name", "varchar(100)", false);
        let desired = SchemaModel { tables: [("staff".to_string(), want.clone())].into_iter().collect() };
        let alter = Change::AlterColumn { table: "staff".into(), from: actual.tables["staff"].columns[1].clone(), to: want.columns[1].clone() };
        let sql = <SqliteConn as SchemaConn>::render_all(&[alter], &desired, &actual);
        assert!(sql[0].contains("\"legacy\" int"), "the drop was not in the plan: {}", sql[0]);
    }

    #[test]
    fn rebuild_triggers() {
        let actual = staff();
        let add = |c: Column| needs_rebuild(&Change::AddColumn { table: "staff".into(), column: c }, &actual);
        assert!(!add(col("a", "int", true)));
        assert!(!add(Column { default: Some("0".into()), ..col("a", "int", false) }));
        assert!(add(Column { default: Some("CURRENT_TIMESTAMP".into()), ..col("a", "text", true) }), "not constant");
        assert!(add(Column { default: Some("datetime('now')".into()), ..col("a", "text", true) }), "an expression");
        assert!(add(col("a", "int", false)), "NOT NULL without a default");
        let drop = |c: &str| needs_rebuild(&Change::DropColumn { table: "staff".into(), column: c.into() }, &actual);
        assert!(!drop("legacy"));
        assert!(drop("name"), "indexed");
        let same = col("phone", "varchar(20)", true);
        let rename = |to: Column| needs_rebuild(&Change::RenameColumn { table: "staff".into(), from: same.clone(), to }, &actual);
        assert!(!rename(Column { name: "tel".into(), ..same.clone() }));
        assert!(rename(Column { name: "tel".into(), sql_type: "varchar(30)".into(), ..same.clone() }));
    }
}
