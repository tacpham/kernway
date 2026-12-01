//! Desired vs actual: the changes that bring a database to its schema file, each
//! classed safe (applied on its own) or held back (applied only when named) — KEP-0009.

use std::fmt;

use super::model::{Column, ForeignKey, Index, SchemaModel, Table};

/// One change to a database's schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    /// A table the database does not have.
    CreateTable(Table),
    /// A column the table does not have.
    AddColumn {
        /// Table.
        table: String,
        /// The new column.
        column: Column,
    },
    /// A column renamed per a `kw: renamed-from` hint (data kept). The definition may
    /// change with it; then the rename is classed like an [`AlterColumn`](Change::AlterColumn).
    RenameColumn {
        /// Table.
        table: String,
        /// The column as the database has it (its current name and definition).
        from: Column,
        /// New name with its desired definition.
        to: Column,
    },
    /// A column whose type, nullability or default differs.
    AlterColumn {
        /// Table.
        table: String,
        /// As the database has it.
        from: Column,
        /// As the file wants it.
        to: Column,
    },
    /// A secondary index to create.
    CreateIndex {
        /// Table.
        table: String,
        /// The index.
        index: Index,
    },
    /// A foreign key to add.
    AddForeignKey {
        /// Table.
        table: String,
        /// The constraint.
        fk: ForeignKey,
        /// Whether the table is created in the same run (an engine that only declares
        /// foreign keys inside `CREATE TABLE` has already done it).
        new_table: bool,
    },
    /// An index whose definition changed: dropped and created again, in that order.
    RecreateIndex {
        /// Table.
        table: String,
        /// The new definition.
        index: Index,
    },
    /// A foreign key whose definition changed: dropped and added again.
    RecreateForeignKey {
        /// Table.
        table: String,
        /// The new definition.
        fk: ForeignKey,
    },
    /// An index the file no longer has.
    DropIndex {
        /// Table.
        table: String,
        /// Index name.
        name: String,
    },
    /// A foreign key the file no longer has.
    DropForeignKey {
        /// Table.
        table: String,
        /// Constraint name.
        name: String,
    },
    /// A column the file no longer has.
    DropColumn {
        /// Table.
        table: String,
        /// Column name.
        column: String,
    },
    /// A table the file no longer has.
    DropTable(String),
    /// The primary key differs — never applied automatically, always reported.
    ChangePrimaryKey {
        /// Table.
        table: String,
        /// As the database has it.
        from: Vec<String>,
        /// As the file wants it.
        to: Vec<String>,
    },
}

/// Whether a change may run on its own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Safety {
    /// Loses nothing; applied automatically.
    Safe,
    /// Could lose data or fail on existing rows; applied only when its
    /// [`key`](Change::key) is listed in `kernway.schema.allow-destructive`.
    Held(&'static str),
}

impl Change {
    /// The name an operator lists to allow a held-back change:
    /// `drop-column:staff.legacy`, `drop-table:old_audit`, `alter-column:staff.pin`, …
    #[must_use]
    pub fn key(&self) -> String {
        match self {
            Change::CreateTable(t) => format!("create-table:{}", t.name),
            Change::AddColumn { table, column } => format!("add-column:{table}.{}", column.name),
            Change::RenameColumn { table, to, .. } => format!("rename-column:{table}.{}", to.name),
            Change::AlterColumn { table, to, .. } => format!("alter-column:{table}.{}", to.name),
            Change::CreateIndex { table, index } => format!("create-index:{table}.{}", index.name),
            Change::AddForeignKey { table, fk, .. } => format!("add-foreign-key:{table}.{}", fk.name),
            Change::RecreateIndex { table, index } => format!("recreate-index:{table}.{}", index.name),
            Change::RecreateForeignKey { table, fk } => format!("recreate-foreign-key:{table}.{}", fk.name),
            Change::DropIndex { table, name } => format!("drop-index:{table}.{name}"),
            Change::DropForeignKey { table, name } => format!("drop-foreign-key:{table}.{name}"),
            Change::DropColumn { table, column } => format!("drop-column:{table}.{column}"),
            Change::DropTable(t) => format!("drop-table:{t}"),
            Change::ChangePrimaryKey { table, .. } => format!("primary-key:{table}"),
        }
    }

    /// Whether this change may run on its own.
    #[must_use]
    pub fn safety(&self) -> Safety {
        match self {
            Change::CreateTable(_) | Change::CreateIndex { .. } | Change::AddForeignKey { .. } => Safety::Safe,
            Change::RenameColumn { from, to, .. } => alter_safety(from, to),
            Change::AddColumn { column, .. } => {
                if column.nullable || column.default.is_some() || column.auto_increment {
                    Safety::Safe
                } else {
                    Safety::Held("a NOT NULL column without a default cannot be added to a table with rows")
                }
            }
            Change::AlterColumn { from, to, .. } => alter_safety(from, to),
            Change::RecreateIndex { .. } => Safety::Held("rebuilds an index (drop, then create)"),
            Change::RecreateForeignKey { .. } => Safety::Held("replaces a foreign key (drop, then add)"),
            Change::DropIndex { .. } => Safety::Held("drops an index (queries may slow down)"),
            Change::DropForeignKey { .. } => Safety::Held("drops a foreign key"),
            Change::DropColumn { .. } => Safety::Held("drops a column and its data"),
            Change::DropTable(_) => Safety::Held("drops a table and its data"),
            Change::ChangePrimaryKey { .. } => Safety::Held("changes the primary key"),
        }
    }
}

impl fmt::Display for Change {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Change::AlterColumn { table, from, to } => write!(
                f,
                "alter-column:{table}.{} ({} {} → {} {})",
                to.name,
                from.sql_type,
                if from.nullable { "null" } else { "not null" },
                to.sql_type,
                if to.nullable { "null" } else { "not null" }
            ),
            Change::RenameColumn { table, from, to } => write!(f, "rename-column:{table}.{} → {}", from.name, to.name),
            other => f.write_str(&other.key()),
        }
    }
}

fn alter_safety(from: &Column, to: &Column) -> Safety {
    if from.auto_increment != to.auto_increment {
        return Safety::Held("changes whether the database generates the column's values");
    }
    if !from.nullable && to.nullable {
        // Loosening nullability alone, or with a widening / default change.
    } else if from.nullable && !to.nullable {
        return Safety::Held("makes a column NOT NULL (fails if a row holds NULL)");
    }
    if from.sql_type != to.sql_type && !is_widening(&from.sql_type, &to.sql_type) {
        return Safety::Held("changes a column's type in a way that may not fit existing values");
    }
    Safety::Safe
}

/// Whether `to` holds every value `from` does: a longer string, a wider integer, a
/// decimal with more integer and fractional digits.
#[must_use]
pub fn is_widening(from: &str, to: &str) -> bool {
    let (fb, fa) = split_type(from);
    let (tb, ta) = split_type(to);
    let unsigned = |s: &str| s.contains("unsigned");
    if unsigned(from) != unsigned(to) {
        return false;
    }
    const INTS: [&str; 5] = ["tinyint", "smallint", "mediumint", "int", "bigint"];
    let rank = |b: &str| INTS.iter().position(|i| *i == b || (b == "integer" && *i == "int"));
    if let (Some(f), Some(t)) = (rank(&fb), rank(&tb)) {
        return t >= f;
    }
    const STRINGS: [&str; 6] = ["char", "varchar", "nchar", "nvarchar", "varchar2", "nvarchar2"];
    if STRINGS.contains(&fb.as_str()) && STRINGS.contains(&tb.as_str()) {
        let (fl, tl) = (fa.first().copied(), ta.first().copied());
        let to_var = tb.contains("var");
        return to_var && matches!((fl, tl), (Some(f), Some(t)) if t >= f);
    }
    if STRINGS.contains(&fb.as_str()) && matches!(tb.as_str(), "text" | "mediumtext" | "longtext" | "clob") {
        return true;
    }
    const TEXTS: [&str; 4] = ["tinytext", "text", "mediumtext", "longtext"];
    if let (Some(f), Some(t)) = (TEXTS.iter().position(|x| *x == fb), TEXTS.iter().position(|x| *x == tb)) {
        return t >= f;
    }
    if matches!(fb.as_str(), "decimal" | "numeric") && fb == tb {
        let (fp, fs) = (fa.first().copied().unwrap_or(10), fa.get(1).copied().unwrap_or(0));
        let (tp, ts) = (ta.first().copied().unwrap_or(10), ta.get(1).copied().unwrap_or(0));
        return ts >= fs && tp - ts >= fp - fs;
    }
    (fb == "float" || fb == "real") && (tb == "double" || tb == "double precision")
}

/// `varchar(100)` → (`varchar`, [100]); `decimal(10,2) unsigned` → (`decimal`, [10, 2]).
fn split_type(t: &str) -> (String, Vec<i64>) {
    let t = t.trim().to_ascii_lowercase();
    let base: String = t.chars().take_while(|c| c.is_alphanumeric() || *c == '_' || *c == ' ').collect();
    let base = base.split_whitespace().next().unwrap_or("").to_string();
    let args = t
        .find('(')
        .and_then(|i| t[i + 1..].find(')').map(|j| &t[i + 1..i + 1 + j]))
        .map(|inner| inner.split(',').filter_map(|a| a.trim().parse().ok()).collect())
        .unwrap_or_default();
    (base, args)
}

/// The changes that turn `actual` into `desired`, in the order they must run:
/// create tables → add/rename/alter columns → create indexes → add foreign keys →
/// (held-back) drops, foreign keys and indexes before columns before tables.
/// `ignore` lists tables the file does not own.
#[must_use]
pub fn diff(desired: &SchemaModel, actual: &SchemaModel, ignore: &[&str]) -> Vec<Change> {
    let mut creates = Vec::new();
    let mut columns = Vec::new();
    let mut indexes = Vec::new();
    let mut fks = Vec::new();
    let mut drop_fks = Vec::new();
    let mut drop_indexes = Vec::new();
    let mut drop_columns = Vec::new();
    let mut drop_tables = Vec::new();
    let mut keys = Vec::new();

    for (name, want) in &desired.tables {
        let Some(have) = actual.tables.get(name) else {
            creates.push(Change::CreateTable(want.clone()));
            continue;
        };
        // Columns: renames first (by hint), then adds and alters.
        let mut renamed_away: Vec<&str> = Vec::new();
        for col in &want.columns {
            match have.column(&col.name) {
                Some(cur) => {
                    if column_differs(cur, col) {
                        columns.push(Change::AlterColumn { table: name.clone(), from: cur.clone(), to: col.clone() });
                    }
                }
                None => match col.renamed_from.as_deref().and_then(|old| have.column(old)) {
                    Some(old) => {
                        renamed_away.push(old.name.as_str());
                        columns.push(Change::RenameColumn { table: name.clone(), from: old.clone(), to: col.clone() });
                    }
                    None => columns.push(Change::AddColumn { table: name.clone(), column: col.clone() }),
                },
            }
        }
        for cur in &have.columns {
            if want.column(&cur.name).is_none() && !renamed_away.contains(&cur.name.as_str()) {
                drop_columns.push(Change::DropColumn { table: name.clone(), column: cur.name.clone() });
            }
        }
        if want.primary_key != have.primary_key {
            keys.push(Change::ChangePrimaryKey { table: name.clone(), from: have.primary_key.clone(), to: want.primary_key.clone() });
        }
        // Indexes: same name and definition → nothing; same name, other definition →
        // one held-back recreate (a create alone would collide with the old name).
        for (iname, idx) in &want.indexes {
            match have.indexes.get(iname) {
                Some(cur) if cur.columns == idx.columns && cur.unique == idx.unique => {}
                Some(_) => indexes.push(Change::RecreateIndex { table: name.clone(), index: idx.clone() }),
                None => indexes.push(Change::CreateIndex { table: name.clone(), index: idx.clone() }),
            }
        }
        for iname in have.indexes.keys() {
            if !want.indexes.contains_key(iname) {
                drop_indexes.push(Change::DropIndex { table: name.clone(), name: iname.clone() });
            }
        }
        for (fname, fk) in &want.foreign_keys {
            match have.foreign_keys.get(fname) {
                Some(cur) if cur == fk => {}
                Some(_) => fks.push(Change::RecreateForeignKey { table: name.clone(), fk: fk.clone() }),
                None => fks.push(Change::AddForeignKey { table: name.clone(), fk: fk.clone(), new_table: false }),
            }
        }
        for fname in have.foreign_keys.keys() {
            if !want.foreign_keys.contains_key(fname) {
                drop_fks.push(Change::DropForeignKey { table: name.clone(), name: fname.clone() });
            }
        }
    }
    // A new table's own indexes and foreign keys come with it.
    for change in &creates {
        if let Change::CreateTable(t) = change {
            for idx in t.indexes.values() {
                indexes.push(Change::CreateIndex { table: t.name.clone(), index: idx.clone() });
            }
            for fk in t.foreign_keys.values() {
                fks.push(Change::AddForeignKey { table: t.name.clone(), fk: fk.clone(), new_table: true });
            }
        }
    }
    for name in actual.tables.keys() {
        if !desired.tables.contains_key(name) && !ignore.iter().any(|i| i.eq_ignore_ascii_case(name)) {
            drop_tables.push(Change::DropTable(name.clone()));
        }
    }
    [creates, columns, indexes, fks, keys, drop_fks, drop_indexes, drop_columns, drop_tables].concat()
}

fn column_differs(cur: &Column, want: &Column) -> bool {
    cur.sql_type != want.sql_type || cur.nullable != want.nullable || cur.default != want.default || cur.auto_increment != want.auto_increment
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(name: &str, ty: &str, nullable: bool) -> Column {
        Column { name: name.into(), sql_type: ty.into(), nullable, ..Column::default() }
    }

    fn table(name: &str, cols: Vec<Column>) -> Table {
        Table { name: name.into(), columns: cols, primary_key: vec!["id".into()], ..Table::default() }
    }

    fn model(tables: Vec<Table>) -> SchemaModel {
        SchemaModel { tables: tables.into_iter().map(|t| (t.name.clone(), t)).collect() }
    }

    fn keys(changes: &[Change]) -> Vec<String> {
        changes.iter().map(Change::key).collect()
    }

    #[test]
    fn identical_schemas_need_nothing() {
        let m = model(vec![table("staff", vec![col("id", "bigint", false), col("name", "varchar(100)", false)])]);
        assert!(diff(&m, &m, &[]).is_empty());
    }

    #[test]
    fn additions_are_safe_and_ordered() {
        let actual = model(vec![table("staff", vec![col("id", "bigint", false)])]);
        let mut staff = table("staff", vec![col("id", "bigint", false), col("pin", "varchar(8)", true)]);
        staff.indexes.insert("staff_pin".into(), Index { name: "staff_pin".into(), columns: vec!["pin".into()], unique: false });
        let mut shift = table("shift", vec![col("id", "bigint", false), col("staff_id", "bigint", false)]);
        shift.foreign_keys.insert(
            "shift_staff".into(),
            ForeignKey { name: "shift_staff".into(), columns: vec!["staff_id".into()], ref_table: "staff".into(), ref_columns: vec!["id".into()], on_delete: None },
        );
        let changes = diff(&model(vec![staff, shift]), &actual, &[]);
        assert_eq!(
            keys(&changes),
            ["create-table:shift", "add-column:staff.pin", "create-index:staff.staff_pin", "add-foreign-key:shift.shift_staff"]
        );
        assert!(changes.iter().all(|c| c.safety() == Safety::Safe));
    }

    #[test]
    fn removals_are_held_back_and_come_last() {
        let mut actual_staff = table("staff", vec![col("id", "bigint", false), col("legacy", "int", true)]);
        actual_staff.indexes.insert("old_idx".into(), Index { name: "old_idx".into(), columns: vec!["legacy".into()], unique: false });
        let actual = model(vec![actual_staff, table("old_audit", vec![col("id", "bigint", false)]), table("kw_schema_history", vec![])]);
        let desired = model(vec![table("staff", vec![col("id", "bigint", false), col("note", "text", true)])]);
        let changes = diff(&desired, &actual, &["kw_schema_history"]);
        assert_eq!(keys(&changes), ["add-column:staff.note", "drop-index:staff.old_idx", "drop-column:staff.legacy", "drop-table:old_audit"]);
        assert_eq!(changes[0].safety(), Safety::Safe);
        assert!(changes[1..].iter().all(|c| matches!(c.safety(), Safety::Held(_))));
    }

    #[test]
    fn a_hinted_rename_keeps_the_data() {
        let actual = model(vec![table("staff", vec![col("id", "bigint", false), col("phone", "varchar(20)", true)])]);
        let mut renamed = col("phone_number", "varchar(20)", true);
        renamed.renamed_from = Some("phone".into());
        let desired = model(vec![table("staff", vec![col("id", "bigint", false), renamed])]);
        let changes = diff(&desired, &actual, &[]);
        assert_eq!(keys(&changes), ["rename-column:staff.phone_number"]);
        assert_eq!(changes[0].safety(), Safety::Safe);
        // Once applied, the hint is inert.
        let after = model(vec![table("staff", vec![col("id", "bigint", false), col("phone_number", "varchar(20)", true)])]);
        assert!(diff(&desired, &after, &[]).is_empty());
        // Without the hint it is a held drop plus an add.
        let plain = model(vec![table("staff", vec![col("id", "bigint", false), col("phone_number", "varchar(20)", true)])]);
        assert_eq!(keys(&diff(&plain, &actual, &[])), ["add-column:staff.phone_number", "drop-column:staff.phone"]);
    }

    #[test]
    fn a_rename_that_also_narrows_is_held() {
        let actual = model(vec![table("staff", vec![col("id", "bigint", false), col("phone", "varchar(20)", true)])]);
        let mut renamed = col("phone_number", "varchar(10)", false);
        renamed.renamed_from = Some("phone".into());
        let changes = diff(&model(vec![table("staff", vec![col("id", "bigint", false), renamed])]), &actual, &[]);
        assert_eq!(keys(&changes), ["rename-column:staff.phone_number"]);
        assert!(matches!(changes[0].safety(), Safety::Held(_)), "narrower and NOT NULL: not a plain rename");
        match &changes[0] {
            Change::RenameColumn { from, .. } => assert_eq!(from.sql_type, "varchar(20)", "the old definition travels with it"),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn identity_changes_are_detected_and_held() {
        let have = table("t", vec![col("id", "bigint", false)]);
        let mut want = have.clone();
        want.columns[0].auto_increment = true;
        let changes = diff(&model(vec![want]), &model(vec![have]), &[]);
        assert_eq!(keys(&changes), ["alter-column:t.id"]);
        assert!(matches!(changes[0].safety(), Safety::Held(_)));
    }

    #[test]
    fn foreign_keys_of_new_tables_are_marked() {
        let mut shift = table("shift", vec![col("id", "bigint", false), col("staff_id", "bigint", false)]);
        shift.foreign_keys.insert("f".into(), ForeignKey { name: "f".into(), columns: vec!["staff_id".into()], ref_table: "staff".into(), ref_columns: vec!["id".into()], on_delete: None });
        let changes = diff(&model(vec![shift]), &model(vec![]), &[]);
        assert!(matches!(&changes[1], Change::AddForeignKey { new_table: true, .. }));
    }

    #[test]
    fn column_changes_are_classed_by_what_they_risk() {
        let alter = |from: Column, to: Column| Change::AlterColumn { table: "t".into(), from, to }.safety();
        assert_eq!(alter(col("c", "varchar(50)", true), col("c", "varchar(100)", true)), Safety::Safe);
        assert_eq!(alter(col("c", "int", false), col("c", "bigint", false)), Safety::Safe);
        assert_eq!(alter(col("c", "int", false), col("c", "int", true)), Safety::Safe, "loosening NULL");
        assert_eq!(alter(col("c", "decimal(10,2)", true), col("c", "decimal(12,2)", true)), Safety::Safe);
        assert!(matches!(alter(col("c", "varchar(100)", true), col("c", "varchar(50)", true)), Safety::Held(_)));
        assert!(matches!(alter(col("c", "bigint", true), col("c", "int", true)), Safety::Held(_)));
        assert!(matches!(alter(col("c", "int", true), col("c", "int", false)), Safety::Held(_)), "tightening NULL");
        assert!(matches!(alter(col("c", "varchar(10)", true), col("c", "int", true)), Safety::Held(_)));
        assert!(matches!(alter(col("c", "decimal(10,2)", true), col("c", "decimal(10,4)", true)), Safety::Held(_)), "fewer integer digits");
        assert!(matches!(alter(col("c", "int", true), col("c", "int unsigned", true)), Safety::Held(_)));
        let required = Change::AddColumn { table: "t".into(), column: col("c", "int", false) };
        assert!(matches!(required.safety(), Safety::Held(_)));
        let defaulted = Change::AddColumn { table: "t".into(), column: Column { default: Some("0".into()), ..col("c", "int", false) } };
        assert_eq!(defaulted.safety(), Safety::Safe);
    }

    #[test]
    fn widening_rules() {
        assert!(is_widening("char(10)", "varchar(10)"));
        assert!(!is_widening("varchar(10)", "char(20)"), "char pads: not a pure widening");
        assert!(is_widening("varchar(255)", "text"));
        assert!(is_widening("text", "longtext"));
        assert!(is_widening("tinyint", "integer"));
        assert!(is_widening("float", "double"));
        assert!(!is_widening("double", "float"));
    }

    #[test]
    fn a_redefined_index_is_dropped_and_recreated() {
        let mut have = table("t", vec![col("id", "bigint", false), col("a", "int", true), col("b", "int", true)]);
        have.indexes.insert("ix".into(), Index { name: "ix".into(), columns: vec!["a".into()], unique: false });
        let mut want = have.clone();
        want.indexes.insert("ix".into(), Index { name: "ix".into(), columns: vec!["a".into(), "b".into()], unique: false });
        let changes = diff(&model(vec![want]), &model(vec![have]), &[]);
        assert_eq!(keys(&changes), ["recreate-index:t.ix"]);
        assert!(matches!(changes[0].safety(), Safety::Held(_)));
    }

    #[test]
    fn a_primary_key_change_is_reported_not_applied() {
        let have = table("t", vec![col("id", "bigint", false), col("k", "int", false)]);
        let mut want = have.clone();
        want.primary_key = vec!["id".into(), "k".into()];
        let changes = diff(&model(vec![want]), &model(vec![have]), &[]);
        assert_eq!(keys(&changes), ["primary-key:t"]);
        assert!(matches!(changes[0].safety(), Safety::Held(_)));
    }
}
