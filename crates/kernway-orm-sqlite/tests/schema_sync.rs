//! Declarative schema (KEP-0009) against real SQLite databases: temp files (one
//! directory per test, removed afterwards), and shared in-memory databases.
//!
//! The schema file is resolved in an empty in-memory database
//! (`SqliteConfig::memory()`); plans and applies run against the real one.

use kernway_orm_sql::schema::{Change, Safety, SchemaSync};
use kernway_orm_sql::{SqlConn, Value};
use kernway_orm_sqlite::{JournalMode, SqliteConfig, SqliteConnect};
use kernway_wire::Connect;
use std::path::PathBuf;

fn run<F: std::future::Future<Output = ()>>(f: F) {
    rt_core::Executor::new().unwrap().block_on(f).unwrap();
}

/// A fresh directory per test, removed afterwards.
struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Self {
        let d = std::env::temp_dir().join(format!("kw-sqlite-schema-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        Self(d)
    }

    /// A connector for the database file `f` in this directory.
    fn db(&self, f: &str) -> SqliteConnect {
        SqliteConnect(SqliteConfig::file(self.0.join(f)))
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Where the schema file is resolved: a fresh, empty in-memory database.
fn scratch() -> SqliteConnect {
    SqliteConnect(SqliteConfig::memory())
}

async fn scalar(connect: &SqliteConnect, sql: &str) -> Value {
    let mut c = connect.connect().await.unwrap();
    c.query_rows(sql, &[]).await.unwrap().rows.into_iter().next().and_then(|r| r.into_iter().next()).unwrap_or(Value::Null)
}

fn keys(changes: &[Change]) -> Vec<String> {
    changes.iter().map(Change::key).collect()
}

const V1: &str = "
CREATE TABLE staff (
  id INTEGER PRIMARY KEY,
  name VARCHAR(50) NOT NULL,
  phone VARCHAR(20) NULL,
  legacy INT NULL
);
CREATE INDEX staff_name ON staff (name);
";

const V2: &str = "
CREATE TABLE staff (
  id INTEGER PRIMARY KEY,
  name VARCHAR(100) NOT NULL,
  phone_number VARCHAR(20) NULL,  -- kw: renamed-from phone
  pin VARCHAR(8) NULL,
  active TINYINT NOT NULL DEFAULT 1,
  email TEXT UNIQUE
);
CREATE INDEX staff_name ON staff (name);
CREATE TABLE shift (
  id INTEGER PRIMARY KEY,
  staff_id BIGINT NOT NULL,
  room_id INT REFERENCES room,
  CONSTRAINT shift_staff FOREIGN KEY (staff_id) REFERENCES staff (id) ON DELETE CASCADE
);
CREATE TABLE room (code TEXT NOT NULL PRIMARY KEY, opened TEXT DEFAULT (datetime('now')));
";

#[test]
fn an_empty_database_is_created_then_left_alone() {
    let dir = Dir::new("empty");
    run(async {
        let db = dir.db("app.db");
        let sync = SchemaSync::new(V1);
        let desired = sync.prepare(&scratch()).await.unwrap();
        let report = sync.apply(&desired, &db).await.unwrap();
        assert_eq!(keys(&report.applied), ["create-table:staff", "create-index:staff.staff_name"]);
        assert!(report.held.is_empty());
        // Applied, so the database now matches: nothing more to do.
        assert!(sync.plan(&desired, &db).await.unwrap().is_empty());
        let again = sync.apply(&desired, &db).await.unwrap();
        assert!(again.applied.is_empty());
        // One history row for the one run that changed something.
        assert_eq!(scalar(&db, "SELECT COUNT(*) FROM kw_schema_history").await.as_i64(), Some(1));
        // `INTEGER PRIMARY KEY` came back as the rowid alias.
        db.connect().await.unwrap().execute("INSERT INTO staff (name) VALUES ('Ana')", &[]).await.unwrap();
        assert_eq!(scalar(&db, "SELECT id FROM staff").await.as_i64(), Some(1));
    });
}

#[test]
fn a_shared_in_memory_database_is_synced_too() {
    run(async {
        let db = SqliteConnect(SqliteConfig::memory());
        // Keeps the in-memory database alive between the sync's own connections.
        let _anchor = db.connect().await.unwrap();
        let sync = SchemaSync::new(V2);
        let desired = sync.prepare(&scratch()).await.unwrap();
        let report = sync.apply(&desired, &db).await.unwrap();
        assert!(keys(&report.applied).contains(&"create-table:shift".to_string()), "{:?}", keys(&report.applied));
        assert!(sync.plan(&desired, &db).await.unwrap().is_empty());
    });
}

#[test]
fn an_existing_database_follows_the_file_and_keeps_its_data() {
    let dir = Dir::new("evolve");
    run(async {
        let db = dir.db("app.db");
        let v1 = SchemaSync::new(V1);
        v1.apply(&v1.prepare(&scratch()).await.unwrap(), &db).await.unwrap();
        db.connect().await.unwrap().execute("INSERT INTO staff (name, phone, legacy) VALUES ('Ana', '555-0100', 7)", &[]).await.unwrap();

        let v2 = SchemaSync::new(V2);
        let desired = v2.prepare(&scratch()).await.unwrap();
        let plan = v2.plan(&desired, &db).await.unwrap();
        assert_eq!(
            keys(&plan.apply),
            [
                "create-table:room",
                "create-table:shift",
                "alter-column:staff.name",
                "rename-column:staff.phone_number",
                "add-column:staff.pin",
                "add-column:staff.active",
                "add-column:staff.email",
                "create-index:staff.staff_email_key",
                "add-foreign-key:shift.fk_shift_room_id",
                "add-foreign-key:shift.shift_staff",
            ]
        );
        let held: Vec<String> = plan.held.iter().map(|(c, _)| c.key()).collect();
        assert_eq!(held, ["drop-column:staff.legacy"], "dropping data waits for the operator");

        let report = v2.apply(&desired, &db).await.unwrap();
        assert_eq!(report.applied.len(), 10);
        assert!(v2.plan(&desired, &db).await.unwrap().held.len() == 1, "only the held drop is left");
        // `staff` was rebuilt (the widening): its row, rowid and index came along.
        assert_eq!(scalar(&db, "SELECT type FROM pragma_table_info('staff') WHERE name = 'name'").await.as_str(), Some("varchar(100)"));
        assert_eq!(scalar(&db, "SELECT id FROM staff").await.as_i64(), Some(1));
        assert_eq!(scalar(&db, "SELECT COUNT(*) FROM pragma_index_list('staff') WHERE name = 'staff_name'").await.as_i64(), Some(1));
        // The renamed column kept its value; the defaults filled the existing row.
        assert_eq!(scalar(&db, "SELECT phone_number FROM staff").await.as_str(), Some("555-0100"));
        assert_eq!(scalar(&db, "SELECT active FROM staff").await.as_i64(), Some(1));
        // The UNIQUE column constraint became a unique index, and is enforced.
        let mut c = db.connect().await.unwrap();
        c.execute("UPDATE staff SET email = 'a@x.test'", &[]).await.unwrap();
        assert!(c.execute("INSERT INTO staff (name, email) VALUES ('Bo', 'a@x.test')", &[]).await.is_err());
        // The new table's foreign keys came with it (and are enforced).
        c.execute("INSERT INTO shift (staff_id) VALUES (1)", &[]).await.unwrap();
        assert!(c.execute("INSERT INTO shift (staff_id) VALUES (99)", &[]).await.is_err());
        assert_eq!(scalar(&db, "SELECT COUNT(*) FROM pragma_foreign_key_list('shift')").await.as_i64(), Some(2));
        // The column is still there, held back…
        assert_eq!(scalar(&db, "SELECT legacy FROM staff").await.as_i64(), Some(7));
        // …until the operator names it.
        let allowed = SchemaSync::new(V2).allow(["drop-column:staff.legacy"]);
        let report = allowed.apply(&desired, &db).await.unwrap();
        assert_eq!(keys(&report.applied), ["drop-column:staff.legacy"]);
        assert!(allowed.plan(&desired, &db).await.unwrap().is_empty(), "fully in sync now");
        assert_eq!(scalar(&db, "SELECT COUNT(*) FROM kw_schema_history").await.as_i64(), Some(3));
    });
}

#[test]
fn a_bad_schema_file_fails_in_the_scratch_and_leaves_nothing_behind() {
    let dir = Dir::new("bad");
    run(async {
        let db = dir.db("app.db");
        let scratch_file = dir.db("scratch.db");
        let bad = "CREATE TABLE ok_one (id INTEGER PRIMARY KEY);\nCREATE TABLE broken (id INTEGER PRIMARY KEY,, oops TEXT);";
        let err = SchemaSync::new(bad).prepare(&scratch_file).await;
        assert!(err.is_err(), "a syntax error surfaces from prepare");
        let objects = "SELECT COUNT(*) FROM sqlite_master WHERE name NOT LIKE 'sqlite%'";
        assert_eq!(scalar(&scratch_file, objects).await.as_i64(), Some(0), "the scratch was emptied again");
        // A good file then resolves in the same (empty again) scratch.
        assert!(SchemaSync::new(V1).prepare(&scratch_file).await.is_ok());
        // The real database was never touched.
        assert_eq!(scalar(&db, objects).await.as_i64(), Some(0));

        // A database that holds anything is refused as the scratch, and kept as it is.
        db.connect().await.unwrap().execute("CREATE TABLE keep_me (id INTEGER PRIMARY KEY)", &[]).await.unwrap();
        let refused = SchemaSync::new(V1).prepare(&db).await.unwrap_err().to_string();
        assert!(refused.contains("empty in-memory database"), "{refused}");
        assert_eq!(scalar(&db, objects).await.as_i64(), Some(1));
    });
}

#[test]
fn two_instances_syncing_at_once_apply_each_change_once() {
    let dir = Dir::new("race");
    let desired = {
        let mut out = None;
        run(async { out = Some(SchemaSync::new(V2).prepare(&scratch()).await.unwrap()) });
        out.unwrap()
    };
    // Several rounds, each on a fresh file (one round's timing may not overlap),
    // alternating WAL and a rollback journal (where readers hold locks too).
    for round in 0..8 {
        let file = format!("app-{round}.db");
        let path = dir.0.join(&file);
        // All four start together, so their reads overlap.
        let start = std::sync::Barrier::new(4);
        let reports: Vec<usize> = std::thread::scope(|s| {
            let handles: Vec<_> = (0..4)
                .map(|_| {
                    let desired = desired.clone();
                    let (path, start) = (path.clone(), &start);
                    s.spawn(move || {
                        let journal = if round % 2 == 0 { JournalMode::Wal } else { JournalMode::Delete };
                        let db = SqliteConnect(SqliteConfig::file(path).journal_mode(journal));
                        start.wait();
                        let mut applied = 0;
                        run(async {
                            applied = SchemaSync::new(V2).apply(&desired, &db).await.unwrap().applied.len();
                        });
                        applied
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        // Exactly one instance did the work; the others found the database in sync.
        let mut sorted = reports.clone();
        sorted.sort_unstable();
        assert_eq!(sorted, [0, 0, 0, 7], "round {round}: {reports:?}");
        run(async {
            assert_eq!(scalar(&dir.db(&file), "SELECT COUNT(*) FROM kw_schema_history").await.as_i64(), Some(1));
        });
    }
}

#[test]
fn a_destructive_change_is_classed_held_with_its_reason() {
    let dir = Dir::new("held");
    run(async {
        let db = dir.db("app.db");
        let v1 = SchemaSync::new(V1);
        v1.apply(&v1.prepare(&scratch()).await.unwrap(), &db).await.unwrap();
        let narrower = V1.replace("VARCHAR(50)", "VARCHAR(10)");
        let sync = SchemaSync::new(narrower);
        let plan = sync.plan(&sync.prepare(&scratch()).await.unwrap(), &db).await.unwrap();
        assert_eq!(plan.apply.len(), 0);
        let (change, why) = &plan.held[0];
        assert_eq!(change.key(), "alter-column:staff.name");
        assert!(matches!(change.safety(), Safety::Held(_)));
        assert!(why.contains("type"), "{why}");
        assert!(plan.to_string().contains("allow-destructive = alter-column:staff.name"));
    });
}

/// `staff` (V1) with rows, plus a child table whose rows cascade on delete — what a
/// careless rebuild (dropping `staff` with foreign keys on) would wipe out.
async fn v1_with_rows(db: &SqliteConnect) {
    let v1 = SchemaSync::new(format!("{V1}\nCREATE TABLE visit (id INTEGER PRIMARY KEY, staff_id INT NOT NULL REFERENCES staff (id) ON DELETE CASCADE);"));
    v1.apply(&v1.prepare(&scratch()).await.unwrap(), db).await.unwrap();
    let mut c = db.connect().await.unwrap();
    c.execute("INSERT INTO staff (id, name, phone, legacy) VALUES (1, 'Ana', '555-0100', NULL), (2, 'Bo', NULL, 1)", &[]).await.unwrap();
    c.execute("INSERT INTO visit (staff_id) VALUES (1), (2), (2)", &[]).await.unwrap();
}

const VISIT: &str = "CREATE TABLE visit (id INTEGER PRIMARY KEY, staff_id INT NOT NULL REFERENCES staff (id) ON DELETE CASCADE);";

#[test]
fn an_altered_column_rebuilds_the_table_keeping_rows_and_indexes() {
    let dir = Dir::new("rebuild");
    run(async {
        let db = dir.db("app.db");
        v1_with_rows(&db).await;
        // Wider, nullable, with a default: three things ALTER TABLE cannot do.
        let file = format!("{}\n{VISIT}", V1.replace("name VARCHAR(50) NOT NULL", "name VARCHAR(100) NULL DEFAULT 'n/a'"));
        let sync = SchemaSync::new(file);
        let desired = sync.prepare(&scratch()).await.unwrap();
        let plan = sync.plan(&desired, &db).await.unwrap();
        assert_eq!(keys(&plan.apply), ["alter-column:staff.name"]);
        assert!(plan.statements.iter().any(|s| s.starts_with("CREATE TABLE \"_kw_new_staff\"")), "{plan}");
        sync.apply(&desired, &db).await.unwrap();
        assert!(sync.plan(&desired, &db).await.unwrap().is_empty(), "in sync after the rebuild");
        assert_eq!(scalar(&db, "SELECT group_concat(id || ':' || name || ':' || ifnull(phone, '-') || ':' || ifnull(legacy, '-'), ' ') FROM staff").await.as_str(), Some("1:Ana:555-0100:- 2:Bo:-:1"));
        assert_eq!(scalar(&db, "SELECT COUNT(*) FROM pragma_index_list('staff') WHERE name = 'staff_name'").await.as_i64(), Some(1), "index recreated");
        assert_eq!(scalar(&db, "SELECT COUNT(*) FROM visit").await.as_i64(), Some(3), "the referencing rows were not cascaded away");
        // The child still points at `staff` (not at the rebuild's temporary name), and is enforced.
        assert_eq!(scalar(&db, "SELECT \"table\" FROM pragma_foreign_key_list('visit')").await.as_str(), Some("staff"));
        let mut c = db.connect().await.unwrap();
        assert!(c.execute("INSERT INTO visit (staff_id) VALUES (99)", &[]).await.is_err());
        c.execute("INSERT INTO staff (phone) VALUES ('x')", &[]).await.unwrap();
        assert_eq!(scalar(&db, "SELECT name FROM staff WHERE id = 3").await.as_str(), Some("n/a"));
        assert_eq!(scalar(&db, "SELECT COUNT(*) FROM sqlite_master WHERE name LIKE '\\_kw\\_new\\_%' ESCAPE '\\'").await.as_i64(), Some(0));
    });
}

#[test]
fn a_foreign_key_is_added_to_an_existing_table_and_enforced() {
    let dir = Dir::new("addfk");
    run(async {
        let db = dir.db("app.db");
        v1_with_rows(&db).await;
        let with_fk = V1.replace("legacy INT NULL\n", "legacy INT NULL,\n  CONSTRAINT staff_mentor FOREIGN KEY (legacy) REFERENCES staff (id)\n");
        let sync = SchemaSync::new(format!("{with_fk}\n{VISIT}"));
        let desired = sync.prepare(&scratch()).await.unwrap();
        let plan = sync.plan(&desired, &db).await.unwrap();
        assert_eq!(keys(&plan.apply), ["add-foreign-key:staff.staff_mentor"]);
        sync.apply(&desired, &db).await.unwrap();
        assert!(sync.plan(&desired, &db).await.unwrap().is_empty());
        let mut c = db.connect().await.unwrap();
        assert!(c.execute("UPDATE staff SET legacy = 42 WHERE id = 1", &[]).await.is_err(), "enforced");
        c.execute("UPDATE staff SET legacy = 2 WHERE id = 1", &[]).await.unwrap();
        assert_eq!(scalar(&db, "SELECT COUNT(*) FROM visit").await.as_i64(), Some(3));

        // Rows that break a new key fail the run, which then changes nothing.
        c.execute("PRAGMA foreign_keys = OFF", &[]).await.unwrap();
        c.execute("UPDATE staff SET legacy = 42 WHERE id = 1", &[]).await.unwrap();
        let other = V1.replace("legacy INT NULL\n", "legacy INT NULL,\n  CONSTRAINT staff_boss FOREIGN KEY (legacy) REFERENCES staff (id)\n");
        let sync = SchemaSync::new(format!("{other}\n{VISIT}"));
        let desired = sync.prepare(&scratch()).await.unwrap();
        let err = sync.apply(&desired, &db).await.unwrap_err().to_string();
        assert!(err.contains("break a foreign key"), "{err}");
        assert_eq!(scalar(&db, "SELECT COUNT(*) FROM pragma_foreign_key_list('staff')").await.as_i64(), Some(1), "only the first key");
        let sql = scalar(&db, "SELECT sql FROM sqlite_master WHERE name = 'staff'").await;
        assert!(sql.as_str().unwrap().contains("staff_mentor"), "still the old table: {sql:?}");
        assert_eq!(scalar(&db, "SELECT COUNT(*) FROM kw_schema_history").await.as_i64(), Some(2));
    });
}

#[test]
fn a_rename_that_also_widens_keeps_the_data() {
    let dir = Dir::new("renamewiden");
    run(async {
        let db = dir.db("app.db");
        v1_with_rows(&db).await;
        let file = V1.replace("phone VARCHAR(20) NULL,", "phone_number VARCHAR(40) NULL,  -- kw: renamed-from phone");
        let sync = SchemaSync::new(format!("{file}\n{VISIT}"));
        let desired = sync.prepare(&scratch()).await.unwrap();
        let plan = sync.plan(&desired, &db).await.unwrap();
        assert_eq!(keys(&plan.apply), ["rename-column:staff.phone_number"]);
        assert!(plan.statements.iter().any(|s| s.contains("SELECT \"id\", \"name\", \"phone\", \"legacy\" FROM \"staff\"")), "{plan}");
        sync.apply(&desired, &db).await.unwrap();
        assert!(sync.plan(&desired, &db).await.unwrap().is_empty(), "renamed and widened in one go");
        assert_eq!(scalar(&db, "SELECT phone_number FROM staff WHERE id = 1").await.as_str(), Some("555-0100"));
        assert_eq!(scalar(&db, "SELECT type FROM pragma_table_info('staff') WHERE name = 'phone_number'").await.as_str(), Some("varchar(40)"), "rebuilt from the model");
    });
}

#[test]
fn the_schema_lock_has_one_holder_and_a_waiter_times_out() {
    use kernway_orm_sql::schema::SchemaConn;
    use std::time::{Duration, Instant};
    let dir = Dir::new("lock");
    run(async {
        for db in [dir.db("app.db"), SqliteConnect(SqliteConfig::memory())] {
            let mut first = db.connect().await.unwrap();
            let mut second = db.connect().await.unwrap();
            assert!(first.acquire_schema_lock(Duration::from_secs(1)).await.unwrap());
            let started = Instant::now();
            assert!(!second.acquire_schema_lock(Duration::from_millis(200)).await.unwrap(), "held by the first");
            assert!(started.elapsed() >= Duration::from_millis(150), "waited for it: {:?}", started.elapsed());
            // The lock is not SQLite's write lock: other connections (the sync's own,
            // the application's) still write the database meanwhile.
            let mut work = db.connect().await.unwrap();
            work.begin().await.unwrap();
            work.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)", &[]).await.unwrap();
            work.commit().await.unwrap();
            second.execute("INSERT INTO t (id) VALUES (1)", &[]).await.unwrap();
            first.release_schema_lock().await.unwrap();
            assert!(second.acquire_schema_lock(Duration::from_secs(1)).await.unwrap(), "free again");
            second.release_schema_lock().await.unwrap();
            // Released twice is harmless.
            second.release_schema_lock().await.unwrap();
        }
    });
}

#[test]
fn a_dumped_schema_resolves_back_to_the_database_it_came_from() {
    run(async {
        let dir = Dir::new("dump");
        let db = dir.db("legacy.db");
        {
            let mut c = db.connect().await.unwrap();
            for sql in [
                "CREATE TABLE shop (id INTEGER PRIMARY KEY, name VARCHAR(80) NOT NULL, opened INT NULL DEFAULT 0)",
                "CREATE TABLE orders (id INTEGER PRIMARY KEY, shop_id INT NOT NULL REFERENCES shop(id) ON DELETE CASCADE, total NUMERIC(10,2) NOT NULL, note TEXT NULL)",
                "CREATE INDEX orders_by_shop ON orders (shop_id, total)",
                "CREATE UNIQUE INDEX shop_name ON shop (name)",
                "CREATE TABLE audit (id INTEGER PRIMARY KEY, what TEXT NOT NULL)",
            ] {
                c.execute(sql, &[]).await.unwrap();
            }
        }
        let file = kernway_orm_sql::schema::dump(&db, &["audit"]).await.unwrap();
        assert!(file.contains("CREATE TABLE") && file.contains("orders_by_shop"), "{file}");
        assert!(!file.contains("audit"), "ignored tables are left out: {file}");
        let sync = SchemaSync::new(file.clone()).ignore_tables(["audit"]);
        let desired = sync.prepare(&scratch()).await.unwrap_or_else(|e| panic!("{e}\n{file}"));
        let plan = sync.plan(&desired, &db).await.unwrap();
        assert!(plan.is_empty(), "the dump plans nothing against its own database:\n{plan}\n--- file:\n{file}");
    });
}
