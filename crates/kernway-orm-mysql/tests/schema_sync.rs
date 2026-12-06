//! Declarative schema (KEP-0009) against a real MySQL / MariaDB server.
//!
//! Needs `KERNWAY_MYSQL_ROOT_URL` (a user that may create databases — the scratch
//! namespace the schema file is resolved in). Each test works in its own database.
#![cfg(feature = "mysql")]

use kernway_orm_mysql::{MySqlConnect, MysqlConfig};
use kernway_orm_sql::schema::{Change, Safety, SchemaSync};
use kernway_orm_sql::{SqlConn, Value};
use kernway_wire::Connect;

fn root_url() -> String {
    std::env::var("KERNWAY_MYSQL_ROOT_URL").expect("KERNWAY_MYSQL_ROOT_URL (a user allowed to CREATE DATABASE)")
}

fn run<F: std::future::Future<Output = ()>>(f: F) {
    // Like the other driver tests: no server configured, nothing to test against.
    if std::env::var_os("KERNWAY_MYSQL_ROOT_URL").is_none() {
        eprintln!("skipped: KERNWAY_MYSQL_ROOT_URL is not set");
        return;
    }
    rt_core::Executor::new().unwrap().block_on(f).unwrap();
}

/// The tests share one server and look at server-wide state (scratch databases), so
/// they take turns.
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn serial() -> std::sync::MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// A connector for database `db`.
fn connector(db: &str) -> MySqlConnect {
    let mut cfg = MysqlConfig::from_url(&root_url()).unwrap();
    cfg.database = Some(db.to_string());
    MySqlConnect(cfg)
}

/// A fresh, empty database named `db`, and a connector for it.
async fn fresh(db: &str) -> MySqlConnect {
    let root = MySqlConnect(MysqlConfig::from_url(&root_url()).unwrap());
    let mut c = root.connect().await.unwrap();
    c.execute(&format!("DROP DATABASE IF EXISTS `{db}`"), &[]).await.unwrap();
    c.execute(&format!("CREATE DATABASE `{db}`"), &[]).await.unwrap();
    connector(db)
}

async fn scalar(connect: &MySqlConnect, sql: &str) -> Value {
    let mut c = connect.connect().await.unwrap();
    c.query_rows(sql, &[]).await.unwrap().rows.into_iter().next().and_then(|r| r.into_iter().next()).unwrap_or(Value::Null)
}

const V1: &str = "
CREATE TABLE staff (
  id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
  name VARCHAR(50) NOT NULL,
  phone VARCHAR(20) NULL,
  legacy INT NULL
);
CREATE INDEX staff_name ON staff (name);
";

const V2: &str = "
CREATE TABLE staff (
  id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
  name VARCHAR(100) NOT NULL,
  phone_number VARCHAR(20) NULL,  -- kw: renamed-from phone
  pin VARCHAR(8) NULL,
  active TINYINT NOT NULL DEFAULT 1
);
CREATE INDEX staff_name ON staff (name);
CREATE TABLE shift (
  id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
  staff_id BIGINT NOT NULL,
  CONSTRAINT shift_staff FOREIGN KEY (staff_id) REFERENCES staff (id) ON DELETE CASCADE
);
";

#[test]
fn an_empty_database_is_created_then_left_alone() {
    let _turn = serial();
    run(async {
        let db = fresh("kw_schema_empty").await;
        let sync = SchemaSync::new(V1);
        let desired = sync.prepare(&db).await.unwrap();
        let report = sync.apply(&desired, &db).await.unwrap();
        let keys: Vec<String> = report.applied.iter().map(Change::key).collect();
        assert_eq!(keys, ["create-table:staff", "create-index:staff.staff_name"]);
        assert!(report.held.is_empty());
        // Applied, so the database now matches: nothing more to do.
        assert!(sync.plan(&desired, &db).await.unwrap().is_empty());
        let again = sync.apply(&desired, &db).await.unwrap();
        assert!(again.applied.is_empty());
        // One history row for the one run that changed something.
        assert_eq!(scalar(&db, "SELECT COUNT(*) FROM kw_schema_history").await.as_i64(), Some(1));
    });
}

#[test]
fn an_existing_database_follows_the_file_and_keeps_its_data() {
    let _turn = serial();
    run(async {
        let db = fresh("kw_schema_evolve").await;
        let v1 = SchemaSync::new(V1);
        v1.apply(&v1.prepare(&db).await.unwrap(), &db).await.unwrap();
        db.connect().await.unwrap().execute("INSERT INTO staff (name, phone, legacy) VALUES ('Ana', '555-0100', 7)", &[]).await.unwrap();

        let v2 = SchemaSync::new(V2);
        let desired = v2.prepare(&db).await.unwrap();
        let plan = v2.plan(&desired, &db).await.unwrap();
        let applied: Vec<String> = plan.apply.iter().map(Change::key).collect();
        assert_eq!(
            applied,
            [
                "create-table:shift",
                "alter-column:staff.name",
                "rename-column:staff.phone_number",
                "add-column:staff.pin",
                "add-column:staff.active",
                "add-foreign-key:shift.shift_staff",
            ]
        );
        let held: Vec<String> = plan.held.iter().map(|(c, _)| c.key()).collect();
        assert_eq!(held, ["drop-column:staff.legacy"], "dropping data waits for the operator");

        let report = v2.apply(&desired, &db).await.unwrap();
        assert_eq!(report.applied.len(), 6);
        // The renamed column kept its value; the widened one accepts longer names.
        assert_eq!(scalar(&db, "SELECT phone_number FROM staff").await.as_str(), Some("555-0100"));
        assert_eq!(scalar(&db, "SELECT active FROM staff").await.as_i64(), Some(1), "the default filled the existing row");
        db.connect().await.unwrap().execute(&format!("UPDATE staff SET name = '{}'", "x".repeat(90)), &[]).await.unwrap();
        // The column is still there, held back…
        assert_eq!(scalar(&db, "SELECT legacy FROM staff").await.as_i64(), Some(7));
        // …until the operator names it.
        let allowed = SchemaSync::new(V2).allow(["drop-column:staff.legacy"]);
        let report = allowed.apply(&desired, &db).await.unwrap();
        assert_eq!(report.applied.iter().map(Change::key).collect::<Vec<_>>(), ["drop-column:staff.legacy"]);
        assert!(allowed.plan(&desired, &db).await.unwrap().is_empty(), "fully in sync now");
    });
}

#[test]
fn a_bad_schema_file_fails_in_the_scratch_and_leaves_nothing_behind() {
    let _turn = serial();
    run(async {
        let db = fresh("kw_schema_bad").await;
        let err = SchemaSync::new("CREATE TABLE broken (id BIGINT NOT NULL PRIMARY KEY, oops NOT_A_TYPE)").prepare(&db).await;
        assert!(err.is_err(), "a syntax error surfaces from prepare");
        let left = scalar(&db, "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name LIKE '\\_kw\\_scratch\\_%'").await;
        assert_eq!(left.as_i64(), Some(0), "the scratch database was dropped");
        // The real database was never touched.
        assert_eq!(scalar(&db, "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE()").await.as_i64(), Some(0));
    });
}

#[test]
fn two_instances_syncing_at_once_apply_each_change_once() {
    if std::env::var_os("KERNWAY_MYSQL_ROOT_URL").is_none() {
        return; // no server configured (see `run`)
    }
    let _turn = serial();
    let db = {
        let mut out = None;
        run(async { out = Some(fresh("kw_schema_race").await) });
        out.unwrap()
    };
    let desired = {
        let mut out = None;
        run(async { out = Some(SchemaSync::new(V2).prepare(&db).await.unwrap()) });
        out.unwrap()
    };
    let reports: Vec<usize> = std::thread::scope(|s| {
        let handles: Vec<_> = (0..4)
            .map(|_| {
                let desired = desired.clone();
                s.spawn(move || {
                    let db = connector("kw_schema_race");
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
    assert_eq!(sorted, [0, 0, 0, 4], "{reports:?}");
    run(async {
        assert_eq!(scalar(&db, "SELECT COUNT(*) FROM kw_schema_history").await.as_i64(), Some(1));
    });
}

#[test]
fn a_destructive_change_is_classed_held_with_its_reason() {
    let _turn = serial();
    run(async {
        let db = fresh("kw_schema_held").await;
        let v1 = SchemaSync::new(V1);
        v1.apply(&v1.prepare(&db).await.unwrap(), &db).await.unwrap();
        let narrower = V1.replace("VARCHAR(50)", "VARCHAR(10)");
        let sync = SchemaSync::new(narrower);
        let plan = sync.plan(&sync.prepare(&db).await.unwrap(), &db).await.unwrap();
        assert_eq!(plan.apply.len(), 0);
        let (change, why) = &plan.held[0];
        assert_eq!(change.key(), "alter-column:staff.name");
        assert!(matches!(change.safety(), Safety::Held(_)));
        assert!(why.contains("type"), "{why}");
        assert!(plan.to_string().contains("allow-destructive = alter-column:staff.name"));
    });
}

/// A user granted rights by name pattern (`ALL ON kwapp\_%.*`, plus `CREATE` and
/// `DROP` server-wide) may create the default scratch database but not reference
/// its tables in a foreign key. With a scratch prefix inside its pattern, the
/// same schema resolves.
#[test]
fn a_user_granted_by_name_pattern_resolves_in_a_scratch_named_for_it() {
    let _turn = serial();
    run(async {
        let root = MySqlConnect(MysqlConfig::from_url(&root_url()).unwrap());
        let mut c = root.connect().await.unwrap();
        for sql in [
            "DROP USER IF EXISTS 'kw_prefixed'@'%'",
            "CREATE USER 'kw_prefixed'@'%' IDENTIFIED BY 'kw-prefixed-pw'",
            "GRANT ALL ON `kwapp\\_%`.* TO 'kw_prefixed'@'%'",
            "GRANT CREATE, DROP ON *.* TO 'kw_prefixed'@'%'",
        ] {
            c.execute(sql, &[]).await.unwrap();
        }
        let mut cfg = MysqlConfig::from_url(&root_url()).unwrap();
        cfg.user = "kw_prefixed".into();
        cfg.password = "kw-prefixed-pw".into();
        cfg.database = None;
        let user = MySqlConnect(cfg);

        let denied = SchemaSync::new(V2).prepare(&user).await;
        assert!(denied.is_err(), "REFERENCES is denied in `_kw_scratch_…`");

        let desired = SchemaSync::new(V2).scratch_prefix("kwapp_scratch_").prepare(&user).await;
        assert!(desired.is_ok(), "{:?}", desired.err());

        let left = scalar(&root, "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name LIKE 'kwapp\\_scratch\\_%' OR schema_name LIKE '\\_kw\\_scratch\\_%'").await;
        assert_eq!(left.as_i64(), Some(0), "both scratch databases were dropped");

        for bad in ["", "app-scratch", "app`; DROP", &"x".repeat(48)] {
            assert!(SchemaSync::new(V2).scratch_prefix(bad).prepare(&user).await.is_err(), "prefix {bad:?} is refused");
        }
        c.execute("DROP USER 'kw_prefixed'@'%'", &[]).await.unwrap();
    });
}

#[test]
fn a_dumped_schema_resolves_back_to_the_database_it_came_from() {
    let _turn = serial();
    run(async {
        let db = fresh("kw_schema_dump").await;
        {
            let mut c = db.connect().await.unwrap();
            for sql in [
                // Created child first: the dump must still run in order.
                "CREATE TABLE shop (id BIGINT AUTO_INCREMENT PRIMARY KEY, name VARCHAR(80) NOT NULL, opened INT NULL DEFAULT 0)",
                "CREATE TABLE orders (id BIGINT AUTO_INCREMENT PRIMARY KEY, shop_id BIGINT NOT NULL, total NUMERIC(10,2) NOT NULL, note TEXT NULL, CONSTRAINT orders_shop FOREIGN KEY (shop_id) REFERENCES shop (id) ON DELETE CASCADE)",
                "CREATE INDEX orders_by_shop ON orders (shop_id, total)",
                "CREATE UNIQUE INDEX shop_name ON shop (name)",
                "CREATE TABLE audit (id BIGINT AUTO_INCREMENT PRIMARY KEY, what TEXT NOT NULL)",
            ] {
                c.execute(sql, &[]).await.unwrap();
            }
        }
        let file = kernway_orm_sql::schema::dump(&db, &["audit"]).await.unwrap();
        assert!(!file.contains("audit"), "ignored tables are left out: {file}");
        let sync = SchemaSync::new(file.clone()).ignore_tables(["audit"]);
        let desired = sync.prepare(&db).await.unwrap_or_else(|e| panic!("{e}\n{file}"));
        let plan = sync.plan(&desired, &db).await.unwrap();
        assert!(plan.is_empty(), "the dump plans nothing against its own database:\n{plan}\n--- file:\n{file}");
    });
}
