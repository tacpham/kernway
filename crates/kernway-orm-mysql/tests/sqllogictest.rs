//! SQLite's official sqllogictest suite (<https://www.sqlite.org/sqllogictest/>)
//! against a live MySQL / MariaDB, engine name `mysql`: each script on a
//! fresh database (`kw_slt_<n>`, one per runner thread, dropped and created
//! again per script; `KERNWAY_MYSQL_ROOT_URL` may create databases).
//! `KERNWAY_SLT_DIR` = the suite's `test/` directory; optional
//! `KERNWAY_SLT_FILTER` (path substrings, comma-separated) and `KERNWAY_SLT_JOBS`.
#![cfg(feature = "mysql")]

use kernway_orm_mysql::{MySqlConnect, MySqlDriver};
use kernway_orm_sql::sqllogictest::{render, report, run_suite, SltHarness};
use std::sync::atomic::{AtomicUsize, Ordering};

static NEXT: AtomicUsize = AtomicUsize::new(0);
thread_local! {
    static DB: String = format!("kw_slt_{}", NEXT.fetch_add(1, Ordering::Relaxed));
}

/// Records where MariaDB 11.8 gives another result than the scripts record
/// (made with MySQL): each one checked against the `mariadb` command-line
/// client on the same data, which returns what the driver read.
const MARIADB_RESULTS: &[(&str, usize)] = &[
    ("index/random/10/slt_good_10.test", 54200),
    ("index/random/10/slt_good_10.test", 54205),
    ("index/random/10/slt_good_10.test", 54210),
    ("index/random/10/slt_good_10.test", 54215),
    ("index/random/10/slt_good_14.test", 41903),
    ("index/random/10/slt_good_14.test", 41915),
    ("index/random/10/slt_good_14.test", 41939),
    ("random/aggregates/slt_good_115.test", 41909),
    ("random/groupby/slt_good_12.test", 49922),
    ("random/groupby/slt_good_12.test", 49929),
    ("random/groupby/slt_good_12.test", 72472),
    ("random/groupby/slt_good_12.test", 72479),
];

/// The root URL, and whether the server is MariaDB.
#[derive(Clone)]
struct MySql(String, bool);

impl MySql {
    /// The root URL with another database.
    fn url(&self, db: &str) -> String {
        let (base, query) = self.0.split_once('?').map_or((self.0.as_str(), None), |(b, q)| (b, Some(q)));
        let host = base.rsplit_once('/').map_or(base, |(h, _)| h);
        match query {
            Some(q) => format!("{host}/{db}?{q}"),
            None => format!("{host}/{db}"),
        }
    }
}

impl SltHarness for MySql {
    type Connect = MySqlConnect;
    type Db = MySqlDriver;
    fn engine(&self) -> &'static str {
        "mysql"
    }
    async fn fresh(&self) -> Result<MySqlDriver, String> {
        let name = DB.with(String::clone);
        let admin = MySqlDriver::connect(&self.0).await.map_err(|e| e.to_string())?;
        admin.execute(&format!("DROP DATABASE IF EXISTS {name}")).await.map_err(|e| e.to_string())?;
        admin.execute(&format!("CREATE DATABASE {name}")).await.map_err(|e| e.to_string())?;
        MySqlDriver::connect(&self.url(&name)).await.map_err(|e| e.to_string())
    }
    fn known_difference(&self, file: &str, sql: &str, error: &str) -> Option<&'static str> {
        // ER_TOO_MANY_TABLES: "MySQL can only use 61 tables in a join"
        // (MariaDB: the same code and limit).
        if self.1 && error.contains("error 1052:") && sql.contains("HAVING") {
            return Some("MariaDB: a select alias that is also a column name is ambiguous in HAVING (ER_NON_UNIQ_ERROR 1052)");
        }
        if error.contains("error 1116:") {
            return Some("a join of more than 61 tables (ER_TOO_MANY_TABLES 1116)");
        }
        // The evidence/ scripts test SQLite's documented language; they
        // annotate mssql, not mysql, where these differ.
        let sql = sql.trim_start();
        if file.ends_with("evidence/slt_lang_createtrigger.test") || file.ends_with("evidence/slt_lang_droptrigger.test") {
            return (sql.starts_with("CREATE TRIGGER") || sql.starts_with("DROP TRIGGER"))
                .then_some("SQLite trigger syntax (no FOR EACH ROW, a BEGIN … END body); the scripts annotate mssql only");
        }
        if file.ends_with("evidence/slt_lang_dropindex.test") && sql.starts_with("DROP INDEX") && !sql.contains(" ON ") {
            return Some("DROP INDEX without ON <table> (MySQL needs the table)");
        }
        if file.ends_with("evidence/slt_lang_createview.test") && error.is_empty() && (sql.starts_with("DELETE") || sql.starts_with("UPDATE")) {
            return Some("MySQL views are updatable (the script annotates the same for mssql)");
        }
        None
    }
    fn known_mismatch(&self, file: &str, line: usize, _sql: &str) -> Option<&'static str> {
        (self.1 && MARIADB_RESULTS.iter().any(|(f, l)| *l == line && file.ends_with(f)))
            .then_some("MariaDB's own result (the mariadb client returns the same on the same data)")
    }
}

#[test]
fn sqllogictest_suite() {
    let (Ok(dir), Ok(url)) = (std::env::var("KERNWAY_SLT_DIR"), std::env::var("KERNWAY_MYSQL_ROOT_URL")) else {
        return eprintln!("skip: KERNWAY_SLT_DIR / KERNWAY_MYSQL_ROOT_URL not set");
    };
    let jobs = std::env::var("KERNWAY_SLT_JOBS").ok().and_then(|j| j.parse().ok()).unwrap_or(8);
    let filter = std::env::var("KERNWAY_SLT_FILTER").ok();
    // select5 joins up to 64 tables; the default exhaustive join-order
    // search (optimizer_search_depth=62) takes minutes per query there, so
    // the server picks the depth itself while the suite runs. The suite's
    // MySQL results predate ONLY_FULL_GROUP_BY in the default sql_mode
    // (MySQL 5.7): random/groupby selects columns the GROUP BY does not
    // determine, so that mode is off while the suite runs. Both are put back
    // at the end.
    let ex = rt_core::Executor::new().unwrap();
    let (mariadb, depth, mode) = ex
        .block_on(async {
            let admin = MySqlDriver::connect(&url).await.unwrap();
            let scalar = |sql: &'static str, t: u8| {
                let admin = &admin;
                async move { render(&admin.query_scalar(sql, &[]).await.unwrap(), t) }
            };
            let mariadb = scalar("SELECT VERSION()", b'T').await.contains("MariaDB");
            let depth = scalar("SELECT @@GLOBAL.optimizer_search_depth", b'I').await;
            let mode = scalar("SELECT @@GLOBAL.sql_mode", b'T').await;
            admin.execute("SET GLOBAL optimizer_search_depth = 0").await.unwrap();
            admin.execute("SET GLOBAL sql_mode = REPLACE(@@GLOBAL.sql_mode, 'ONLY_FULL_GROUP_BY', '')").await.unwrap();
            (mariadb, depth, mode)
        })
        .unwrap();
    let h = MySql(url, mariadb);
    let groups = run_suite(&h, std::path::Path::new(&dir), filter.as_deref(), jobs);
    eprint!("{}", report("mysql", &groups));
    // Leave no scratch database behind.
    ex.block_on(async {
        let admin = MySqlDriver::connect(&h.0).await.unwrap();
        let _ = admin.execute(&format!("SET GLOBAL optimizer_search_depth = {depth}")).await;
        let _ = admin.execute(&format!("SET GLOBAL sql_mode = '{mode}'")).await;
        for n in 0..NEXT.load(Ordering::Relaxed) {
            let _ = admin.execute(&format!("DROP DATABASE IF EXISTS kw_slt_{n}")).await;
        }
    })
    .unwrap();
    assert!(!groups.is_empty(), "no script under {dir}");
    let failed: u64 = groups.iter().map(|(_, t)| t.failed).sum();
    let broken: usize = groups.iter().map(|(_, t)| t.broken.len()).sum();
    assert!(failed == 0 && broken == 0, "sqllogictest/mysql: {failed} records failed, {broken} files could not run");
}
