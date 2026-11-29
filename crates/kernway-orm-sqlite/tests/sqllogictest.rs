//! SQLite's official sqllogictest suite (<https://www.sqlite.org/sqllogictest/>)
//! through this driver, each script on a fresh in-memory database.
//! `KERNWAY_SLT_DIR` = the suite's `test/` directory (see
//! `crates/kernway-orm-sql/tests/support/slt-fetch.sh`); optional
//! `KERNWAY_SLT_FILTER` (path substrings, comma-separated) and `KERNWAY_SLT_JOBS`.

use kernway_orm_sql::sqllogictest::{report, run_suite, SltHarness};
use kernway_orm_sqlite::{SqliteConfig, SqliteConnect, SqliteDriver};

#[derive(Clone)]
struct Sqlite;

impl SltHarness for Sqlite {
    type Connect = SqliteConnect;
    type Db = SqliteDriver;
    fn engine(&self) -> &'static str {
        "sqlite"
    }
    async fn fresh(&self) -> Result<SqliteDriver, String> {
        SqliteDriver::with_config(SqliteConfig::memory()).await.map_err(|e| e.to_string())
    }
    fn statements_as_scripts(&self) -> bool {
        true
    }
    fn step_errors_read_as_empty(&self) -> bool {
        true
    }
}

#[test]
fn sqllogictest_suite() {
    let Ok(dir) = std::env::var("KERNWAY_SLT_DIR") else { return eprintln!("skip: KERNWAY_SLT_DIR not set") };
    let jobs = std::env::var("KERNWAY_SLT_JOBS").ok().and_then(|j| j.parse().ok()).unwrap_or_else(|| std::thread::available_parallelism().map_or(4, |n| n.get()));
    let filter = std::env::var("KERNWAY_SLT_FILTER").ok();
    let groups = run_suite(&Sqlite, std::path::Path::new(&dir), filter.as_deref(), jobs);
    eprint!("{}", report("sqlite", &groups));
    assert!(!groups.is_empty(), "no script under {dir}");
    let failed: u64 = groups.iter().map(|(_, t)| t.failed).sum();
    let broken: usize = groups.iter().map(|(_, t)| t.broken.len()).sum();
    assert!(failed == 0 && broken == 0, "sqllogictest/sqlite: {failed} records failed, {broken} files could not run");
}
