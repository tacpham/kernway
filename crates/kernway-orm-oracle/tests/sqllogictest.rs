//! SQLite's official sqllogictest suite (<https://www.sqlite.org/sqllogictest/>)
//! against a live Oracle Database, engine name `oracle`: each script in a
//! fresh schema (a new user `kw_slt_<thread>_<n>` created by `system`; the
//! thread's previous one is dropped first, every one at the end).
//! `KERNWAY_ORACLE_HOST` as the other live tests (`system` / `oracle_pw`, as
//! acceptance/run.sh starts the container); `KERNWAY_SLT_DIR` = the suite's
//! `test/` directory; optional `KERNWAY_SLT_FILTER` (path substrings, comma-separated) and
//! `KERNWAY_SLT_JOBS`.

use kernway_orm_oracle::{OracleConnect, OracleDriver};
use kernway_orm_sql::sqllogictest::{report, run_suite, SltHarness};
use std::cell::{Cell, RefCell};
use std::sync::atomic::{AtomicUsize, Ordering};

static THREAD: AtomicUsize = AtomicUsize::new(0);
thread_local! {
    static ME: usize = THREAD.fetch_add(1, Ordering::Relaxed);
    static SEQ: Cell<usize> = const { Cell::new(0) };
    static LAST: RefCell<Option<String>> = const { RefCell::new(None) };
}

#[derive(Clone)]
struct Oracle(String);

impl Oracle {
    fn system(&self) -> String {
        format!("oracle://system:oracle_pw@{}:1521/FREEPDB1", self.0)
    }
}

impl SltHarness for Oracle {
    type Connect = OracleConnect;
    type Db = OracleDriver;
    fn engine(&self) -> &'static str {
        "oracle"
    }
    async fn fresh(&self) -> Result<OracleDriver, String> {
        let name = format!("kw_slt_{}_{}", ME.with(|m| *m), SEQ.with(|s| s.replace(s.get() + 1)));
        let admin = OracleDriver::connect(&self.system()).await.map_err(|e| e.to_string())?;
        // The previous script's sessions may still be closing: its user
        // goes now if it can, at the end otherwise.
        if let Some(old) = LAST.with(|l| l.borrow_mut().take()) {
            let _ = admin.execute(&format!("DROP USER {old} CASCADE")).await;
        }
        admin.execute(&format!("CREATE USER {name} IDENTIFIED BY kw_slt_pw QUOTA UNLIMITED ON USERS")).await.map_err(|e| e.to_string())?;
        admin
            .execute(&format!("GRANT CREATE SESSION, CREATE TABLE, CREATE VIEW, CREATE TRIGGER, CREATE SEQUENCE TO {name}"))
            .await
            .map_err(|e| e.to_string())?;
        LAST.with(|l| *l.borrow_mut() = Some(name.clone()));
        OracleDriver::connect(&format!("oracle://{name}:kw_slt_pw@{}:1521/FREEPDB1", self.0)).await.map_err(|e| e.to_string())
    }
    fn known_mismatch(&self, file: &str, _line: usize, sql: &str) -> Option<&'static str> {
        // NUMBER division is exact (7 / 2 = 3.5); the scripts record the
        // integer division of SQLite / MySQL DIV / SQL Server.
        if sql.contains('/') {
            return Some("Oracle `/` divides exactly (NUMBER), the scripts expect integer division");
        }
        // Reads after `UPDATE t1 SET x=3, x=4, x=5` (SQLite: the last one
        // wins), which Oracle rejects.
        file.ends_with("evidence/slt_lang_update.test").then_some("reads after a column assigned twice in one UPDATE, which Oracle rejected")
    }
}

#[test]
fn sqllogictest_suite() {
    let (Ok(dir), Ok(host)) = (std::env::var("KERNWAY_SLT_DIR"), std::env::var("KERNWAY_ORACLE_HOST")) else {
        return eprintln!("skip: KERNWAY_SLT_DIR / KERNWAY_ORACLE_HOST not set");
    };
    let jobs = std::env::var("KERNWAY_SLT_JOBS").ok().and_then(|j| j.parse().ok()).unwrap_or(8);
    let filter = std::env::var("KERNWAY_SLT_FILTER").ok();
    let h = Oracle(host);
    let groups = run_suite(&h, std::path::Path::new(&dir), filter.as_deref(), jobs);
    eprint!("{}", report("oracle", &groups));
    // Leave no scratch user behind.
    rt_core::Executor::new()
        .unwrap()
        .block_on(async {
            let admin = OracleDriver::connect(&h.system()).await.unwrap();
            let users = admin.query("SELECT username FROM dba_users WHERE username LIKE 'KW\\_SLT\\_%' ESCAPE '\\'", &[]).await.unwrap();
            for row in users.rows {
                if let Some(kernway_orm_sql::Value::Text(u)) = row.first() {
                    let _ = admin.execute(&format!("DROP USER {u} CASCADE")).await;
                }
            }
        })
        .unwrap();
    assert!(!groups.is_empty(), "no script under {dir}");
    // The scripts annotate few oracle differences: SQL the engine rejects is
    // reported (REJECTED, by error code) as a gap of the suite's dialect; a
    // result that differs is a failure.
    let wrong: u64 = groups.iter().map(|(_, t)| t.mismatched()).sum();
    let broken: usize = groups.iter().map(|(_, t)| t.broken.len()).sum();
    assert!(wrong == 0 && broken == 0, "sqllogictest/oracle: {wrong} wrong results, {broken} files could not run");
}
