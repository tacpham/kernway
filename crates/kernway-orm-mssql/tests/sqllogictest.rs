//! SQLite's official sqllogictest suite (<https://www.sqlite.org/sqllogictest/>)
//! against a live SQL Server, engine name `mssql`: each script on a fresh
//! database (`kw_slt_<n>`, one per runner thread, dropped and created again
//! per script, as `KERNWAY_MSSQL_SA_URL`). `KERNWAY_SLT_DIR` = the suite's
//! `test/` directory; optional `KERNWAY_SLT_FILTER` (path substrings, comma-separated) and
//! `KERNWAY_SLT_JOBS`.
#![cfg(feature = "mssql")]

use kernway_orm_mssql::{MssqlConnect, MssqlDriver};
use kernway_orm_sql::sqllogictest::{record_timeout, report, run_suite, SltHarness};
use std::sync::atomic::{AtomicUsize, Ordering};

static NEXT: AtomicUsize = AtomicUsize::new(0);
thread_local! {
    static DB: String = format!("kw_slt_{}", NEXT.fetch_add(1, Ordering::Relaxed));
}

#[derive(Clone)]
struct Mssql(String);

impl Mssql {
    /// The SA URL with another database.
    fn url(&self, db: &str) -> String {
        let (base, query) = self.0.split_once('?').map_or((self.0.as_str(), None), |(b, q)| (b, Some(q)));
        let host = base.rsplit_once('/').map_or(base, |(h, _)| h);
        match query {
            Some(q) => format!("{host}/{db}?{q}"),
            None => format!("{host}/{db}"),
        }
    }
}

fn drop_db(name: &str) -> String {
    format!("IF DB_ID('{name}') IS NOT NULL BEGIN ALTER DATABASE {name} SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE {name}; END")
}

impl SltHarness for Mssql {
    type Connect = MssqlConnect;
    type Db = MssqlDriver;
    fn engine(&self) -> &'static str {
        "mssql"
    }
    async fn fresh(&self) -> Result<MssqlDriver, String> {
        let name = DB.with(String::clone);
        let admin = MssqlDriver::connect(&self.0).await.map_err(|e| e.to_string())?;
        admin.execute(&drop_db(&name)).await.map_err(|e| e.to_string())?;
        admin.execute(&format!("CREATE DATABASE {name}")).await.map_err(|e| e.to_string())?;
        // The record timeout as the driver's commandTimeout (whole seconds):
        // an ATTENTION cancels the batch on the server.
        let url = self.url(&name);
        let sep = if url.contains('?') { '&' } else { '?' };
        let url = format!("{url}{sep}commandTimeout={}", record_timeout().as_secs().max(1));
        MssqlDriver::connect(&url).await.map_err(|e| e.to_string())
    }
    fn timed_out(&self, error: &str) -> bool {
        error.contains("cancelled after commandTimeout")
    }
}

#[test]
fn sqllogictest_suite() {
    let (Ok(dir), Ok(url)) = (std::env::var("KERNWAY_SLT_DIR"), std::env::var("KERNWAY_MSSQL_SA_URL")) else {
        return eprintln!("skip: KERNWAY_SLT_DIR / KERNWAY_MSSQL_SA_URL not set");
    };
    let jobs = std::env::var("KERNWAY_SLT_JOBS").ok().and_then(|j| j.parse().ok()).unwrap_or(8);
    let filter = std::env::var("KERNWAY_SLT_FILTER").ok();
    let h = Mssql(url);
    let groups = run_suite(&h, std::path::Path::new(&dir), filter.as_deref(), jobs);
    eprint!("{}", report("mssql", &groups));
    // Leave no scratch database behind.
    rt_core::Executor::new()
        .unwrap()
        .block_on(async {
            let admin = MssqlDriver::connect(&h.0).await.unwrap();
            for n in 0..NEXT.load(Ordering::Relaxed) {
                let _ = admin.execute(&drop_db(&format!("kw_slt_{n}"))).await;
            }
        })
        .unwrap();
    assert!(!groups.is_empty(), "no script under {dir}");
    // The scripts annotate few mssql differences: SQL the engine rejects is
    // reported (REJECTED, by error code) as a gap of the suite's dialect; a
    // result that differs is a failure.
    let wrong: u64 = groups.iter().map(|(_, t)| t.mismatched()).sum();
    let broken: usize = groups.iter().map(|(_, t)| t.broken.len()).sum();
    assert!(wrong == 0 && broken == 0, "sqllogictest/mssql: {wrong} wrong results, {broken} files could not run");
}
