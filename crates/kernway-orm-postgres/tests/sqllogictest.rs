//! SQLite's official sqllogictest suite (<https://www.sqlite.org/sqllogictest/>)
//! against a live PostgreSQL, engine name `postgresql`: each script on a
//! fresh database (`kw_slt_<n>`, one per runner thread, dropped and created
//! again per script; the `KERNWAY_PG_URL` role may create databases).
//! `KERNWAY_SLT_DIR` = the suite's `test/` directory; optional
//! `KERNWAY_SLT_FILTER` (path substrings, comma-separated) and `KERNWAY_SLT_JOBS`.
#![cfg(feature = "postgres")]

use kernway_orm_postgres::{PgConnect, PostgresDriver};
use kernway_orm_sql::sqllogictest::{record_timeout, report, run_suite, SltHarness};
use std::sync::atomic::{AtomicUsize, Ordering};

static NEXT: AtomicUsize = AtomicUsize::new(0);
thread_local! {
    static DB: String = format!("kw_slt_{}", NEXT.fetch_add(1, Ordering::Relaxed));
}

#[derive(Clone)]
struct Pg(String);

impl Pg {
    /// The URL with another database.
    fn url(&self, db: &str) -> String {
        let (base, query) = self.0.split_once('?').map_or((self.0.as_str(), None), |(b, q)| (b, Some(q)));
        let host = base.rsplit_once('/').map_or(base, |(h, _)| h);
        match query {
            Some(q) => format!("{host}/{db}?{q}"),
            None => format!("{host}/{db}"),
        }
    }
}

impl SltHarness for Pg {
    type Connect = PgConnect;
    type Db = PostgresDriver;
    fn engine(&self) -> &'static str {
        "postgresql"
    }
    async fn fresh(&self) -> Result<PostgresDriver, String> {
        let name = DB.with(String::clone);
        let admin = PostgresDriver::connect(&self.0).await.map_err(|e| e.to_string())?;
        admin.execute(&format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)")).await.map_err(|e| e.to_string())?;
        admin.execute(&format!("CREATE DATABASE {name}")).await.map_err(|e| e.to_string())?;
        // The record timeout as the server's statement_timeout: it cancels
        // the statement itself (SQLSTATE 57014).
        let url = self.url(&name);
        let sep = if url.contains('?') { '&' } else { '?' };
        let url = format!("{url}{sep}options=-c%20statement_timeout%3D{}", record_timeout().as_millis().max(1));
        PostgresDriver::connect(&url).await.map_err(|e| e.to_string())
    }
    fn timed_out(&self, error: &str) -> bool {
        error.contains("ERROR 57014:")
    }
    fn known_mismatch(&self, file: &str, _line: usize, sql: &str) -> Option<&'static str> {
        // The scripts' engines keep integer arithmetic where PostgreSQL's
        // typing does not: avg(integer) is numeric, NULLIF takes the common
        // type of both arguments (NULLIF(-21, 99::real) is double precision),
        // so a division after them is exact (`SELECT nullif(-21, 99::real) / 88`
        // = -0.2386…, SQLite: 0).
        let upper = sql.to_ascii_uppercase();
        if upper.contains('/') && upper.contains("AVG") {
            return Some("avg(integer) is numeric in PostgreSQL: a division after it is exact");
        }
        if upper.contains('/') && upper.contains("NULLIF") && upper.contains("AS REAL") {
            return Some("NULLIF takes its arguments' common type in PostgreSQL (real): a division after it is exact");
        }
        // Reads after SQLite-only statements PostgreSQL rejected (REPLACE,
        // INSERT OR REPLACE, a column assigned twice in one UPDATE).
        (file.ends_with("evidence/slt_lang_replace.test") || file.ends_with("evidence/slt_lang_update.test"))
            .then_some("reads after a SQLite-only REPLACE / repeated SET column PostgreSQL rejected")
    }
}

#[test]
fn sqllogictest_suite() {
    let (Ok(dir), Ok(url)) = (std::env::var("KERNWAY_SLT_DIR"), std::env::var("KERNWAY_PG_URL")) else {
        return eprintln!("skip: KERNWAY_SLT_DIR / KERNWAY_PG_URL not set");
    };
    let jobs = std::env::var("KERNWAY_SLT_JOBS").ok().and_then(|j| j.parse().ok()).unwrap_or(8);
    let filter = std::env::var("KERNWAY_SLT_FILTER").ok();
    let h = Pg(url);
    let groups = run_suite(&h, std::path::Path::new(&dir), filter.as_deref(), jobs);
    eprint!("{}", report("postgresql", &groups));
    // Leave no scratch database behind.
    rt_core::Executor::new()
        .unwrap()
        .block_on(async {
            let admin = PostgresDriver::connect(&h.0).await.unwrap();
            for n in 0..NEXT.load(Ordering::Relaxed) {
                let _ = admin.execute(&format!("DROP DATABASE IF EXISTS kw_slt_{n} WITH (FORCE)")).await;
            }
        })
        .unwrap();
    assert!(!groups.is_empty(), "no script under {dir}");
    // The scripts annotate few postgresql differences: SQL the engine rejects is
    // reported (REJECTED, by error code) as a gap of the suite's dialect; a
    // result that differs is a failure.
    let wrong: u64 = groups.iter().map(|(_, t)| t.mismatched()).sum();
    let broken: usize = groups.iter().map(|(_, t)| t.broken.len()).sum();
    assert!(wrong == 0 && broken == 0, "sqllogictest/postgresql: {wrong} wrong results, {broken} files could not run");
}
