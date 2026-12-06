//! `kernway db plan|apply|dump` — the declarative schema from the command line
//! (KEP-0009), the way Prisma, Atlas and sqlx-cli work: the database from a URL
//! (`--url`, else `DATABASE_URL`), the schema file from `--schema`, else
//! `kernway.schema.file`, else `db/schema.sql`. The rest of `kernway.schema.*`
//! is read from the app's `application.properties` in the current directory,
//! so the command does what the app's own startup sync would.
//!
//! ```text
//! kernway db plan  [--url URL] [--schema FILE] [--allow KEY]... [--ignore TABLE]... [--exit-code]
//! kernway db apply [--url URL] [--schema FILE] [--allow KEY]... [--ignore TABLE]...
//! kernway db dump  [--url URL] [--ignore TABLE]...
//! ```
//!
//! `plan` changes nothing; with `--exit-code` it exits 2 when the database
//! differs from the file (as `git diff --exit-code` and Prisma's `migrate diff
//! --exit-code` do), for a CI step. `dump` prints a schema file for a database
//! that has none yet.

use kernway_config::Config;
use kernway_orm_sql::schema::{dump, SchemaConn, SchemaSync};
use kernway_orm_sql::SqlConnect;
use std::time::Duration;

/// What a `kernway db` command line asks for.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Args {
    pub command: String,
    pub url: Option<String>,
    pub schema: Option<String>,
    pub allow: Vec<String>,
    pub ignore: Vec<String>,
    pub exit_code: bool,
}

/// Exit status when `plan --exit-code` finds a difference.
pub const DIFFERS: u8 = 2;

pub fn parse(args: &[String]) -> Result<Args, String> {
    let mut out = Args::default();
    let mut it = args.iter();
    out.command = match it.next().map(String::as_str) {
        Some(c @ ("plan" | "apply" | "dump")) => c.to_string(),
        _ => return Err(USAGE.to_string()),
    };
    while let Some(arg) = it.next() {
        let mut value = |name: &str| it.next().cloned().ok_or_else(|| format!("{name} needs a value"));
        match arg.as_str() {
            "--url" => out.url = Some(value("--url")?),
            "--schema" => out.schema = Some(value("--schema")?),
            "--allow" => out.allow.push(value("--allow")?),
            "--ignore" => out.ignore.push(value("--ignore")?),
            "--exit-code" if out.command == "plan" => out.exit_code = true,
            other => return Err(format!("unknown argument `{other}`\n{USAGE}")),
        }
    }
    Ok(out)
}

pub const USAGE: &str = "usage:
  kernway db plan  [--url URL] [--schema FILE] [--allow KEY]... [--ignore TABLE]... [--exit-code]
  kernway db apply [--url URL] [--schema FILE] [--allow KEY]... [--ignore TABLE]...
  kernway db dump  [--url URL] [--ignore TABLE]...

The database comes from --url, else DATABASE_URL (postgres://, mysql://, sqlite:);
the schema file from --schema, else kernway.schema.file, else db/schema.sql.";

/// Run the command; the exit status on success (0, or [`DIFFERS`]).
pub fn run(args: &Args, config: &Config) -> Result<u8, String> {
    let url = match &args.url {
        Some(u) => u.clone(),
        None => std::env::var("DATABASE_URL").map_err(|_| "no database: pass --url or set DATABASE_URL".to_string())?,
    };
    let list = |key: &str| -> Vec<String> {
        config.get::<String>(key).map(|v: String| v.split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect()).unwrap_or_default()
    };
    let mut allow = list("kernway.schema.allow-destructive");
    allow.extend(args.allow.iter().cloned());
    let mut ignore = list("kernway.schema.ignore-tables");
    ignore.extend(args.ignore.iter().cloned());
    let job = Job { args, allow, ignore, config };
    let executor = rt_core::Executor::new().map_err(|e| format!("runtime: {e}"))?;
    let result = if url.starts_with("postgres://") || url.starts_with("postgresql://") {
        postgres(&job, &url, &executor)
    } else if url.starts_with("mysql://") {
        mysql(&job, &url, &executor)
    } else if url.starts_with("sqlite:") {
        sqlite(&job, &url, &executor)
    } else {
        Err(format!("{}: not a database URL kernway knows (postgres://, mysql://, sqlite:)", redact(&url)))
    };
    result
}

struct Job<'a> {
    args: &'a Args,
    allow: Vec<String>,
    ignore: Vec<String>,
    config: &'a Config,
}

#[cfg(feature = "db-postgres")]
fn postgres(job: &Job<'_>, url: &str, executor: &rt_core::Executor) -> Result<u8, String> {
    use kernway_orm_postgres::{PgConfig, PgConnect};
    let connect = PgConnect(PgConfig::from_url(url).map_err(|e| e.to_string())?);
    block(executor, job.run(&connect, &connect))
}
#[cfg(not(feature = "db-postgres"))]
fn postgres(_: &Job<'_>, _: &str, _: &rt_core::Executor) -> Result<u8, String> {
    Err("this kernway was built without PostgreSQL (feature db-postgres)".into())
}

#[cfg(feature = "db-mysql")]
fn mysql(job: &Job<'_>, url: &str, executor: &rt_core::Executor) -> Result<u8, String> {
    use kernway_orm_mysql::{MySqlConnect, MysqlConfig};
    let connect = MySqlConnect(MysqlConfig::from_url(url).map_err(|e| e.to_string())?);
    block(executor, job.run(&connect, &connect))
}
#[cfg(not(feature = "db-mysql"))]
fn mysql(_: &Job<'_>, _: &str, _: &rt_core::Executor) -> Result<u8, String> {
    Err("this kernway was built without MySQL (feature db-mysql)".into())
}

#[cfg(feature = "db-sqlite")]
fn sqlite(job: &Job<'_>, url: &str, executor: &rt_core::Executor) -> Result<u8, String> {
    use kernway_orm_sqlite::{SqliteConfig, SqliteConnect};
    let connect = SqliteConnect(SqliteConfig::from_url(url).map_err(|e| e.to_string())?);
    // SQLite resolves the file in an empty database of its own, in memory.
    let scratch = SqliteConnect(SqliteConfig::memory());
    block(executor, job.run(&scratch, &connect))
}
#[cfg(not(feature = "db-sqlite"))]
fn sqlite(_: &Job<'_>, _: &str, _: &rt_core::Executor) -> Result<u8, String> {
    Err("this kernway was built without SQLite (feature db-sqlite)".into())
}

#[allow(dead_code)] // unused when every driver feature is off
fn block<F: std::future::Future<Output = Result<u8, String>>>(executor: &rt_core::Executor, f: F) -> Result<u8, String> {
    executor.block_on(f).map_err(|e| format!("runtime: {e}"))?
}

impl Job<'_> {
    #[allow(dead_code)] // unused when every driver feature is off
    /// `scratch` resolves the schema file (the server itself for PostgreSQL and
    /// MySQL, which make a scratch namespace there); `connect` is the database.
    async fn run<C>(&self, scratch: &C, connect: &C) -> Result<u8, String>
    where
        C: SqlConnect,
        C::Sql: SchemaConn,
    {
        let ignore: Vec<&str> = self.ignore.iter().map(String::as_str).collect();
        if self.args.command == "dump" {
            print!("{}", dump(connect, &ignore).await.map_err(|e| e.to_string())?);
            return Ok(0);
        }
        let file = self
            .args
            .schema
            .clone()
            .or_else(|| self.config.get::<String>("kernway.schema.file"))
            .unwrap_or_else(|| "db/schema.sql".to_string());
        let sql = std::fs::read_to_string(&file).map_err(|e| format!("{file}: {e}"))?;
        let mut sync = SchemaSync::new(sql).allow(self.allow.iter().cloned()).ignore_tables(self.ignore.iter().cloned());
        if let Some(secs) = self.config.get::<u64>("kernway.schema.lock-timeout-secs") {
            sync = sync.lock_timeout(Duration::from_secs(secs));
        }
        if let Some(prefix) = self.config.get::<String>("kernway.schema.scratch-prefix") {
            sync = sync.scratch_prefix(prefix);
        }
        let desired = sync.prepare(scratch).await.map_err(|e| format!("{file}: {e}"))?;
        if self.args.command == "plan" {
            let plan = sync.plan(&desired, connect).await.map_err(|e| e.to_string())?;
            println!("{plan}");
            return Ok(if self.args.exit_code && !plan.is_empty() { DIFFERS } else { 0 });
        }
        let report = sync.apply(&desired, connect).await.map_err(|e| e.to_string())?;
        if report.applied.is_empty() {
            println!("nothing to apply");
        }
        for change in &report.applied {
            println!("applied: {change}");
        }
        for (change, why) in &report.held {
            println!("held back: {change} ({why}); allow with --allow {}", change.key());
        }
        Ok(0)
    }
}

/// The URL without its password, for an error message.
fn redact(url: &str) -> String {
    match (url.find("://"), url.rfind('@')) {
        (Some(s), Some(at)) if at > s => match url[s + 3..at].split_once(':') {
            Some((user, _)) => format!("{}{user}:***{}", &url[..s + 3], &url[at..]),
            None => url.to_string(),
        },
        _ => url.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(s: &str) -> Vec<String> {
        s.split_whitespace().map(String::from).collect()
    }

    #[test]
    fn flags_are_read_and_repeatable() {
        let a = parse(&args("plan --url sqlite:x.db --schema s.sql --allow drop-table:a --allow drop-column:b.c --ignore t --exit-code")).unwrap();
        assert_eq!(a.command, "plan");
        assert_eq!(a.url.as_deref(), Some("sqlite:x.db"));
        assert_eq!(a.schema.as_deref(), Some("s.sql"));
        assert_eq!(a.allow, ["drop-table:a", "drop-column:b.c"]);
        assert_eq!(a.ignore, ["t"]);
        assert!(a.exit_code);
    }

    #[test]
    fn unknown_commands_flags_and_missing_values_are_refused() {
        assert!(parse(&args("migrate")).is_err());
        assert!(parse(&args("plan --nope")).is_err());
        assert!(parse(&args("plan --url")).is_err());
        assert!(parse(&args("apply --exit-code")).is_err());
    }

    #[test]
    fn a_password_never_reaches_an_error() {
        assert_eq!(redact("redis://u:secret@h:1/0"), "redis://u:***@h:1/0");
        assert_eq!(redact("sqlite:a.db"), "sqlite:a.db");
    }
}
