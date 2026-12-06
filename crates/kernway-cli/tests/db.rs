//! `kernway db` end to end on a SQLite file (KEP-0009): the binary as a user runs
//! it, from an app directory with `db/schema.sql` and `application.properties`.

#![cfg(feature = "db-sqlite")]

use std::path::{Path, PathBuf};
use std::process::Command;

struct App(PathBuf);

impl App {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("kernway-cli-db-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("db")).unwrap();
        App(dir)
    }

    fn schema(&self, sql: &str) {
        std::fs::write(self.0.join("db/schema.sql"), sql).unwrap();
    }

    /// Run `kernway db <args>`; (exit code, stdout, stderr).
    fn db(&self, args: &[&str], env: &[(&str, &str)]) -> (i32, String, String) {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_kernway"));
        cmd.current_dir(&self.0).arg("db").args(args).env_remove("DATABASE_URL");
        for (k, v) in env {
            cmd.env(k, v);
        }
        let out = cmd.output().unwrap();
        (out.status.code().unwrap_or(-1), String::from_utf8_lossy(&out.stdout).into_owned(), String::from_utf8_lossy(&out.stderr).into_owned())
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for App {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const URL: &str = "sqlite:app.db";

#[test]
fn plan_apply_and_dump_follow_the_schema_file() {
    let app = App::new("cycle");
    app.schema("CREATE TABLE staff (id INTEGER NOT NULL PRIMARY KEY, name TEXT NOT NULL);\nCREATE TABLE old_audit (id INTEGER PRIMARY KEY);\n");

    // A plan changes nothing and, with --exit-code, says the database differs.
    let (code, out, _) = app.db(&["plan", "--url", URL, "--exit-code"], &[]);
    assert_eq!(code, 2, "{out}");
    assert!(out.contains("CREATE TABLE \"staff\""), "{out}");
    let (code, out, _) = app.db(&["plan", "--url", URL, "--exit-code"], &[]);
    assert_eq!(code, 2, "a plan must not have applied anything: {out}");

    // DATABASE_URL stands in for --url.
    let (code, out, err) = app.db(&["apply"], &[("DATABASE_URL", URL)]);
    assert_eq!(code, 0, "{err}");
    assert!(out.contains("applied: create-table:staff"), "{out}");
    let (code, out, _) = app.db(&["plan", "--url", URL, "--exit-code"], &[]);
    assert_eq!((code, out.trim()), (0, "schema up to date"));

    // A drop is held back until application.properties (or --allow) allows it.
    app.schema("CREATE TABLE staff (id INTEGER NOT NULL PRIMARY KEY, name TEXT NOT NULL, phone TEXT);\n");
    let (code, out, _) = app.db(&["apply", "--url", URL], &[]);
    assert_eq!(code, 0);
    assert!(out.contains("applied: add-column:staff.phone"), "{out}");
    assert!(out.contains("held back: drop-table:old_audit"), "{out}");
    std::fs::write(app.path().join("application.properties"), "kernway.schema.allow-destructive = drop-table:old_audit\n").unwrap();
    let (_, out, _) = app.db(&["apply", "--url", URL], &[]);
    assert!(out.contains("applied: drop-table:old_audit"), "{out}");

    // The dump of the database, used as the schema file, plans nothing.
    let (code, dumped, _) = app.db(&["dump", "--url", URL], &[]);
    assert_eq!(code, 0);
    assert!(dumped.contains("\"phone\""), "{dumped}");
    std::fs::write(app.path().join("dumped.sql"), &dumped).unwrap();
    let (code, out, _) = app.db(&["plan", "--url", URL, "--schema", "dumped.sql", "--exit-code"], &[]);
    assert_eq!((code, out.trim()), (0, "schema up to date"));
}

#[test]
fn mistakes_are_reported_without_touching_the_database() {
    let app = App::new("mistakes");
    let (code, _, err) = app.db(&["plan"], &[]);
    assert_eq!(code, 1);
    assert!(err.contains("DATABASE_URL"), "{err}");

    let (code, _, err) = app.db(&["plan", "--url", URL], &[]);
    assert_eq!(code, 1);
    assert!(err.contains("db/schema.sql"), "a missing schema file is named: {err}");

    app.schema("CREATE TABLE broken (id INTEGER PRIMARY KEY, oops NOT A TYPE (");
    let (code, _, err) = app.db(&["apply", "--url", URL], &[]);
    assert_eq!(code, 1, "{err}");
    let (_, dumped, _) = app.db(&["dump", "--url", URL], &[]);
    assert_eq!(dumped.trim(), "", "a broken file applies nothing");

    let (code, _, err) = app.db(&["plan", "--url", "oracle://u:secret@h/db"], &[]);
    assert_eq!(code, 1);
    assert!(err.contains("u:***@h") && !err.contains("secret"), "{err}");
}
