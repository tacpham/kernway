//! A runner for SQLite's official **sqllogictest** suite
//! (<https://www.sqlite.org/sqllogictest/>), in validation mode, against any
//! backend of this crate.
//!
//! It follows the reference implementation (`src/sqllogictest.c`,
//! `slt_sqlite.c`, `slt_odbc3.c` of that repository) record by record:
//!
//! - `statement ok` / `statement error`: the statement must succeed / fail.
//! - `query <types> [nosort|rowsort|valuesort] [label]`: the SQL up to `----`,
//!   then the expected values, one per line. Each value is rendered by the
//!   type letter of its column, as the reference does — `I` as a 32-bit
//!   integer (`%d`), `R` as `%.3f`, `T` as text with `(empty)` for an empty
//!   string and every byte outside `' '..='~'` shown as `@`; NULL as `NULL`.
//!   `rowsort` / `valuesort` sort the rendered rows / values with `strcmp`.
//! - More values than `hash-threshold` (8 until a record sets it, as in the
//!   reference), or a labeled query: compared as
//!   `N values hashing to <md5>`, the MD5 of every value followed by `\n`; a
//!   label must hash the same everywhere it is used — even on a skipped
//!   record, whose listed result is then checked against the label.
//! - `skipif <engine>` / `onlyif <engine>` (case-insensitive), `halt`.
//!
//! Every script file runs on a fresh, empty database ([`SltHarness::fresh`]),
//! as the reference engines do.

use crate::{SqlConnect, SqlDb, Value};
use md5::{Digest, Md5};
use std::collections::HashMap;
use std::future::Future;
use std::ops::Deref;
use std::path::{Path, PathBuf};

/// How the runner reaches a backend.
pub trait SltHarness {
    /// The pool connector of the backend.
    type Connect: SqlConnect;
    /// The database handle (the driver, a [`SqlDb`] wrapper).
    type Db: Deref<Target = SqlDb<Self::Connect>>;
    /// The engine name `skipif` / `onlyif` match: `sqlite`, `postgresql`,
    /// `mysql`, `mssql` or `oracle`.
    fn engine(&self) -> &'static str;
    /// A fresh, empty database for one script file.
    fn fresh(&self) -> impl Future<Output = Result<Self::Db, String>>;
    /// Whether the reference engine runs a statement record as a script
    /// (SQLite's `sqlite3_exec` runs every statement in it; ODBC's
    /// `SQLExecDirect` runs one).
    fn statements_as_scripts(&self) -> bool {
        false
    }
    /// Whether a query error with an empty expected result reads as that
    /// empty result. SQLite's reference loop (`while(sqlite3_step()==
    /// SQLITE_ROW)`) ends on an error while stepping — an integer overflow
    /// in `sum()` — and the suite records that as no rows. Off by default:
    /// an error a server returns for the statement fails it under ODBC's
    /// `SQLExecDirect` (on MySQL that would hide an ONLY_FULL_GROUP_BY
    /// rejection).
    fn step_errors_read_as_empty(&self) -> bool {
        false
    }
    /// Whether an error is the driver's command timeout cancelling a record
    /// that ran longer than [`record_timeout`] (the harness configures the
    /// driver with it; the server stops working on the record).
    fn timed_out(&self, _error: &str) -> bool {
        false
    }
    /// A documented difference of the engine that explains a record not
    /// giving the expected outcome, if any: an engine limit (MySQL joins at
    /// most 61 tables, `select5` joins up to 64) or SQLite-only language the
    /// script does not annotate for this engine. `file` is the script path
    /// with `/` separators (match its end), `error` is the error text (empty when a statement
    /// succeeded but an error was expected). Such records are counted apart
    /// and reported with the reason, neither passed nor failed.
    fn known_difference(&self, _file: &str, _sql: &str, _error: &str) -> Option<&'static str> {
        None
    }
    /// A documented semantic difference of the engine that explains a query
    /// giving another result than the script records (Oracle's `/` divides
    /// exactly, the scripts' engines divide integers), if any; counted as
    /// [`SltHarness::known_difference`]. `line` is the record's first line.
    fn known_mismatch(&self, _file: &str, _line: usize, _sql: &str) -> Option<&'static str> {
        None
    }
}

/// How long one record may run (`KERNWAY_SLT_TIMEOUT`, seconds; default
/// 5): a harness sets its driver's command timeout to it, so a record the
/// server cannot answer in time is cancelled on the server and reported as
/// timed out instead of holding the run. A healthy record answers in
/// milliseconds; what exceeds 5 s is the server's planner (select5's
/// 30–60 table joins on MySQL/MariaDB), which waiting longer does not test
/// any further — cancellation itself has its own driver tests. Dolt's runner
/// uses 20 min; set `KERNWAY_SLT_TIMEOUT=1200` to match it.
pub fn record_timeout() -> std::time::Duration {
    let secs = std::env::var("KERNWAY_SLT_TIMEOUT").ok().and_then(|s| s.parse::<f64>().ok()).filter(|s| s.is_finite() && *s > 0.0).unwrap_or(5.0);
    std::time::Duration::from_secs_f64(secs)
}

/// One record that did not give the expected outcome.
#[derive(Debug, Clone)]
pub struct Failure {
    /// The script file.
    pub file: PathBuf,
    /// The line the record starts on (1-based).
    pub line: usize,
    /// What differed.
    pub why: String,
}

/// The outcome of running script files.
#[derive(Debug, Default, Clone)]
pub struct Tally {
    /// Script files run.
    pub files: usize,
    /// Statements that gave the expected outcome.
    pub statements: u64,
    /// Queries whose results matched.
    pub queries: u64,
    /// Records skipped by the script itself (`skipif` / `onlyif` for this
    /// engine) — part of the suite's design, not a gap.
    pub skipped: u64,
    /// Queries that failed while the expected result is empty: the reference
    /// engines read rows until stepping fails (`while(sqlite3_step()==
    /// SQLITE_ROW)`, `do{SQLFetch}while(SQL_SUCCEEDED)`), so an error raised
    /// while reading rows — an integer overflow in `sum()` — is an empty
    /// result there; the expected results are recorded that way. Counted
    /// apart (and as passed) to keep them visible.
    pub errors_as_empty: u64,
    /// The first [`Tally::keep`] of those per file, with the error.
    pub as_empty: Vec<Failure>,
    /// Records that did not give the expected outcome (all counted, the
    /// first [`Tally::keep`] per file kept with details).
    pub failed: u64,
    /// Kept failure details.
    pub failures: Vec<Failure>,
    /// The failed records the engine rejected (an error for a record the
    /// script expects to work, or success where it expects an error) — SQL
    /// the script does not annotate for this engine — by error code
    /// ([`error_code`]), with the first example. The rest of
    /// [`Tally::failed`] are wrong results ([`Tally::mismatched`]).
    pub rejected: std::collections::BTreeMap<String, (u64, String)>,
    /// Records the driver cancelled after [`record_timeout`] — not verified,
    /// so neither passed nor failed; reported one by one.
    pub timed_out: Vec<Failure>,
    /// Records explained by a documented engine difference
    /// ([`SltHarness::known_difference`]), by reason.
    pub known: std::collections::BTreeMap<&'static str, u64>,
    /// Files that could not run at all (fresh database failed).
    pub broken: Vec<(PathBuf, String)>,
}

impl Tally {
    /// Failure details kept per file by default.
    pub const KEEP: usize = 5;

    /// Failure details kept per file: `KERNWAY_SLT_KEEP`, else [`Tally::KEEP`].
    pub fn keep() -> usize {
        std::env::var("KERNWAY_SLT_KEEP").ok().and_then(|k| k.parse().ok()).unwrap_or(Tally::KEEP)
    }

    /// Records run (statements + queries + failures + known differences +
    /// timed out).
    pub fn run(&self) -> u64 {
        self.statements + self.queries + self.failed + self.differing() + self.timed_out.len() as u64
    }

    /// Failed records whose result differed (wrong values, row or column
    /// count, hash) — what a driver bug shows as.
    pub fn mismatched(&self) -> u64 {
        self.failed - self.rejected.values().map(|(n, _)| n).sum::<u64>()
    }

    /// Records explained by a known engine difference.
    pub fn differing(&self) -> u64 {
        self.known.values().sum()
    }

    /// Add another tally.
    pub fn add(&mut self, o: Tally) {
        self.files += o.files;
        self.statements += o.statements;
        self.queries += o.queries;
        self.skipped += o.skipped;
        self.errors_as_empty += o.errors_as_empty;
        self.failed += o.failed;
        self.failures.extend(o.failures);
        self.as_empty.extend(o.as_empty);
        self.timed_out.extend(o.timed_out);
        for (k, (n, ex)) in o.rejected {
            let e = self.rejected.entry(k).or_insert((0, ex));
            e.0 += n;
        }
        for (k, n) in o.known {
            *self.known.entry(k).or_default() += n;
        }
        self.broken.extend(o.broken);
    }
}

/// Every `*.test` file under `dir`, sorted.
pub fn script_files(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    if let Ok(rd) = std::fs::read_dir(dir) {
        for e in rd.flatten() {
            let p = e.path();
            if p.is_dir() {
                out.extend(script_files(&p));
            } else if p.extension().is_some_and(|x| x == "test") {
                out.push(p);
            }
        }
    }
    out.sort();
    out
}

/// A record of a script: its first line number and its non-comment lines.
struct Record<'a> {
    line: usize,
    lines: Vec<&'a str>,
}

fn records(text: &str) -> Vec<Record<'_>> {
    let mut out = Vec::new();
    let mut cur: Option<Record<'_>> = None;
    for (i, raw) in text.split('\n').enumerate() {
        let l = raw.strip_suffix('\r').unwrap_or(raw);
        if l.trim().is_empty() {
            if let Some(r) = cur.take() {
                if !r.lines.is_empty() {
                    out.push(r);
                }
            }
            continue;
        }
        if l.starts_with('#') {
            // A comment: not a blank line, so it neither ends nor starts a record.
            continue;
        }
        cur.get_or_insert(Record { line: i + 1, lines: Vec::new() }).lines.push(l);
    }
    if let Some(r) = cur {
        if !r.lines.is_empty() {
            out.push(r);
        }
    }
    out
}

/// A value as the reference renders it for a column of type letter `t`.
pub fn render(v: &Value, t: u8) -> String {
    if v.is_null() {
        return "NULL".into();
    }
    match t {
        b'I' => format!("{}", as_int(v) as i32),
        b'R' => real_fixed3(as_real(v)),
        _ => {
            let s = as_text(v);
            if s.is_empty() {
                return "(empty)".into();
            }
            s.bytes().map(|b| if (b' '..=b'~').contains(&b) { b as char } else { '@' }).collect()
        }
    }
}

/// `%.3f` exactly as the reference's SQLite prints it (`sqlite3FpDecode`):
/// 18 significant digits, rounded half up at the third decimal, at most 16
/// significant digits (`-9223372036854775808` → `-9223372036854776000.000`,
/// `0.0625` → `0.063`), `-0.0` as `0.000`.
fn real_fixed3(f: f64) -> String {
    if f.is_nan() {
        return "NaN".into();
    }
    if f.is_infinite() {
        return if f > 0.0 { "Inf".into() } else { "-Inf".into() };
    }
    if f == 0.0 {
        return "0.000".into();
    }
    let s = format!("{:.17e}", f.abs());
    let (mant, exp) = s.split_once('e').unwrap_or((&s, "0"));
    let mut digits: Vec<u8> = mant.bytes().filter(u8::is_ascii_digit).collect();
    let mut dp: i64 = exp.parse::<i64>().unwrap_or(0) + 1;
    let round = dp + 3;
    if round == 0 {
        if digits[0] >= b'5' {
            digits = vec![b'1'];
            dp += 1;
        }
    } else if round > 0 && (round < digits.len() as i64 || digits.len() > 16) {
        let r = round.min(16) as usize;
        let up = digits[r] >= b'5';
        digits.truncate(r);
        if up {
            let mut j = r;
            loop {
                if j == 0 {
                    digits.insert(0, b'1');
                    dp += 1;
                    break;
                }
                j -= 1;
                if digits[j] == b'9' {
                    digits[j] = b'0';
                } else {
                    digits[j] += 1;
                    break;
                }
            }
        }
    }
    let at = |k: i64| if k < 0 { '0' } else { digits.get(k as usize).map_or('0', |d| *d as char) };
    let mut out = String::new();
    if f < 0.0 {
        out.push('-');
    }
    if dp <= 0 {
        out.push('0');
    } else {
        (0..dp).for_each(|k| out.push(at(k)));
    }
    out.push('.');
    (dp..dp + 3).for_each(|k| out.push(at(k)));
    out
}

/// The leading number of a text, as SQLite's text-to-number conversion reads
/// it (`" 12abc"` → 12, `"abc"` → 0).
fn leading_number(s: &str) -> f64 {
    let s = s.trim_start();
    let b = s.as_bytes();
    let mut end = 0;
    if end < b.len() && (b[end] == b'+' || b[end] == b'-') {
        end += 1;
    }
    while end < b.len() && b[end].is_ascii_digit() {
        end += 1;
    }
    if end < b.len() && b[end] == b'.' {
        end += 1;
        while end < b.len() && b[end].is_ascii_digit() {
            end += 1;
        }
    }
    if end < b.len() && (b[end] == b'e' || b[end] == b'E') {
        let mut e = end + 1;
        if e < b.len() && (b[e] == b'+' || b[e] == b'-') {
            e += 1;
        }
        if e < b.len() && b[e].is_ascii_digit() {
            while e < b.len() && b[e].is_ascii_digit() {
                e += 1;
            }
            end = e;
        }
    }
    s[..end].parse().unwrap_or(0.0)
}

fn as_int(v: &Value) -> i64 {
    match v {
        Value::Bool(b) => *b as i64,
        Value::Int(i) => *i,
        Value::UInt(u) => *u as i64,
        Value::Float(f) => *f as i64,
        Value::Decimal(s) | Value::Text(s) => {
            // Integers exactly (beyond f64 precision); otherwise truncate.
            s.trim().parse::<i64>().unwrap_or_else(|_| leading_number(s) as i64)
        }
        Value::Bytes(b) => leading_number(&String::from_utf8_lossy(b)) as i64,
        _ => 0,
    }
}

fn as_real(v: &Value) -> f64 {
    match v {
        Value::Bool(b) => *b as i64 as f64,
        Value::Int(i) => *i as f64,
        Value::UInt(u) => *u as f64,
        Value::Float(f) => *f,
        Value::Decimal(s) | Value::Text(s) => leading_number(s),
        Value::Bytes(b) => leading_number(&String::from_utf8_lossy(b)),
        _ => 0.0,
    }
}

/// A REAL as SQLite's text form (`%!.15g`: 15 significant digits, a `.0` on
/// integral values).
fn real_text(f: f64) -> String {
    if f.is_nan() {
        return String::new();
    }
    if f.is_infinite() {
        return if f > 0.0 { "Inf".into() } else { "-Inf".into() };
    }
    let s = format!("{:.14e}", f);
    let (mant, exp) = s.split_once('e').unwrap_or((&s, "0"));
    let exp: i32 = exp.parse().unwrap_or(0);
    let mant = mant.trim_end_matches('0').trim_end_matches('.');
    if !(-5..15).contains(&exp) {
        let m = if mant.contains('.') { mant.to_string() } else { format!("{mant}.0") };
        return format!("{m}e{}{:02}", if exp < 0 { '-' } else { '+' }, exp.abs());
    }
    let neg = mant.starts_with('-');
    let digits: String = mant.chars().filter(|c| c.is_ascii_digit()).collect();
    let point = exp + 1;
    let mut out = String::new();
    if neg {
        out.push('-');
    }
    if point <= 0 {
        out.push_str("0.");
        out.push_str(&"0".repeat((-point) as usize));
        out.push_str(&digits);
    } else if (point as usize) >= digits.len() {
        out.push_str(&digits);
        out.push_str(&"0".repeat(point as usize - digits.len()));
        out.push_str(".0");
    } else {
        out.push_str(&digits[..point as usize]);
        out.push('.');
        out.push_str(&digits[point as usize..]);
    }
    out
}

fn as_text(v: &Value) -> String {
    match v {
        Value::Float(f) => real_text(*f),
        Value::Bool(b) => (*b as i64).to_string(),
        Value::Bytes(b) => String::from_utf8_lossy(b).into_owned(),
        other => other.to_text().unwrap_or_default(),
    }
}

fn md5_of<'a>(values: impl Iterator<Item = &'a str>) -> String {
    let mut h = Md5::new();
    for v in values {
        h.update(v.as_bytes());
        h.update(b"\n");
    }
    h.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

/// The hash of a listed or hashed expected result.
fn expected_hash(expected: &[&str]) -> String {
    match expected.first().and_then(|l| parse_hash_line(l)) {
        Some((_, h)) => h.to_string(),
        None => md5_of(expected.iter().copied()),
    }
}

fn parse_hash_line(l: &str) -> Option<(usize, &str)> {
    let (n, rest) = l.split_once(" values hashing to ")?;
    Some((n.trim().parse().ok()?, rest.trim()))
}

/// The engine's code in an error text: `ORA-00907`, `MySQL 1064`, a
/// SQLSTATE (`ERROR 42883`), `SQL Server 208`; `accepted` for no error (a
/// statement that succeeded where the script expects an error).
pub fn error_code(e: &str) -> String {
    let digits = |s: &str| s.chars().take_while(char::is_ascii_digit).collect::<String>();
    if e.is_empty() {
        return "accepted (the script expects an error)".into();
    }
    if let Some(i) = e.find("ORA-") {
        return e[i..].chars().take(9).collect();
    }
    if let Some(i) = e.find("MySQL error ") {
        return format!("MySQL {}", digits(&e[i + 12..]));
    }
    if let Some(i) = e.find("ERROR ") {
        let code: String = e[i + 6..].chars().take(5).collect();
        if code.len() == 5 && code.chars().all(|c| c.is_ascii_alphanumeric()) {
            return format!("SQLSTATE {code}");
        }
    }
    for key in ["error ", "Msg "] {
        if let Some(i) = e.find(key) {
            let d = digits(&e[i + key.len()..]);
            if !d.is_empty() {
                return format!("error {d}");
            }
        }
    }
    e.chars().take(60).collect()
}

/// Run one script file on a fresh database.
pub async fn run_file<H: SltHarness>(h: &H, path: &Path) -> Tally {
    let mut t = Tally { files: 1, ..Tally::default() };
    let keep = Tally::keep();
    let rel = path.to_string_lossy().replace('\\', "/");
    let text = match std::fs::read(path) {
        Ok(b) => String::from_utf8_lossy(&b).into_owned(),
        Err(e) => {
            t.broken.push((path.to_path_buf(), format!("read: {e}")));
            return t;
        }
    };
    let db = match h.fresh().await {
        Ok(db) => db,
        Err(e) => {
            t.broken.push((path.to_path_buf(), format!("fresh database: {e}")));
            return t;
        }
    };
    let engine = h.engine();
    // The reference's default (`DEFAULT_HASH_THRESHOLD`), until a
    // `hash-threshold` record sets another.
    let mut threshold = 8usize;
    let mut labels: HashMap<String, String> = HashMap::new();
    let reject = |t: &mut Tally, error: &str, sql: &str| {
        let e = t.rejected.entry(error_code(error)).or_insert_with(|| (0, format!("{}\n  {}", if error.is_empty() { "succeeded" } else { error }, sql)));
        e.0 += 1;
    };
    let fail = |t: &mut Tally, line: usize, why: String| {
        t.failed += 1;
        if t.failures.len() < keep {
            t.failures.push(Failure { file: path.to_path_buf(), line, why });
        }
    };
    for rec in records(&text) {
        let mut lines = rec.lines.as_slice();
        let mut skip = false;
        while let Some(first) = lines.first() {
            let mut tok = first.split_whitespace();
            match (tok.next(), tok.next()) {
                (Some("skipif"), Some(e)) => skip |= e.eq_ignore_ascii_case(engine),
                (Some("onlyif"), Some(e)) => skip |= !e.eq_ignore_ascii_case(engine),
                _ => break,
            }
            lines = &lines[1..];
        }
        let Some(head) = lines.first() else { continue };
        let tok: Vec<&str> = head.split_whitespace().collect();
        let body = &lines[1..];
        if skip {
            t.skipped += 1;
            // A skipped labeled query: its listed result must still agree with the label.
            if tok.first() == Some(&"query") {
                if let Some(label) = tok.get(3) {
                    if let Some(sep) = body.iter().position(|l| *l == "----") {
                        let expected = &body[sep + 1..];
                        if !expected.is_empty() {
                            let key: String = label.chars().take(20).collect();
                            let hash = expected_hash(expected);
                            if let Some(prev) = labels.get(&key) {
                                if *prev != hash {
                                    fail(&mut t, rec.line, format!("labeled result [{key}] does not agree with previous values"));
                                }
                            } else {
                                labels.insert(key, hash);
                            }
                        }
                    }
                }
            }
            continue;
        }
        match tok.first().copied() {
            Some("halt") => break,
            Some("hash-threshold") => threshold = tok.get(1).and_then(|n| n.parse().ok()).unwrap_or(0),
            Some("statement") => {
                let sql = body.join("\n");
                let want_ok = tok.get(1) == Some(&"ok");
                let r = if h.statements_as_scripts() { db.execute_script(&sql).await } else { db.execute(&sql).await };
                match (r, want_ok) {
                    (Ok(()), true) | (Err(_), false) => t.statements += 1,
                    (Err(e), true) if h.timed_out(&e.to_string()) => t.timed_out.push(Failure { file: path.to_path_buf(), line: rec.line, why: sql.clone() }),
                    (Err(e), true) => match h.known_difference(&rel, &sql, &e.to_string()) {
                        Some(why) => *t.known.entry(why).or_default() += 1,
                        None => {
                            reject(&mut t, &e.to_string(), &sql);
                            fail(&mut t, rec.line, format!("statement failed: {e}\n  {sql}"))
                        }
                    },
                    (Ok(()), false) => match h.known_difference(&rel, &sql, "") {
                        Some(why) => *t.known.entry(why).or_default() += 1,
                        None => {
                            reject(&mut t, "", &sql);
                            fail(&mut t, rec.line, format!("statement succeeded, expected an error\n  {sql}"))
                        }
                    },
                }
            }
            Some("query") => {
                let types = tok.get(1).copied().unwrap_or("").as_bytes();
                let sort = tok.get(2).copied().unwrap_or("nosort");
                let label = tok.get(3).map(|l| l.chars().take(20).collect::<String>());
                let sep = body.iter().position(|l| *l == "----");
                let sql = body[..sep.unwrap_or(body.len())].join("\n");
                let expected: &[&str] = sep.map(|s| &body[s + 1..]).unwrap_or(&[]);
                let mut rows: Vec<Vec<String>> = Vec::new();
                let mut width = None;
                let r = db
                    .query_each(&sql, &[], |row| {
                        width.get_or_insert(row.len());
                        rows.push(row.iter().zip(types.iter().chain(std::iter::repeat(&b'T'))).map(|(v, t)| render(v, *t)).collect());
                        Ok(())
                    })
                    .await;
                let out = match r {
                    Ok(o) => o,
                    Err(e) if h.step_errors_read_as_empty() && expected.is_empty() && rows.is_empty() => {
                        if t.as_empty.len() < keep {
                            t.as_empty.push(Failure { file: path.to_path_buf(), line: rec.line, why: e.to_string() });
                        }
                        t.errors_as_empty += 1;
                        t.queries += 1;
                        continue;
                    }
                    Err(e) if h.timed_out(&e.to_string()) => {
                        t.timed_out.push(Failure { file: path.to_path_buf(), line: rec.line, why: sql.clone() });
                        continue;
                    }
                    Err(e) => {
                        match h.known_difference(&rel, &sql, &e.to_string()) {
                            Some(why) => *t.known.entry(why).or_default() += 1,
                            None => {
                                reject(&mut t, &e.to_string(), &sql);
                                fail(&mut t, rec.line, format!("query failed: {e}\n  {sql}"))
                            }
                        }
                        continue;
                    }
                };
                let cols = width.unwrap_or(out.columns.len());
                if (cols != 0 || !rows.is_empty()) && cols != types.len() {
                    fail(&mut t, rec.line, format!("wrong number of result columns: expected {} but got {cols}\n  {sql}", types.len()));
                    continue;
                }
                let values: Vec<String> = match sort {
                    "rowsort" => {
                        rows.sort();
                        rows.into_iter().flatten().collect()
                    }
                    "valuesort" => {
                        let mut v: Vec<String> = rows.into_iter().flatten().collect();
                        v.sort();
                        v
                    }
                    "nosort" => rows.into_iter().flatten().collect(),
                    other => {
                        fail(&mut t, rec.line, format!("unknown sort method: '{other}'"));
                        continue;
                    }
                };
                let hashed = label.is_some() || (threshold > 0 && values.len() > threshold);
                let hash = if hashed { Some(md5_of(values.iter().map(String::as_str))) } else { None };
                // The first difference; a record fails once.
                let mut why = None;
                if let (Some(key), Some(h)) = (&label, &hash) {
                    if let Some(prev) = labels.get(key).filter(|prev| *prev != h) {
                        why = Some(format!("labeled result [{key}] does not agree with previous values: got {} values hashing to {h}, the label holds {prev}", values.len()))
                    }
                }
                if why.is_none() {
                    if threshold == 0 || values.len() <= threshold {
                        if expected.len() != values.len() || expected.iter().zip(&values).any(|(e, g)| *e != g) {
                            let first = expected.iter().zip(&values).position(|(e, g)| *e != g);
                            why = Some(match first {
                                Some(i) => format!("wrong result - expected [{}] got [{}] (value {})", expected[i], values[i], i + 1),
                                None => format!("expected {} values, got {}", expected.len(), values.len()),
                            });
                        }
                    } else {
                        let want = expected.first().copied().unwrap_or("");
                        let got = format!("{} values hashing to {}", values.len(), hash.as_deref().unwrap_or(""));
                        if want != got {
                            why = Some(format!("wrong result hash - expected [{want}] got [{got}]"));
                        }
                    }
                }
                match why {
                    None => {
                        // Only a right result sets a label: a documented engine
                        // difference must not become what later records with
                        // the same label are held to.
                        if let (Some(key), Some(h)) = (label, hash) {
                            labels.entry(key).or_insert(h);
                        }
                        t.queries += 1
                    }
                    Some(why) => match h.known_mismatch(&rel, rec.line, &sql) {
                        Some(reason) => *t.known.entry(reason).or_default() += 1,
                        None => fail(&mut t, rec.line, format!("{why}\n  {sql}")),
                    },
                }
            }
            other => fail(&mut t, rec.line, format!("unknown record type: {other:?}")),
        }
    }
    t
}

/// The report group of a script: its first directory under the suite root,
/// two levels for `index/…` and `random/…` (`select1.test` → `select`).
pub fn group(root: &Path, file: &Path) -> String {
    let rel = file.strip_prefix(root).unwrap_or(file);
    let parts: Vec<String> = rel.iter().map(|p| p.to_string_lossy().into_owned()).collect();
    match parts.as_slice() {
        [one] => one.trim_end_matches(".test").trim_end_matches(|c: char| c.is_ascii_digit()).to_string(),
        [a, b, ..] if (a == "index" || a == "random") && parts.len() > 2 => format!("{a}/{b}"),
        [a, ..] => a.clone(),
        [] => String::new(),
    }
}

/// Run every script under `root` (filtered by `filter`: path substrings,
/// comma-separated, `/`-separated paths),
/// on `jobs` threads with an executor each, and tally them by [`group`].
pub fn run_suite<H>(h: &H, root: &Path, filter: Option<&str>, jobs: usize) -> Vec<(String, Tally)>
where
    H: SltHarness + Clone + Send + 'static,
{
    let files: Vec<PathBuf> = script_files(root).into_iter().filter(|p| filter.is_none_or(|f| f.split(',').any(|f| p.to_string_lossy().replace('\\', "/").contains(f)))).collect();
    let total = files.len();
    let queue = std::sync::Arc::new(std::sync::Mutex::new(files.into_iter().rev().collect::<Vec<_>>()));
    let (tx, rx) = std::sync::mpsc::channel::<(PathBuf, Tally)>();
    let mut threads = Vec::new();
    for _ in 0..jobs.max(1) {
        let (h, queue, tx, root_owned) = (h.clone(), queue.clone(), tx.clone(), root.to_path_buf());
        threads.push(std::thread::spawn(move || {
            let ex = rt_core::Executor::new().expect("an executor");
            loop {
                let Some(p) = queue.lock().unwrap().pop() else { break };
                let started = std::time::Instant::now();
                let t = ex.block_on(run_file(&h, &p)).expect("run a script");
                eprintln!("slt: {} ({:.1}s, {} failed)", p.strip_prefix(&root_owned).unwrap_or(&p).display(), started.elapsed().as_secs_f64(), t.failed);
                if tx.send((p, t)).is_err() {
                    break;
                }
            }
        }));
    }
    drop(tx);
    let mut by: std::collections::BTreeMap<String, Tally> = std::collections::BTreeMap::new();
    for (done, (p, t)) in rx.into_iter().enumerate() {
        if (done + 1) % 25 == 0 || done + 1 == total {
            eprintln!("slt: {}/{total} files done", done + 1);
        }
        by.entry(group(root, &p)).or_default().add(t);
    }
    for t in threads {
        let _ = t.join();
    }
    by.into_iter().collect()
}

/// One report line per group, then the kept failures — what a live test
/// prints.
pub fn report(engine: &str, groups: &[(String, Tally)]) -> String {
    let mut out = String::new();
    let mut all = Tally::default();
    for (g, t) in groups {
        out.push_str(&format!(
            "sqllogictest/{engine}/{g}: {} files, {} records run — {} statements + {} queries passed ({} errors read as empty, as the reference does), {} failed ({} wrong results, {} rejected by the engine), {} known engine differences, {} timed out, {} skipped by the script{}\n",
            t.files,
            t.run(),
            t.statements,
            t.queries,
            t.errors_as_empty,
            t.failed,
            t.mismatched(),
            t.failed - t.mismatched(),
            t.differing(),
            t.timed_out.len(),
            t.skipped,
            if t.broken.is_empty() { String::new() } else { format!(", {} files could not run", t.broken.len()) }
        ));
        all.add(t.clone());
    }
    out.push_str(&format!(
        "sqllogictest/{engine}: TOTAL {} files, {} records run — {} passed ({} errors read as empty), {} failed ({} wrong results, {} rejected by the engine), {} known engine differences, {} timed out, {} skipped by the script, {} files could not run\n",
        all.files,
        all.run(),
        all.statements + all.queries,
        all.errors_as_empty,
        all.failed,
        all.mismatched(),
        all.failed - all.mismatched(),
        all.differing(),
        all.timed_out.len(),
        all.skipped,
        all.broken.len()
    ));
    for (why, n) in &all.known {
        out.push_str(&format!("  KNOWN DIFFERENCE ({n} records): {why}\n"));
    }
    let mut rejected: Vec<_> = all.rejected.iter().collect();
    rejected.sort_by_key(|r| std::cmp::Reverse(r.1 .0));
    for (code, (n, ex)) in rejected {
        out.push_str(&format!("  REJECTED {code} ({n} records), e.g. {}\n", ex.replace('\n', "\n      ")));
    }
    if !all.timed_out.is_empty() {
        out.push_str(&format!("  TIMED OUT ({} records, cancelled on the server after {:?} each):\n", all.timed_out.len(), record_timeout()));
        for f in &all.timed_out {
            let first = f.why.lines().next().unwrap_or("");
            out.push_str(&format!("    {}:{}: {}\n", f.file.display(), f.line, first.chars().take(120).collect::<String>()));
        }
    }
    for f in &all.as_empty {
        out.push_str(&format!("  AS EMPTY {}:{}: {}\n", f.file.display(), f.line, f.why));
    }
    for (p, why) in &all.broken {
        out.push_str(&format!("  BROKEN {}: {why}\n", p.display()));
    }
    for f in &all.failures {
        out.push_str(&format!("  FAIL {}:{}: {}\n", f.file.display(), f.line, f.why.replace('\n', "\n      ")));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_codes_of_each_engine() {
        assert_eq!(error_code("query error: ORA-00907: missing right parenthesis"), "ORA-00907");
        assert_eq!(error_code("query error: MySQL error 1064: You have an error"), "MySQL 1064");
        assert_eq!(error_code("query error: ERROR 42883: operator does not exist"), "SQLSTATE 42883");
        assert_eq!(error_code("query error: SQL Server error 208: Invalid object name"), "error 208");
        assert_eq!(error_code(""), "accepted (the script expects an error)");
    }

    #[test]
    fn values_render_like_the_reference() {
        assert_eq!(render(&Value::Null, b'I'), "NULL");
        assert_eq!(render(&Value::Int(-7), b'I'), "-7");
        assert_eq!(render(&Value::Float(2.9), b'I'), "2", "a real in an I column truncates");
        assert_eq!(render(&Value::Decimal("-12.5".into()), b'I'), "-12");
        assert_eq!(render(&Value::Text(" 42abc".into()), b'I'), "42");
        assert_eq!(render(&Value::Int(1 << 32 | 5), b'I'), "5", "I is a 32-bit int, as the reference reads it");
        assert_eq!(render(&Value::Int(3), b'R'), "3.000");
        assert_eq!(render(&Value::Float(-0.0005), b'R'), "-0.001");
        assert_eq!(render(&Value::Int(i64::MIN), b'R'), "-9223372036854776000.000", "16 significant digits, as SQLite prints");
        assert_eq!(render(&Value::Float(-18446744073709551616.0), b'R'), "-18446744073709550000.000");
        assert_eq!(render(&Value::Float(1234567890123.456), b'R'), "1234567890123.456");
        // Each as the reference's sqlite3_snprintf("%.3f") prints it.
        assert_eq!(render(&Value::Float(12345678901234.567), b'R'), "12345678901234.570");
        assert_eq!(render(&Value::Float(0.0625), b'R'), "0.063", "half up, not half to even");
        assert_eq!(render(&Value::Float(2.5e-4), b'R'), "0.000");
        assert_eq!(render(&Value::Float(1e22), b'R'), "10000000000000000000000.000");
        assert_eq!(render(&Value::Float(99999999999999.9999), b'R'), "100000000000000.000");
        assert_eq!(render(&Value::Float(-0.0), b'R'), "0.000");
        assert_eq!(render(&Value::Float(0.9995), b'R'), "1.000");
        assert_eq!(render(&Value::Float(-0.0001), b'R'), "-0.000");
        assert_eq!(render(&Value::Float(0.0006), b'R'), "0.001");
        assert_eq!(render(&Value::Float(1.0005), b'R'), "1.000");
        assert_eq!(render(&Value::Float(2.675), b'R'), "2.675");
        assert_eq!(render(&Value::Text(String::new()), b'T'), "(empty)");
        assert_eq!(render(&Value::Text("a\tb é".into()), b'T'), "a@b @@");
        assert_eq!(render(&Value::Float(2.0), b'T'), "2.0");
        assert_eq!(render(&Value::Float(0.1), b'T'), "0.1");
        assert_eq!(render(&Value::Float(1e20), b'T'), "1.0e+20");
    }

    #[test]
    fn hashes_every_value_followed_by_a_newline() {
        // printf '1\n2\n' | md5
        assert_eq!(md5_of(["1", "2"].into_iter()), "6ddb4095eb719e2a9f0a3f95677d24e0");
        assert_eq!(expected_hash(&["3 values hashing to abc"]), "abc");
    }

    #[test]
    fn records_skip_comments_and_split_on_blank_lines() {
        let r = records("# c\nstatement ok\nCREATE TABLE t(a)\n\n\nquery I nosort\n# mid\nSELECT 1\n----\n1\n");
        assert_eq!(r.len(), 2);
        assert_eq!(r[0].line, 2);
        assert_eq!(r[1].lines, ["query I nosort", "SELECT 1", "----", "1"]);
    }
}
