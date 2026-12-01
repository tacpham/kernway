---
kep: 0009
title: Schema migrations — versioned SQL, embedded at build time, applied async at startup
status: Draft
created: 2026-12-01
decided:
---

# KEP-0009: Schema migrations

## Summary

An app's SQL schema changes over its life, and every database it runs against has
to follow: dev, CI, staging, production, and — for a database-per-tenant app — one
database per customer. Kernway gets **versioned SQL migrations**: plain `.sql` files
named `V<version>__<name>.sql`, **embedded into the binary at build time** by
`migrations!("migrations")`, and applied **asynchronously at startup** by a
`Migrator` that runs over any [`SqlConnect`] backend. Each database records what it
has applied in a `kw_schema_history` table (version, name, checksum, outcome). A run
takes a **database-level lock** so two instances never apply the same migration at
once, refuses to start when an applied migration was edited (checksum mismatch), and
never generates DDL from entities. There are no down migrations: a mistake is fixed
by the next migration. It lives in `kernway-orm-sql` (generic over every SQL driver)
and joins the SQL conformance suite, so each driver proves it before it can claim
`DriverCapabilities::migrations`.

[`SqlConnect`]: ../../crates/kernway-orm-sql/src/lib.rs

## Motivation

Today a Kernway app manages its schema by hand. The ORM offers
`SqlDb::ensure_table::<T>()` (create a table if missing — fine for tests, useless for
an `ALTER`) and `execute_script` (run a script, with no memory of having run it).
`DriverCapabilities::migrations` exists and is `false` everywhere.

The first real app, joy-pos, shows what that costs:

- `db/schema.sql` is `include_str!`-ed and run **only when a new tenant is
  provisioned**. A column added later reaches new shops and none of the existing
  ones; each existing tenant database is `ALTER`-ed by hand, and a forgotten one
  surfaces as a deserialize error in production.
- The app carries its own `split_statements` (split on `;`, strip `--`) because there
  is no shared path from "a file of DDL" to "applied once" — while every Kernway SQL
  driver already has a dialect-correct `execute_script` (MySQL `DELIMITER`, Oracle
  PL/SQL blocks, MSSQL `GO`).
- Nothing tells the app *which* schema a database is at. An edge box shipped months
  ago and a cloud instance deployed today cannot be compared.

Expected outcome: a schema change is one new file in `migrations/`. The next start of
any instance brings every database it owns — the control DB and each tenant DB — to
that version, exactly once, or refuses to start and says why.

## Guide-level explanation

### Writing migrations

```
migrations/
  V0001__init.sql
  V0002__staff_pin.sql
  V0003__ticket_closed_at.sql
```

`V<version>__<name>.sql`: the version is a positive integer (leading zeros are for
sorting in a file list and are ignored), the name is free text after the double
underscore. Versions apply in ascending order. Each file is one dialect-native script,
split by the driver's own `execute_script` — the same rules as running it by hand.

```sql
-- V0002__staff_pin.sql
ALTER TABLE staff ADD COLUMN pin VARCHAR(8) NULL;
```

### Embedding and running

```rust
use kernway_orm_sql::migrate::{migrations, Migrator};

static MIGRATIONS: &[Migration] = migrations!("migrations");

// At startup, before the server accepts traffic:
let report = Migrator::new(MIGRATIONS).run(&connect).await?;
log::info!("schema at {} ({} applied now)", report.version, report.applied.len());
```

`connect` is the driver's connector (`MySqlConnect`, `PgConnect`, …) — the same value a
`SqlDb` is opened with. The migrator opens its own short-lived connections; it does not
borrow from a shard's pool.

### What a run does

1. Takes the migration lock for this database (waits up to `lock_timeout`).
2. Creates `kw_schema_history` if absent.
3. **Validates**: every applied version that the binary also has must match it by
   checksum; no applied row may be marked failed; no pending version may be older than
   the newest applied one.
4. Applies each pending migration in order and records it.
5. Releases the lock and returns a `MigrationReport`.

Any validation failure stops the run before a statement executes, with an error that
names the version and the problem.

### Configuration (KEP-0007)

```properties
kernway.migrate.mode = apply          # apply | validate | off
kernway.migrate.lock-timeout-secs = 60
kernway.migrate.table = kw_schema_history
```

`validate` runs steps 1–3 only and fails if anything is pending — for an instance that
should never change the schema itself (a read replica, a second region, a deploy where
a separate job migrates). `off` skips the migrator.

### Many databases

A database-per-tenant app runs the migrator once per database:

```rust
for tenant in tenants {
    match Migrator::new(TENANT_MIGRATIONS).run(&tenant.connect()).await {
        Ok(r) => log::info!("{}: schema at {}", tenant.slug, r.version),
        Err(e) => { log::error!("{}: {e}", tenant.slug); disable(&tenant); }
    }
}
```

One failing tenant does not stop the others; what to do with it is the app's call.
Provisioning a new tenant is the same call against an empty database — there is no
separate "schema.sql for new shops" path to drift from the migrations.

### Adopting it on an existing database

A database whose schema was built by hand has no history table. `baseline(version)`
records `version` as applied without running anything:

```rust
Migrator::new(MIGRATIONS).baseline(&connect, 3).await?;   // already at V3
```

From then on only versions above 3 apply.

## Reference-level explanation

### Where it lives

- `kernway-orm-sql::migrate` — `Migration`, `Migrator`, `MigrationReport`, the
  history table, validation, the run loop. Generic over `C: SqlConnect`; no driver
  knows about migrations beyond the two hooks below.
- `migrations!` — a proc macro in `kernway-orm-macro`, re-exported from
  `kernway-orm-sql::migrate`.
- `DriverCapabilities::migrations` becomes `true` for a driver once it passes the
  migration conformance scenarios.

Not in `kernway-orm-core`: a migration is SQL text, and the non-SQL backends
(MongoDB, Meilisearch, memory) have no DDL to version. They can grow their own story
later without this one in the way.

### `Migration` and the macro

```rust
pub struct Migration {
    pub version: u64,
    pub name: &'static str,
    pub sql: &'static str,
    pub checksum: u32,
}
```

`migrations!("dir")` (path relative to `CARGO_MANIFEST_DIR`) lists the directory at
compile time and expands to a `&'static [Migration]` sorted by version. For each file
it emits `include_str!`, so editing a file rebuilds. It is a compile error for a name
not matching `V<digits>__<name>.sql`, for two files with the same version, and for an
empty directory. Files not starting with `V` are ignored (a `README.md` may sit there).

**Checksum**: CRC-32 (IEEE) of the file's text after normalising line endings to
`\n` and stripping a leading UTF-8 BOM, computed in the macro. Normalising matters: a
Windows checkout with `core.autocrlf` must not look like an edited migration. CRC-32
because this detects accidental edits, not attacks — the binary itself is the trust
boundary — and it is a dozen lines with no dependency.

A proc macro cannot see a *new* file appear in a directory it already listed. The
documented fix is one line in the app's `build.rs`:
`println!("cargo:rerun-if-changed=migrations");`. Stable Rust gives a proc macro
no way to depend on a directory's listing, so the `build.rs` line is required and
the guide says so.

### The history table

```sql
kw_schema_history (
  version      BIGINT       PRIMARY KEY,
  name         VARCHAR(200) NOT NULL,
  checksum     BIGINT       NOT NULL,
  success      <bool>       NOT NULL,
  applied_at   <timestamp>  NOT NULL,
  duration_ms  BIGINT       NOT NULL,
  kind         VARCHAR(16)  NOT NULL   -- 'migration' | 'baseline'
)
```

Types come from the dialect (`col_type_ddl`), so one definition serves every backend.
The table name is configurable for the rare app that already has one by this name.

### The lock

Two instances starting together must not both apply V5. The lock is held on a
**dedicated lock connection**, separate from the **work connection** that runs the
migrations — so a DDL statement that implicitly commits (MySQL, Oracle) cannot release
it. Dropping the lock connection (crash, network loss) releases it on the server, so
a dead instance never leaves a stale lock behind.

`SqlConn` gains two default-unsupported methods; each driver implements the native
form:

| Backend | Acquire | Release |
|---|---|---|
| MySQL / MariaDB | `SELECT GET_LOCK('<db>.kw_migrate', timeout)` | `RELEASE_LOCK` |
| PostgreSQL | `pg_advisory_lock(<key>)` with `lock_timeout` | `pg_advisory_unlock` |
| SQL Server | `sp_getapplock @Resource, @LockMode='Exclusive', @LockOwner='Session'` | `sp_releaseapplock` |
| Oracle | `SELECT … FROM kw_schema_lock … FOR UPDATE WAIT n` in an open transaction | `ROLLBACK` |
| SQLite | none needed — see below | — |

Oracle uses a one-row lock table rather than `DBMS_LOCK`, because `DBMS_LOCK` needs
an `EXECUTE` grant an application user often does not have. The Postgres key is a
fixed 64-bit constant mixed with the history table name; advisory locks are scoped to
one database, so tenants on the same server do not contend. The MySQL lock name
carries the database name for the same reason — `GET_LOCK` names are server-wide.

SQLite is single-writer per file. The migrator runs each migration inside
`BEGIN IMMEDIATE … COMMIT` on the work connection, which is the lock.

### Transactions and failure

Whether a failed migration leaves a mess depends on the database, and the migrator
does not pretend otherwise:

- **Transactional DDL** (PostgreSQL, SQLite, SQL Server for most DDL): each
  migration and its history row commit together. A failure rolls both back; the
  database is unchanged and the next start retries.
- **Non-transactional DDL** (MySQL, MariaDB, Oracle): each statement commits on its
  own. A failure part-way leaves the earlier statements applied. The migrator records
  the version with `success = false` and stops. The next start **refuses to run**
  until an operator has looked: fix the schema by hand to either side of the
  migration, then `Migrator::repair(&connect)` deletes the failed row (so the
  migration runs again) or `mark_applied(version)` keeps it as done.

The guide's advice for MySQL/Oracle follows from this: one DDL statement per
migration where you can, so a failure has exactly one thing to undo.

A dialect says which group it is in through a new `SqlDialect::transactional_ddl()`.

### Validation rules

Checked under the lock, before anything runs:

| Situation | Default | Why |
|---|---|---|
| Applied checksum ≠ binary checksum | **error** | someone edited a migration that already ran somewhere; the databases now disagree about what V*n* means |
| Applied row with `success = false` | **error** | see above — needs a human |
| Pending version below the highest applied (a gap filled late) | **error** | usually two branches merged with clashing numbers; applying it out of order is a decision, not a default |
| Applied version the binary does not have (database is ahead) | **warn** | the normal state during a rolling deploy, where an old instance still runs against a schema a new one already migrated |

The last row assumes expand-then-contract changes (add a column, deploy, *then* drop
the old one in a later release). The guide says so; the migrator cannot enforce it.
`allow_out_of_order(true)` and `fail_when_ahead(true)` flip the two defaults for an app
that wants them.

### Startup and thread-per-core

A `SqlDb` is a per-shard, `!Send` pool. Migrations are not per-shard work: running
them on every shard would race N copies against the lock for nothing. The migrator
therefore runs **once, before the shards start serving** — in `kernway-server`'s
startup, on the bootstrap thread's executor, after configuration is loaded and before
the listeners open. Shards start only after it returns. Nothing about the migrator is
`Send`; it never needs to be.

An app that serves many databases (database-per-tenant) runs the loop itself, as in
the guide, and may run tenants concurrently on that one executor — they are
independent databases with independent locks. A bounded concurrency (default 4) keeps
it from opening hundreds of connections at once.

### Not specified here

- Rust-code migrations (an `async fn` for a data backfill) — see Future possibilities.
- Repeatable migrations (`R__view.sql`, re-run whenever the checksum changes).
- Per-dialect variants of one version (`V3__x.mysql.sql` / `V3__x.pg.sql`).
- A `kernway db migrate` CLI.
- Online / zero-downtime DDL tooling (gh-ost, pt-osc, `ALGORITHM=INPLACE`). A
  migration is whatever SQL you write; the migrator does not rewrite it.

## Drawbacks

- **No rollback.** A bad migration is undone by writing another. Teams used to Rails
  `down` will miss it, and a quick "undo the last one" in development costs a new
  file instead of a command.
- **MySQL and Oracle can be left half-migrated**, and the fix is manual. This is the
  database's nature, not the tool's, but the tool is where people will feel it.
- **The `build.rs` line.** Forget it and a newly added file is not embedded until
  something else triggers a rebuild — the binary then silently runs one migration
  short. The "pending versions" count in the report and the history table make it
  visible, but not loud.
- **Raw SQL per dialect.** An app that targets two databases writes its migrations
  twice (or limits itself to the common subset). There is no schema DSL.
- **CRC-32 is not a security check.** It catches edits, not tampering.
- **Startup gets slower** by the migration time, and a database-per-tenant app with
  many tenants pays a connection and a lock per tenant on every start, even when
  nothing is pending.

## Rationale and alternatives

**Generate DDL from entities (Hibernate `ddl-auto`, Django `makemigrations`).** The
entity already describes the table, so why write SQL? Because "create" is the easy
case and everything that matters is not: a rename looks identical to a drop plus an
add, a backfill has no entity representation, and a destructive diff run against
production loses data. Django avoids the worst of it by generating *files* that a
human reviews — a reasonable future tool for Kernway too, layered on this. Hibernate
`update` on production is the cautionary tale. `ensure_table` stays, documented as a
test helper.

**Read migrations from disk at runtime.** Simpler macro story, no `build.rs` line. But
the binary is then not self-contained: an edge box or a container needs the directory
shipped alongside it, at the right version, and a mismatch is invisible. Embedding
makes "this binary" and "this schema" the same artifact. KEP-0001: compile-time over
runtime discovery.

**Down migrations.** Every major tool that has them (Rails, golang-migrate, Diesel)
also has the folklore that they are rarely tested and that running one in production
is how data gets dropped. Flyway made undo a paid add-on and most users never buy it.
Fix-forward is what production does anyway; this design states it rather than
offering a path most will not trust.

**A lock table for every backend.** Uniform, one code path. Rejected where a native
session lock exists: a row lock held in an open transaction is fine on a dedicated
connection, but native advisory locks need no table to exist first (the history table
is created *under* the lock) and are released by the server on disconnect without a
transaction pinned open. Oracle uses the table because its native lock needs a grant.

**Depend on `refinery` or `sqlx::migrate`.** Both are good. `sqlx` ties the runner to
sqlx's connection types; `refinery` supports a fixed set of drivers through its own
traits and is synchronous at its core. Kernway's drivers are its own (KEP-0000), and
the runner is a few hundred lines over `SqlConn` once the drivers provide a lock.

**Do nothing.** Every app reinvents a worse version — joy-pos already has. The first
Kernway app to have two existing tenants and a schema change hits it.

## Prior art

- **Flyway** — versioned `V<n>__name.sql`, `flyway_schema_history`, checksums,
  baseline, repair, `validate`, out-of-order off by default, future migrations
  tolerated. This KEP is closest to Flyway's model, including its answer to
  non-transactional DDL (mark failed, require repair). Spring Boot runs Flyway at
  startup when it is on the classpath; Kernway does the same in the server's startup,
  driven by configuration rather than classpath detection.
- **Liquibase** — changelogs in XML/YAML/SQL with a database-neutral change model.
  More portable, much more machinery; the neutral model is what this KEP declines.
- **Rails Active Record migrations** — Ruby DSL, `up`/`down`, `schema.rb` snapshot.
  The snapshot (load the current schema instead of replaying history) is worth
  stealing later for fast test databases.
- **Django** — migrations auto-generated from models, reviewed as files. The good
  version of "derive from entities".
- **sqlx (`migrate!`)**, **refinery**, **diesel_migrations** — the Rust precedents for
  embedding at compile time. All three hit the "new file not noticed" problem and
  answer it with `cargo:rerun-if-changed` in `build.rs`, as this KEP does.
- **ShedLock / Flyway's lock** — Flyway on Postgres uses advisory locks, on MySQL
  `GET_LOCK`; the same choices here.

## Unresolved questions

- Should `migrations!` also accept per-dialect files (`V3__x.mysql.sql`) now, or is
  one dialect per app the honest first cut? Leaning: later.
- Default concurrency when migrating many tenants: 4 is a guess; measure on joy-pos
  with its real tenant count.
- Does `kernway-server` run the migrator itself when `kernway.migrate.mode` is set,
  or does the app call it explicitly in `main`? Leaning: the app calls it — an app
  with many databases has to anyway, and a single explicit call is easier to read
  than a hidden startup hook.

## Future possibilities

- **Code migrations**: `Migration::code(version, name, |db| async { … })` for
  backfills that are awkward in SQL, recorded in the same history.
- **Repeatable migrations** for views and procedures.
- **A schema snapshot** to create a fresh test database in one script instead of
  replaying a long history.
- **`kernway db new|migrate|status`** in the CLI, built on the same `Migrator`.
- **A diff tool** that proposes a migration file from entity changes, for a human to
  review — Django's approach, never run automatically.
- **Health**: expose the schema version per database on `/health`, so a monitor sees
  a tenant stuck behind.
