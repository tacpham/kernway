---
kep: 0009
title: Declarative schema — one desired-state file, diffed and applied at startup
status: Draft
created: 2026-12-01
decided:
---

# KEP-0009: Declarative schema

## Summary

An app's SQL schema changes over its life, and every database it runs against has
to follow: dev, CI, staging, production, and — for a database-per-tenant app — one
database per customer. Kernway manages that **declaratively**. The app keeps **one
schema file** describing the tables as they should be (`CREATE TABLE` / `CREATE
INDEX`, in the database's own dialect), embedded with `include_str!`. At startup a
`SchemaSync` reads what each database actually has, computes the difference, and
applies the **safe** part of it — new tables, new columns, new indexes — on its own.
Anything that could lose data (a dropped column, a narrowed type, a new `NOT NULL`
on existing rows) is never applied implicitly: it is reported, and applied only when
the operator names it. Two instances never apply the same change at once (a
database-level lock), and a database that was changed by hand is caught as drift.
There are no numbered migration files. It lives in `kernway-orm-sql`, generic over
every SQL driver, each of which supplies catalog introspection and its own `ALTER`
syntax and must pass a shared conformance suite before it claims
`DriverCapabilities::migrations`.

## Motivation

Today a Kernway app manages its schema by hand. The ORM offers
`SqlDb::ensure_table::<T>()` (create a table if missing — fine for tests, useless for
an `ALTER`) and `execute_script` (run a script, with no memory of having run it).
`DriverCapabilities::migrations` exists and is `false` everywhere.

The first real app, joy-pos, shows what that costs:

- `db/schema.sql` is the single description of a shop's tables. It is
  `include_str!`-ed and run **only when a new shop is provisioned**. A column added to
  it later reaches new shops and none of the existing ones; each existing tenant
  database is `ALTER`-ed by hand, and a forgotten one surfaces as a deserialize error
  in production.
- Nothing tells the app whether a database matches the file. An edge box shipped
  months ago and a cloud instance deployed today cannot be compared.

joy-pos already has the right *source of truth* — one file that says what the schema
is. What is missing is the machinery that makes every database converge on it. That is
this KEP.

Expected outcome: a schema change is an edit to the schema file. The next start of
any instance brings every database it owns to that shape — or, for a change that
could lose data, says exactly what is pending and why it was held back.

### Why not numbered migration files

The common answer (Flyway, Rails, sqlx) is a directory of `V0001__init.sql`,
`V0002__add_column.sql`, … applied in order. It was the first draft of this KEP and
was rejected:

- **The schema is never written down in one place.** To know what `staff` looks like
  you replay forty files in your head. joy-pos already keeps the current schema as one
  file; numbered migrations would demote it to a stale copy or delete it.
- **Two histories to keep in sync.** The schema file (for new databases) and the
  migration chain (for old ones) must agree, and nothing checks that they do — the
  exact drift joy-pos suffers today, moved one level up.
- **Parallel branches collide on numbers**, and a failed half-applied migration on
  MySQL/Oracle needs a manual `repair` before the app starts again.

A declarative diff has none of these: the file *is* the schema, a new database and an
old one go through the same path, and a half-applied change is just a smaller diff
next time.

## Guide-level explanation

### The schema file

```sql
-- db/schema.sql — what every shop database should look like
CREATE TABLE staff (
  id    BIGINT       NOT NULL PRIMARY KEY,
  name  VARCHAR(100) NOT NULL,
  pin   VARCHAR(8)   NULL            -- added today
);

CREATE INDEX staff_name ON staff (name);
```

Plain DDL in the database's dialect: `CREATE TABLE` and `CREATE [UNIQUE] INDEX`. It
describes the end state; it never says `ALTER`. Seed data does not belong here (a
`INSERT` in the file is an error); it stays in its own script.

### Applying it

```rust
use kernway_orm_sql::schema::{Schema, SchemaSync};

static SHOP_SCHEMA: Schema = Schema::sql(include_str!("../db/schema.sql"));

// At startup, before the server accepts traffic:
let report = SchemaSync::new(&SHOP_SCHEMA).apply(&connect).await?;
for change in &report.applied { log::info!("schema: {change}"); }
for held in &report.held_back { log::warn!("schema: not applied (destructive): {held}"); }
```

`connect` is the driver's connector (`MySqlConnect`, `PgConnect`, …) — the same value
a `SqlDb` is opened with. `SchemaSync` opens its own short-lived connections; it does
not borrow from a shard's pool.

### What is applied, what is held back

| Change | Applied automatically? |
|---|---|
| New table | yes |
| New column that is nullable or has a default | yes |
| New index, new unique index, new foreign key | yes |
| Widening a type (`VARCHAR(50)` → `VARCHAR(100)`, `INT` → `BIGINT`) | yes |
| Making a column nullable | yes |
| Dropping a table, column or index | **held back** |
| Narrowing or changing a type | **held back** |
| `NOT NULL` without a default on a column that exists | **held back** |
| Renaming (looks like a drop plus an add) | **held back**, unless hinted |

A held-back change is logged at every start and listed in the report; it never stops
the app. The app keeps working, because a column the code no longer uses can stay in
the database harmlessly. That is also what a rolling deploy needs: old instances still
running during the deploy still find the column.

To apply one, the operator names it:

```properties
kernway.schema.allow-destructive = drop-column:staff.legacy_code, drop-table:old_audit
```

Naming the exact objects — not a blanket "allow destructive" switch — means the
permission cannot outlive its purpose and drop something unintended next week.

### Renames

A diff cannot tell "renamed `phone` to `phone_number`" from "dropped `phone`, added
`phone_number`". The schema file says which it is:

```sql
  phone_number VARCHAR(20) NULL,   -- kw: renamed-from phone
```

With the hint the change is a rename (data kept), applied automatically. Once every
database has it, the hint can be deleted.

### Seeing the plan without applying it

```rust
let plan = SchemaSync::new(&SHOP_SCHEMA).plan(&connect).await?;
println!("{plan}");            // the exact SQL that apply would run
```

`kernway.schema.mode = plan` does the same at startup and changes nothing. A CI job
that runs `kernway db plan --exit-code` against a copy of production puts the generated SQL in front of a
reviewer — the review a migration file would have had.

### Many databases

```rust
let sync = SchemaSync::new(&SHOP_SCHEMA).prepare(&scratch_connect).await?;  // once
for tenant in tenants {
    match sync.apply(&tenant.connect()).await {
        Ok(r) => log::info!("{}: {} change(s)", tenant.slug, r.applied.len()),
        Err(e) => { log::error!("{}: {e}", tenant.slug); disable(&tenant); }
    }
}
```

`prepare` resolves the desired schema once (see *Normalising the desired schema*);
each tenant then costs one introspection and whatever `ALTER`s it needs. One failing
tenant does not stop the others. Provisioning a new shop is the same `apply` against an
empty database — there is no separate path to drift from.

### Data changes

A declarative file describes shape, not data. A backfill ("fill `pin` from the old
column, then drop it") is a named, run-once Rust step:

```rust
SchemaSync::new(&SHOP_SCHEMA)
    .after("backfill-staff-pin", |db| async move {
        db.execute("UPDATE staff SET pin = legacy_pin WHERE pin IS NULL").await
    })
```

It runs once per database, after the schema change it depends on, and is recorded by
name in `kw_schema_history`. This is the one place a "has this run?" ledger is still
needed, and it is kept to data — the schema itself is never replayed from it.

## Reference-level explanation

### Where it lives

- `kernway-orm-sql::schema` — `Schema`, `SchemaSync`, the schema model, the diff,
  the safety classification, the lock, the history table. Generic over
  `C: SqlConnect`.
- Each driver implements three things through `SqlConn` / `SqlDialect`:
  **introspection** (catalog → model), **DDL rendering** (a change → its dialect's
  `ALTER`), and **the lock**.
- `DriverCapabilities::migrations` becomes `true` for a driver once it passes the
  schema conformance scenarios.

Not in `kernway-orm-core`: the non-SQL backends (MongoDB, Meilisearch, memory) have no
DDL to diff.

### The schema model

```rust
pub struct SchemaModel { pub tables: BTreeMap<String, Table> }
pub struct Table {
    pub columns: Vec<Column>,          // declaration order
    pub primary_key: Vec<String>,
    pub indexes: BTreeMap<String, Index>,
    pub foreign_keys: BTreeMap<String, ForeignKey>,
}
pub struct Column {
    pub name: String,
    pub sql_type: String,              // as the database reports it, normalised
    pub nullable: bool,
    pub default: Option<String>,       // as the database reports it
    pub renamed_from: Option<String>,  // from the `kw: renamed-from` hint
}
```

Managed objects in the first cut: tables, columns (type, nullability, default),
primary keys, indexes (incl. unique), foreign keys. Views, triggers, procedures,
check constraints, partitions and sequences are out of scope; a schema file that
contains them is rejected, not half-handled.

### Normalising the desired schema

The hard part of a schema diff is equality. `INT` and `INTEGER`, `VARCHAR(8)` and
`varchar(8)`, `DEFAULT 0` and `DEFAULT '0'` are the same column, and only the
database knows its own spellings. Kernway does **not** parse DDL into a model itself.
It lets the database do it:

1. Create a **scratch namespace** on the same server.
2. Run the schema file there (`execute_script`, the driver's own splitter).
3. Introspect the scratch namespace — the same introspection used on the real database.
4. Drop the scratch namespace.

Both sides of the diff then come from the same catalog queries, so equal means equal.
Atlas (its "dev database") and Skeema (its temporary schema) work the same way, for the
same reason. A syntax error in the schema file surfaces here, before any real
database is touched.

| Backend | Scratch namespace | Needs |
|---|---|---|
| MySQL / MariaDB | `CREATE DATABASE _kw_scratch_<random>` | `CREATE`/`DROP` on databases (joy-pos's provisioning user already has it) |
| PostgreSQL | `CREATE SCHEMA _kw_scratch_<random>` in the same database | `CREATE` on the database |
| SQL Server | a schema in the same database | `CREATE SCHEMA` |
| SQLite | an in-memory database | nothing |
| Oracle | a configured scratch user | a user the app may create objects in — see Unresolved |

`prepare` does this once; the resolved model is then reused for every tenant.

The `kw: renamed-from` hints are read from the schema file's comments (the one thing
parsed textually — a comment, not SQL) and attached to the model after introspection.

### The diff

Compare desired against actual table by table, column by column, by name. Each
difference becomes a `Change` with a safety class (the table in the guide). The
**rename** hint turns a drop/add pair into `RenameColumn` when the actual table has
the old name and not the new one; when it already has the new name, the hint is
inert.

Ordering: create tables → add/rename/widen columns → add indexes → add foreign keys,
so a foreign key never references something not yet created; destructive changes
(when allowed) go last, in reverse dependency order.

Tables present in the database but absent from the file are reported as
`drop-table` (held back), except Kernway's own (`kw_schema_history`, the lock table)
and tables listed in `kernway.schema.ignore-tables`.

### Rendering

Each dialect renders changes to its own syntax: MySQL `MODIFY COLUMN`, PostgreSQL
`ALTER COLUMN … TYPE … USING`, SQL Server `ALTER COLUMN`, Oracle `MODIFY (…)`. A driver
renders a whole plan (`render_all`) and sees both the desired and the actual model, so an
engine that cannot alter in place can rebuild instead: SQLite groups every change to one
table into the documented rebuild (create the new shape, copy the shared columns, drop,
rename, recreate indexes, then `foreign_key_check`), switching `foreign_keys` off for the
run through a `before_transaction` hook — the pragma is a no-op inside a transaction, and
with it on the `DROP` of the old table would cascade to the rows that reference it. A
held-back change is never slipped into a rebuild.

A rename hint carries the column's old definition: a rename that also narrows the type
or adds `NOT NULL` is classed like that alteration (held), not as a plain rename. A
change to whether the database generates a column (identity / auto-increment) is held.

### The lock

Two instances starting together must not both add the same column. The lock is held
on a **dedicated lock connection**, separate from the **work connection** that runs
the DDL — so a statement that implicitly commits (MySQL, Oracle) cannot release it.
Dropping the lock connection (crash, network loss) releases it on the server, so a
dead instance never leaves a stale lock behind. The diff is computed **under** the
lock, so the second instance sees the first one's work and has nothing to do.

| Backend | Acquire | Release |
|---|---|---|
| MySQL / MariaDB | `SELECT GET_LOCK('<db>.kw_schema', timeout)` | `RELEASE_LOCK` |
| PostgreSQL | `pg_advisory_lock(<key>)` with `lock_timeout` | `pg_advisory_unlock` |
| SQL Server | `sp_getapplock … @LockOwner='Session'` | `sp_releaseapplock` |
| Oracle | `SELECT … FROM kw_schema_lock FOR UPDATE WAIT n` in an open transaction | `ROLLBACK` |
| SQLite | `BEGIN IMMEDIATE` on the work connection | `COMMIT` |

Oracle uses a one-row lock table because `DBMS_LOCK` needs an `EXECUTE` grant an
application user often lacks. The MySQL lock name carries the database name because
`GET_LOCK` names are server-wide; Postgres advisory locks are already per-database.

### Failure

A statement that fails stops the run and returns the error. On transactional-DDL
databases (PostgreSQL, SQLite, SQL Server for most DDL) the run's changes roll back
together. On MySQL, MariaDB and Oracle, each statement commits on its own, so the
statements before the failure stay applied — and **that needs no repair step**: the
next run diffs again and finds only what is still missing. This is the main
operational gain over numbered migrations, where a half-applied file is a stuck state.

### The history table

```sql
kw_schema_history (
  id          <auto>       PRIMARY KEY,
  kind        VARCHAR(16)  NOT NULL,   -- 'apply' | 'step'
  name        VARCHAR(200) NOT NULL,   -- step name, or the schema hash for 'apply'
  statements  <text>       NOT NULL,   -- the SQL that ran
  applied_at  <timestamp>  NOT NULL,
  duration_ms BIGINT       NOT NULL
)
```

An audit trail of what was run and when — not the source of truth. Deleting it loses
history and nothing else (except that `after` steps would run again, which is why they
must be idempotent; the guide says so).

### Startup and thread-per-core

A `SqlDb` is a per-shard, `!Send` pool. Schema work is not per-shard: running it on
every shard would race N copies against the lock for nothing. The app runs
`SchemaSync` **once, before the shards start serving**, on the bootstrap executor, and
starts the server after it returns. Nothing in it needs to be `Send`.

The app calls it explicitly in `main` rather than the server running it from
configuration: an app with many databases has to loop over them itself, and one
visible call is easier to follow than a hidden startup hook. A database-per-tenant app
may sync tenants concurrently on that one executor (independent databases, independent
locks); bounded concurrency (default 4) keeps it from opening hundreds of connections
at once.

### Configuration (KEP-0007)

```properties
# apply | plan | off
kernway.schema.mode = apply
kernway.schema.lock-timeout-secs = 60
kernway.schema.allow-destructive =       # comma-separated kind:object list
kernway.schema.ignore-tables =           # tables in the database the file does not own
```

### Not specified here

- Views, triggers, procedures, check constraints, partitions, sequences.
- One schema file that targets several dialects. A file is written in one dialect;
  an app that supports two databases keeps two files.
- Online / zero-downtime DDL (gh-ost, pt-osc, `ALGORITHM=INPLACE`, `CONCURRENTLY`).

## Drawbacks

- **The generated SQL is not written by a human.** A reviewer sees a schema diff, not
  the `ALTER`; a surprising plan is caught only if someone runs `plan` before deploy.
  Mitigated by the safe/held-back split — the automatic part only adds — and by `plan`
  mode in CI, but it is less explicit than a migration file.
- **Renames need a hint.** Forget it and the rename shows up as a held-back drop plus a
  new empty column; data stays in the old column until someone notices.
- **Data migrations are second-class.** `after` steps exist, but a complex
  expand-backfill-contract change spans several deploys and the declarative file
  cannot express the order. Migration files express it naturally.
- **The scratch namespace needs privileges.** Creating a database/schema on startup is
  more than many production DB users are allowed. Oracle in particular has no cheap
  equivalent (see Unresolved).
- **Per-dialect work is large.** Introspection and DDL rendering for five backends, and
  SQLite's table rebuild, are much more code than a migration runner. The conformance
  suite is what keeps it honest.
- **Startup reads the catalog of every database**, even when nothing changed — a few
  queries per tenant per start.

## Rationale and alternatives

**Numbered migration files (Flyway, Rails, sqlx, refinery).** The first draft of this
KEP. Explicit, reviewable SQL, natural for data migrations. Rejected for the reasons
under *Why not numbered migration files*: two sources of truth, a schema nobody can
read in one place, and stuck states after a partial failure on non-transactional-DDL
databases.

**Derive the schema from `#[entity]` structs (Hibernate `ddl-auto=update`).** No extra
file at all. Rejected because an entity describes what the code reads, not the table:
joy-pos's entities deliberately map only the fields a query needs, and indexes,
foreign keys and unmapped tables have no home in a struct. Hibernate's `update` also
shows the failure mode — it only ever adds, silently, and cannot tell a rename from a
drop. Kernway's version keeps the add-only default but makes the rest visible and
explicit.

**Parse the DDL ourselves instead of using a scratch namespace.** No privileges needed.
Rejected for the first cut: correct type, default and collation normalisation per
dialect is exactly the kind of fidelity that drifts from the real database, producing
phantom diffs (`int(11)` vs `int`) on every start. Letting the database normalise both
sides removes the class of bug. A parser can be added later as a fallback for
environments without the privilege.

**Diff against a recorded copy of the last applied schema** (the hash in the history
table) instead of the live catalog. Faster, but blind to hand edits — the drift this
KEP exists to catch.

**Do nothing.** Every app reinvents a worse version; joy-pos already did, and its
existing tenants are the proof.

## Prior art

- **Atlas** (ariga.io) — declarative schema-as-code, diffed against a database; uses a
  "dev database" to normalise the desired schema, classifies destructive changes, and
  offers a plan/apply split. The closest model to this KEP.
- **Skeema** (MySQL) — one `CREATE TABLE` file per table, diffed against the live
  server via a temporary schema; refuses destructive changes without `--allow-unsafe`.
  Kernway's per-object allow list is stricter than Skeema's single flag.
- **Prisma `db push` / `migrate diff`** — declarative model, diff to SQL; `db push`
  warns and stops on data loss.
- **migra** (PostgreSQL) — schema diff between two live databases.
- **SQL Server Data Tools (dacpac)** — declarative database project, deployment plan
  generated against the target, with "block on possible data loss" on by default.
- **Hibernate `ddl-auto`** — the cautionary tale: implicit, add-only, no plan, no
  rename, discouraged for production by its own docs.
- **Flyway / Liquibase / Rails / sqlx** — the imperative alternative, considered and
  declined above. Spring Boot runs Flyway at startup when it is on the classpath;
  Kernway runs `SchemaSync` where the app calls it.

## Unresolved questions

- **Oracle's scratch namespace.** Options: a configured scratch user/schema the app
  may create objects in; `CREATE PRIVATE TEMPORARY TABLE` (18c+) is too limited; or a
  DDL parser as Oracle's fallback. Leaning: a configured scratch schema, documented as
  a deployment requirement for Oracle only.
- **Is widening `NOT NULL` → nullable really safe** for an app whose code assumes
  non-null? It loses no data, so it is classed safe; the app's own types catch the
  rest. Revisit if it bites.
- Default concurrency for many tenants: 4 is a guess; measure on joy-pos.

## Future possibilities

- ~~**`kernway db plan|apply`** in the CLI, on the same `SchemaSync`.~~ Done, the way
  Prisma (`migrate diff` / `db push` / `db pull`), Atlas (`schema apply`) and sqlx-cli
  work: a standalone command with the drivers built in, the database from `--url` or
  `DATABASE_URL`, the file from `--schema`, `kernway.schema.file` or `db/schema.sql`,
  and the rest of `kernway.schema.*` from the app's `application.properties`.
  `kernway db plan [--exit-code]`, `kernway db apply [--allow KEY]`, `kernway db dump`.
- **Views and check constraints** as managed objects.
- **A DDL parser fallback** for databases where a scratch namespace is not allowed.
- ~~**Schema status on `/health`** — "in sync", "N held back", "drifted" per database, so
  a monitor sees a tenant stuck behind.~~ Done: `SchemaStatus` records each database's
  last `apply` (in sync / held back / failed); `check()` is a readiness check that fails
  only on a failed sync, and `dev_panel()` (feature `dev-panel`) lists them all.
- ~~**Generate the schema file from an existing database** (introspect → `CREATE TABLE`
  text), for adopting Kernway on a database built some other way.~~ Done:
  `schema::dump(connect, ignore)`; the file resolves back to a model that plans nothing
  against its source (tested on SQLite, PostgreSQL, MySQL).
