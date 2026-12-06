---
kep: 0012
title: Scheduled jobs — one shard runs them, cron in a real time zone, a lease across instances
status: Draft
created: 2026-12-01
decided:
---

# KEP-0012: Scheduled jobs

## Summary

An app registers jobs on the builder — `.schedule("close-day", "0 2 * * *", tz, job)`
or `.every("sync", Duration::from_secs(30), job)` — and Kernway runs them. Three
decisions make that correct on Kernway's runtime rather than a port of `@Scheduled`:

1. **One shard runs the scheduler.** With N shards, a scheduler per shard would run
   every job N times. The scheduler is a task on shard 0; a job's future runs there.
2. **Cron fields are wall-clock time in an IANA zone**, read from the system's
   compiled tz database (TZif) — `America/Phoenix`, `Asia/Ho_Chi_Minh` — with its
   daylight-saving rules, including the POSIX rule that covers years past the table.
   A time that does not exist (spring forward) is moved forward by the gap (02:30 runs
   at 03:30); a time that occurs twice (fall back) runs once, at its first occurrence.
3. **Across instances, a lease.** Two instances (two pods, an edge box and the cloud)
   would each run the job. A job may name a `JobLock`; before each run the scheduler
   tries to take a lease on the job's name, and an instance that does not get it skips
   that run. Leases implement one small trait; an in-memory one ships first,
   SQL- and Redis-backed ones (the ones that span instances) follow.

Missed runs are not caught up, a run still going when the next is due makes that next
one skip (logged), a failing or panicking job is logged and keeps its schedule, and on
shutdown no new run starts while running ones get the drain period to finish.

## Motivation

Every non-trivial app has periodic work: close the day at 2 am shop time, purge expired
sessions, retry failed webhooks, refresh a cache. Today a Kernway app writes a loop with
`rt_core::sleep` — on which shard? (all of them, if it is in `on_shard_start`); in which
time zone? (UTC, so "2 am" moves by an hour twice a year); on how many instances? (all).
Each of those is a real bug, and each is easy to get wrong.

## Guide-level explanation

```rust
let shop_tz = Zone::named("America/Phoenix")?;          // from the system tz database
KernwayApp::builder()
    .schedule("close-day", Cron::parse("0 2 * * *")?.in_zone(shop_tz), || async {
        close_day().await.map_err(|e| e.to_string())
    })
    .every("retry-webhooks", Duration::from_secs(30), || async { retry().await })
    .job_lock(Arc::new(shared_lock))                     // optional: one instance per run
    .build()
```

- **Cron** — 5 fields (`min hour dom mon dow`) or 6 (`sec min hour dom mon dow`), with
  `*`, lists, ranges, steps, month and weekday names, and `L` is *not* supported (yet).
  Day-of-month and day-of-week combine like Vixie cron: when both are restricted, either
  matching fires.
- **Zones** — `Zone::Utc`, `Zone::fixed(offset)`, `Zone::named("Area/City")`. Named zones
  load from `$TZDIR` or `/usr/share/zoneinfo` (Linux, macOS). Windows ships no tz
  database: there `Zone::named` reads `$TZDIR` (point it at a tzdata copy) and otherwise
  fails at startup with a message that says so.
- **Jobs** — `Fn() -> impl Future<Output = Result<(), String>>`. The future runs on shard
  0 and may use that shard's pools.

## Reference-level explanation

- **Crate** `kernway-scheduler`, no dependency on the server: `Cron`, `Zone`,
  `Schedule::{Cron, Every}`, `Scheduler` (a future that runs until a `Shutdown`), `JobLock`.
  `kernway-server` registers the scheduler on shard 0 through its existing shard-start
  hook.
- **Next fire time** is computed in civil (wall-clock) time: walk days forward from the
  civil time of "now", find the first matching second, convert to UTC with the zone.
  Converting a civil time tries the zone's offsets just before and after it: exactly one
  consistent → that; two → the earlier (the first occurrence); none → a gap, and the
  pre-transition offset is used, which moves the time forward by the gap's length.
- **TZif** — version 2+ files: the 64-bit transition table, the type table, and the
  footer's POSIX TZ string for instants past the last transition (`EST5EDT,M3.2.0,M11.1.0`,
  southern-hemisphere rules that wrap the year, `Jn`/`n` day forms, explicit times).
- **Loop** — sleep until the earliest next fire, capped at 60 s so a wall-clock jump
  (NTP, a laptop waking) is noticed; at each due job: skip if its previous run is still
  going; else try the lease (if configured); else spawn the run as its own task on shard
  0, catching panics. Next fire is computed from the scheduled instant, not from when the
  run ended — `every` is fixed-rate.
- **JobLock** — `try_acquire(job, lease_until) -> bool`, `release(job)`. The lease
  outlives a crashed instance only until `lease_until`, so a dead holder blocks at most
  one period. A job's lease defaults to its period (or 10 minutes for cron) and can be
  set per job. Shipped implementations:
  - `MemoryJobLock` (this crate) — tests and single-instance apps;
  - `kernway_orm_sql::SqlJobLock` (feature `job-lock`) — any SQL backend: an `UPDATE`
    of an expired row, else an `INSERT` the primary key lets one instance win; times
    as Unix milliseconds; rows older than a day are deleted by the next taker;
  - `kernway_redis::RedisJobLock` (feature `job-lock`) — `SET key holder PX ms NX`;
    the key expires with the lease.

## Drawbacks

- A tz database parser is code Kernway now owns; the tz data itself comes from the OS
  and can be stale on an old system (the footer rule keeps it right until the rules
  change).
- Windows needs `TZDIR` for named zones.
- Shard 0 does a little more work than the others. Jobs are expected to be I/O-bound;
  a CPU-heavy job belongs on `spawn_blocking`.
- No catch-up of missed runs: a job that must run once per day *exactly* has to check
  its own bookkeeping.

## Rationale and alternatives

**A scheduler per shard, each running its share.** Spreads load, but "its share" of a
cron job is not a thing — the job runs once. Rejected.

**The `chrono-tz`/`cron` crates.** Embed the tz database at compile time (stale with the
binary rather than the OS) and add a dependency tree; KEP-0000 favours writing the small
core ourselves. The TZif format is stable and documented (RFC 8536).

**Run in UTC only.** Simple and wrong for "2 am at the shop" in any zone with DST.

**Spring's `@Scheduled` + ShedLock.** The model this follows: Spring runs `@Scheduled`
methods on a task scheduler (one per JVM) and needs ShedLock for multi-instance — the
lease here. Kernway registers jobs explicitly on the builder instead of scanning
annotations (KEP-0001).

## Prior art

Vixie cron (field semantics, DOM/DOW "or"), Spring `CronExpression` (6 fields, DST gap
handling), ShedLock (lease-based job lock), RFC 8536 (TZif), POSIX `TZ` (footer rules),
Quartz (misfire policies — not adopted: no catch-up).

## Unresolved questions

- ~~`L`, `W`, `#` cron extensions (last day of month, nearest weekday, nth weekday).~~ Done, Quartz semantics: `L`, `L-n`, `nW`, `LW` in day-of-month; `dL`, `d#n` in day-of-week.
- Whether to ship an embedded fallback tz database for Windows.

## Future possibilities

- ~~A `#[scheduled]` attribute that registers through the same builder call.~~ Done: `#[scheduled(cron = .., zone = ..)]` / `#[scheduled(every = "30s")]` on a method of a `#[controller]` impl, mounted by `controller(..)`.
- ~~Job metrics (runs, failures, duration) through `kernway-metrics`.~~ Done: `Scheduler::metrics` (feature `metrics`), turned on by kernway-server's `.metrics(path)`.
- ~~Catch-up policies per job.~~ Decided: no catch-up, as Spring `@Scheduled`, Go cron
  libraries and plain cron do — a run missed while no instance was up is skipped, and
  the next occurrence runs on time. Work that must happen once per period goes on the
  durable job queue (KEP-0017), which keeps it until it has run.
