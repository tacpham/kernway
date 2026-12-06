# Background Jobs

Work that must happen after a request, and must not be lost — send the receipt,
settle the card, post to accounting, print to the kitchen — goes in a **durable
job**: a row in your own database, run by a worker, retried until it succeeds
([KEP-0017](https://github.com/tacpham/kernway/blob/main/docs/kep/0017-durable-jobs.md)).

```toml
kernway-orm-sql = { version = "…", features = ["jobs"] }
```

## Define and run

```rust,ignore
use kernway_orm_sql::{Enqueue, JobError, JobOptions, Jobs};

#[derive(Serialize, Deserialize)]
struct SendReceipt { order: u64 }

#[derive(Serialize, Deserialize)]
struct SettleCard { payment: u64 }

let jobs = Jobs::new(move || MySqlConnect(cfg.clone()))
    .job("send-receipt", |job: SendReceipt, _ctx| async move {
        mailer().send_receipt(job.order).await.map_err(JobError::retry)
    })
    .job_with(
        "settle-card",
        JobOptions::new().queue("payments").max_attempts(20).timeout(Duration::from_secs(30)),
        |job: SettleCard, ctx| async move {
            // ctx.attempt: 1, 2, …   ctx.id: the job's id
            settle(job.payment).await
        },
    )
    .queue("default", 8)    // run up to 8 of these at once in this process
    .queue("payments", 2);
jobs.ensure_table().await?; // or put jobs.create_table_sql() in your schema

KernwayApp::builder()
    .background("jobs", { let jobs = jobs.clone(); move |stop| jobs.clone().run(stop) })
    // …
    .build()
    .run()
```

The name given to `job` (`"send-receipt"`) is stored with each job: keep it
stable across releases. Renaming the Rust type is fine.

## Enqueue with the data it is about

```rust,ignore
let order = db.transaction(|tx| Box::pin(async move {
    let order = save_order(&tx).await?;
    jobs.enqueue(&tx, &SendReceipt { order: order.id }).await?;
    Ok(order)
})).await?;
jobs.kick(); // run it now instead of at the next poll (≤ 1 s)
```

The job commits with the order or not at all: no receipt for a rolled-back
order, no order without its receipt. Outside a transaction use
`jobs.enqueue_now(&job)`.

| Option | |
|---|---|
| `Enqueue::new().delay(Duration::from_secs(600))` | not before ten minutes from now |
| `.at(system_time)` | not before then |
| `.priority(10)` | before lower priorities on the same queue |
| `.queue("payments")` | another queue than the type's |
| `.unique("close-day:2026-12-05")` | skipped (returns `None`) while a job with that key waits or runs |
| `.max_attempts(3)` | instead of the type's (default 10) |

## When a job fails

| The handler returns | Then |
|---|---|
| `Ok(())` | done |
| `Err(JobError::retry(e))`, or `?` on a `String` / `OrmError` | runs again after 1 s, 2 s, 4 s … (≤ 1 h, with jitter) |
| `Err(JobError::retry_after(d, e))` | runs again no sooner than `d` |
| `Err(JobError::fail(e))` | dead now: another attempt cannot help |
| it panics, or runs past its `timeout` | a failed attempt |

A job out of attempts is **dead**: kept with its last error until you look.

```rust,ignore
for job in jobs.dead(50).await? { println!("{} {}: {:?}", job.id, job.kind, job.last_error) }
jobs.retry_dead(&id).await?;       // back on its queue, attempts reset
jobs.cancel(&id).await?;           // only before it starts
jobs.status(&id).await?;           // Queued / Running / Done / Dead / Cancelled
jobs.counts().await?["payments"];  // queued, running, dead — for a health check or metric
```

## Write handlers to run twice

A job runs **at least once**. If the process dies while a job runs, or cannot
record that it finished, another worker runs it again once its claim lapses
(`claim_for`, default 60 s; a running job keeps renewing it). Key the work on
something in the job so a second run does nothing new: "settle payment 42 if it
is not settled", not "charge 10 dollars".

## Deploys and several instances

- A deploy never cuts a job: when the old process starts to drain its worker
  stops taking jobs, and the jobs it is running finish first (up to
  `server.drain_timeout`; raise it if a job can take longer). The new process's
  worker picks up everything else.
- Any number of instances can work one table: each job is claimed by one.
- Recurring work: schedule the *enqueue* and make it unique, so it runs once
  however many instances run the schedule:

```rust,ignore
.schedule("close-day", Cron::parse("0 2 * * *")?.in_zone(zone), move || {
    let jobs = jobs.clone();
    async move {
        let day = today(zone);
        jobs.enqueue_now_with(&CloseDay { day }, Enqueue::new().unique(&format!("close-day:{day}")))
            .await.map(drop).map_err(|e| e.to_string())
    }
})
```

## Tuning

| | Default | |
|---|---|---|
| `poll_every(d)` | 1 s | how often an idle worker looks for due jobs |
| `claim_for(d)` | 60 s | how long a claim keeps other workers off a job |
| `retention(d)` | 1 day | how long done and cancelled jobs are kept |
| `table(name)` | `kernway_jobs` | |
| `holder(name)` | `host:pid` | who claimed a job, as stored |

The statements are portable SQL and are tested against SQLite, PostgreSQL and
MySQL; SQL Server and Oracle use the same statements but are not yet covered by
a live test.

## Metrics

Pass the registry your app serves `/metrics` from:

```rust
let jobs = Jobs::new(move || MySqlConnect(cfg.clone()))
    .metrics(kernway_metrics::global())
    .job("send-receipt", send_receipt);
```

- `kernway_jobs_run_seconds{kind, outcome}`: how long each run took, by kind
  and outcome (`done`, `retry`, `dead`). Its `_count` is the number of runs.
- `kernway_jobs_queue_size{queue, state}`: jobs each queue holds, `queued`,
  `running` or `dead`. The worker reads it every 5 s.

Alert on a growing `dead` count, or on `queued` that keeps rising.
