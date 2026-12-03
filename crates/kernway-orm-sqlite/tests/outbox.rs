//! `Outbox` (durable events, KEP-0013) against a real SQLite file: recorded in a
//! transaction, delivered by `relay` to the event bus, retried, parked, claimed by
//! one of several relaying instances.

use std::path::PathBuf;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kernway_events::EventBus;
use kernway_orm_core::error::OrmError;
use kernway_orm_core::transaction::TransactionalDriver;
use kernway_orm_sql::{Outbox, RelayReport, SqlDb, Value};
use kernway_orm_sqlite::{SqliteConfig, SqliteConnect};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct OrderPaid {
    order: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Refunded {
    order: u32,
}

fn run<F: std::future::Future<Output = ()>>(f: F) {
    rt_core::Executor::new().unwrap().block_on(f).unwrap();
}

struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Self {
        let d = std::env::temp_dir().join(format!("kw-outbox-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        Self(d)
    }

    fn connect(&self) -> SqliteConnect {
        SqliteConnect(SqliteConfig::file(self.0.join("app.db")).busy_timeout(Duration::from_secs(5)))
    }

    fn outbox(&self) -> Outbox<SqliteConnect> {
        let path = self.0.join("app.db");
        Outbox::new(move || SqliteConnect(SqliteConfig::file(&path).busy_timeout(Duration::from_secs(5))))
            .event::<OrderPaid>("order-paid")
            .event::<Refunded>("refunded")
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A bus whose `OrderPaid` listener records what it saw.
fn recording_bus() -> (EventBus, Arc<Mutex<Vec<u32>>>) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let s = Arc::clone(&seen);
    let bus = EventBus::builder()
        .on("receipt", move |e: Rc<OrderPaid>| {
            let s = Arc::clone(&s);
            async move {
                s.lock().unwrap().push(e.order);
                Ok(())
            }
        })
        .build();
    (bus, seen)
}

async fn count(db: &SqlDb<SqliteConnect>, sql: &str) -> i64 {
    db.query_scalar(sql, &[]).await.unwrap().as_i64().unwrap()
}

#[test]
fn an_event_is_delivered_only_if_its_transaction_commits() {
    let dir = Dir::new("commit");
    let outbox = dir.outbox();
    let (bus, seen) = recording_bus();
    run(async {
        outbox.ensure_table().await.unwrap();
        let db = SqlDb::open(dir.connect(), 2).await.unwrap();
        db.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY)").await.unwrap();

        let ob = outbox.clone();
        db.transaction(move |tx| {
            Box::pin(async move {
                tx.execute_with("INSERT INTO orders (id) VALUES (1)", &[]).await?;
                ob.record(&tx, &OrderPaid { order: 1 }).await?;
                Ok(())
            })
        })
        .await
        .unwrap();

        let ob = outbox.clone();
        let rolled_back: Result<(), OrmError> = db
            .transaction(move |tx| {
                Box::pin(async move {
                    tx.execute_with("INSERT INTO orders (id) VALUES (2)", &[]).await?;
                    ob.record(&tx, &OrderPaid { order: 2 }).await?;
                    Err(OrmError::Query("card declined".into()))
                })
            })
            .await;
        assert!(rolled_back.is_err());

        assert!(seen.lock().unwrap().is_empty(), "nothing is delivered before the relay runs");
        let report = outbox.relay(&bus).await.unwrap();
        assert_eq!(report, RelayReport { delivered: 1, failed: 0, skipped: 0 });
        assert_eq!(*seen.lock().unwrap(), vec![1], "the rolled-back order's event never existed");
        assert_eq!(outbox.relay(&bus).await.unwrap().delivered, 0, "delivered once");
    });
}

#[test]
fn a_failing_listener_is_retried_with_backoff_then_parked() {
    let dir = Dir::new("retry");
    let outbox = dir.outbox().max_attempts(2);
    let calls = Arc::new(AtomicUsize::new(0));
    let c = Arc::clone(&calls);
    let bus = EventBus::builder()
        .on("flaky", move |_: Rc<Refunded>| {
            c.fetch_add(1, Ordering::SeqCst);
            async { Err("processor down".to_string()) }
        })
        .build();
    run(async {
        outbox.ensure_table().await.unwrap();
        outbox.record_now(&Refunded { order: 7 }).await.unwrap();
        assert_eq!(outbox.relay(&bus).await.unwrap().failed, 1);
        assert_eq!(outbox.relay(&bus).await.unwrap(), RelayReport::default(), "not due again for a second");
        rt_core::sleep(Duration::from_millis(1100)).await;
        assert_eq!(outbox.relay(&bus).await.unwrap().failed, 1, "retried after the backoff");
        rt_core::sleep(Duration::from_millis(2100)).await;
        assert_eq!(outbox.relay(&bus).await.unwrap(), RelayReport::default(), "parked after max_attempts");
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        let db = SqlDb::open(dir.connect(), 1).await.unwrap();
        let row = db.query("SELECT attempts, last_error, delivered_at FROM kernway_outbox", &[]).await.unwrap();
        assert_eq!(row.rows[0][0].as_i64(), Some(2));
        assert!(row.rows[0][1].as_str().unwrap().contains("processor down"), "{:?}", row.rows[0][1]);
        assert!(row.rows[0][2].is_null(), "parked, not delivered: it stays for someone to look at");
    });
}

#[test]
fn events_are_delivered_oldest_first_in_batches_and_old_rows_are_cleaned() {
    let dir = Dir::new("batch");
    let outbox = dir.outbox().batch(2).retention(Duration::ZERO);
    let (bus, seen) = recording_bus();
    run(async {
        outbox.ensure_table().await.unwrap();
        for order in 1..=5 {
            outbox.record_now(&OrderPaid { order }).await.unwrap();
        }
        assert_eq!(outbox.relay(&bus).await.unwrap().delivered, 2);
        assert_eq!(outbox.relay(&bus).await.unwrap().delivered, 2);
        assert_eq!(outbox.relay(&bus).await.unwrap().delivered, 1);
        assert_eq!(*seen.lock().unwrap(), vec![1, 2, 3, 4, 5]);
        rt_core::sleep(Duration::from_millis(5)).await;
        outbox.relay(&bus).await.unwrap();
        let db = SqlDb::open(dir.connect(), 1).await.unwrap();
        assert_eq!(count(&db, "SELECT COUNT(*) FROM kernway_outbox").await, 0, "delivered rows past retention are gone");
    });
}

#[test]
fn an_unknown_topic_or_type_is_an_error_not_a_silent_drop() {
    let dir = Dir::new("unknown");
    let outbox = dir.outbox();
    let (bus, _) = recording_bus();
    #[derive(Serialize)]
    struct NotRegistered;
    run(async {
        outbox.ensure_table().await.unwrap();
        let e = outbox.record_now(&NotRegistered).await.unwrap_err();
        assert!(e.to_string().contains("not an outbox event"), "{e}");

        let db = SqlDb::open(dir.connect(), 1).await.unwrap();
        db.execute(
            "INSERT INTO kernway_outbox (topic, payload, created_at, attempts, next_attempt_at, claimed_until) \
             VALUES ('from-a-newer-release', '{}', 0, 0, 0, 0)",
        )
        .await
        .unwrap();
        assert_eq!(outbox.relay(&bus).await.unwrap().failed, 1, "kept and retried: a later deploy may know it");
        let err = db.query_scalar("SELECT last_error FROM kernway_outbox", &[]).await.unwrap();
        assert!(matches!(&err, Value::Text(t) if t.contains("from-a-newer-release")), "{err:?}");
    });
}

#[test]
fn instances_relaying_at_once_deliver_each_event_once() {
    let dir = Arc::new(Dir::new("race"));
    run(async {
        let outbox = dir.outbox();
        outbox.ensure_table().await.unwrap();
        for order in 0..40 {
            outbox.record_now(&OrderPaid { order }).await.unwrap();
        }
    });
    let seen = Arc::new(Mutex::new(Vec::new()));
    let threads: Vec<_> = (0..4)
        .map(|i| {
            let (dir, seen) = (Arc::clone(&dir), Arc::clone(&seen));
            std::thread::spawn(move || {
                let outbox = dir.outbox().holder(&format!("instance-{i}")).batch(40);
                let bus = EventBus::builder()
                    .on("receipt", move |e: Rc<OrderPaid>| {
                        seen.lock().unwrap().push(e.order);
                        async { Ok(()) }
                    })
                    .build();
                run(async {
                    outbox.relay(&bus).await.unwrap();
                });
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
    let mut all = seen.lock().unwrap().clone();
    all.sort_unstable();
    assert_eq!(all, (0..40).collect::<Vec<_>>(), "every event once, none twice");
}
