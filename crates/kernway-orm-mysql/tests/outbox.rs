//! `Outbox` (durable events) against a real MySQL / MariaDB server: the table's
//! DDL, commit-only delivery, retry. Needs `KERNWAY_MYSQL_URL` (skipped without it).
#![cfg(feature = "mysql")]

use std::rc::Rc;
use std::sync::{Arc, Mutex};

use kernway_events::EventBus;
use kernway_orm_core::error::OrmError;
use kernway_orm_core::transaction::TransactionalDriver;
use kernway_orm_mysql::{MySqlConnect, MysqlConfig};
use kernway_orm_sql::{Outbox, RelayReport, SqlDb};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct OrderPaid {
    order: u32,
}

fn run<F: std::future::Future<Output = ()>>(f: F) {
    rt_core::Executor::new().unwrap().block_on(f).unwrap();
}

#[test]
fn mysql_outbox_delivers_committed_events_once() {
    let Ok(url) = std::env::var("KERNWAY_MYSQL_URL") else { return };
    let cfg = MysqlConfig::from_url(&url).unwrap();
    let table = format!("kw_outbox_{}", std::process::id());
    let c = cfg.clone();
    let outbox = Outbox::new(move || MySqlConnect(c.clone())).table(&table).event::<OrderPaid>("order-paid");
    let seen = Arc::new(Mutex::new(Vec::new()));
    let s = Arc::clone(&seen);
    let bus = EventBus::builder()
        .on("receipt", move |e: Rc<OrderPaid>| {
            s.lock().unwrap().push(e.order);
            async { Ok(()) }
        })
        .build();
    run(async {
        outbox.ensure_table().await.unwrap();
        outbox.ensure_table().await.unwrap(); // idempotent
        let db = SqlDb::open(MySqlConnect(cfg.clone()), 2).await.unwrap();
        for (order, commit) in [(1, true), (2, false), (3, true)] {
            let ob = outbox.clone();
            let r: Result<(), OrmError> = db
                .transaction(move |tx| {
                    Box::pin(async move {
                        ob.record(&tx, &OrderPaid { order }).await?;
                        if commit { Ok(()) } else { Err(OrmError::Query("rolled back".into())) }
                    })
                })
                .await;
            assert_eq!(r.is_ok(), commit);
        }
        assert_eq!(outbox.relay(&bus).await.unwrap(), RelayReport { delivered: 2, failed: 0, skipped: 0 });
        assert_eq!(outbox.relay(&bus).await.unwrap().delivered, 0);
        assert_eq!(*seen.lock().unwrap(), vec![1, 3]);
        db.execute(&format!("DROP TABLE `{table}`")).await.unwrap();
    });
}
