//! `SqlIdempotencyStore` against a real MySQL / MariaDB server: the contract the `Idempotency`
//! middleware relies on — take a key once, refuse a twin and a different request,
//! replay what was kept, give a key back, take over a lapsed one. Needs
//! `KERNWAY_MYSQL_URL` (skipped without it).
#![cfg(feature = "mysql")]

use std::time::Duration;

use kernway_core::idempotency::{Begin, IdempotencyStore, StoredResponse};
use kernway_orm_sql::{SqlDb, SqlIdempotencyStore};
use kernway_orm_mysql::{MySqlConnect, MysqlConfig};

fn run<F: std::future::Future<Output = ()>>(f: F) {
    rt_core::Executor::new().unwrap().block_on(f).unwrap();
}

#[test]
fn mysql_idempotency_store_keeps_its_contract() {
    let Ok(url) = std::env::var("KERNWAY_MYSQL_URL") else { return };
    let cfg = MysqlConfig::from_url(&url).unwrap();
    let table = format!("kw_idem_{}", std::process::id());
    let c = cfg.clone();
    let store = SqlIdempotencyStore::with_table(move || MySqlConnect(c.clone()), &table);
    let lock = Duration::from_secs(30);
    run(async {
        store.ensure_table().await.unwrap();
        store.ensure_table().await.unwrap(); // idempotent
        assert_eq!(store.begin("k", "fp", lock).await.unwrap(), Begin::Fresh);
        assert_eq!(store.begin("k", "fp", lock).await.unwrap(), Begin::InProgress);
        assert_eq!(store.begin("k", "other", lock).await.unwrap(), Begin::Mismatch);

        let body: Vec<u8> = (0..=255u8).collect(); // any bytes survive
        let kept = StoredResponse {
            status: 201,
            headers: vec![("content-type".into(), "application/json".into()), ("location".into(), "/payments/7".into())],
            body,
        };
        store.complete("k", &kept, Duration::from_secs(60)).await.unwrap();
        assert_eq!(store.begin("k", "fp", lock).await.unwrap(), Begin::Replay(kept.clone()));
        assert_eq!(store.begin("k", "other", lock).await.unwrap(), Begin::Mismatch);
        store.abandon("k").await.unwrap();
        assert_eq!(store.begin("k", "fp", lock).await.unwrap(), Begin::Replay(kept), "a finished key is not given back");

        assert_eq!(store.begin("j", "fp", lock).await.unwrap(), Begin::Fresh);
        store.abandon("j").await.unwrap();
        assert_eq!(store.begin("j", "fp2", lock).await.unwrap(), Begin::Fresh, "given back, so anything may take it");

        // A holder that never comes back: its lock lapses and a retry takes over.
        assert_eq!(store.begin("gone", "fp", Duration::from_millis(1)).await.unwrap(), Begin::Fresh);
        rt_core::sleep(Duration::from_millis(20)).await;
        assert_eq!(store.begin("gone", "fp", lock).await.unwrap(), Begin::Fresh);
        assert_eq!(store.begin("gone", "fp", lock).await.unwrap(), Begin::InProgress);

        // A kept response past its keep time is gone.
        assert_eq!(store.begin("old", "fp", lock).await.unwrap(), Begin::Fresh);
        let empty = StoredResponse { status: 204, headers: vec![], body: vec![] };
        store.complete("old", &empty, Duration::from_millis(1)).await.unwrap();
        rt_core::sleep(Duration::from_millis(20)).await;
        assert!(store.purge_expired().await.unwrap() >= 1);
        assert_eq!(store.begin("old", "fp", lock).await.unwrap(), Begin::Fresh);
        SqlDb::open(MySqlConnect(cfg.clone()), 1).await.unwrap().execute(&format!("DROP TABLE `{table}`")).await.unwrap();
    });
}
