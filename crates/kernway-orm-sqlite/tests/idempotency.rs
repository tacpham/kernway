//! `SqlIdempotencyStore` against a real SQLite file: the contract the `Idempotency`
//! middleware relies on — take a key once, refuse a twin and a different request,
//! replay what was kept, give a key back, take over a lapsed one.

use std::time::Duration;

use kernway_core::idempotency::{Begin, IdempotencyStore, StoredResponse};
use kernway_orm_sql::SqlIdempotencyStore;
use kernway_orm_sqlite::{SqliteConfig, SqliteConnect};

fn run<F: std::future::Future<Output = ()>>(f: F) {
    rt_core::Executor::new().unwrap().block_on(f).unwrap();
}

#[test]
fn sqlite_idempotency_store_keeps_its_contract() {
    let dir = std::env::temp_dir().join(format!("kw-idem-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("app.db");
    let table = "kernway_idempotency".to_string();
    let p = path.clone();
    let store = SqlIdempotencyStore::with_table(move || SqliteConnect(SqliteConfig::file(&p).busy_timeout(Duration::from_secs(5))), &table);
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
        let _ = std::fs::remove_dir_all(&dir);
    });
}
