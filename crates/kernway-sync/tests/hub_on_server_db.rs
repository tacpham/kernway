//! A hub on PostgreSQL or MySQL, an edge on SQLite: the hub's statements (ingest,
//! pull, record, take-over) in the server dialects. Runs when `KERNWAY_PG_URL` /
//! `KERNWAY_MYSQL_URL` is set; skipped otherwise.

use std::net::TcpStream;
use std::time::Duration;

use kernway_orm_core::error::OrmError;
use kernway_orm_core::transaction::TransactionalDriver;
use kernway_orm_mysql::{MySqlConnect, MysqlConfig};
use kernway_orm_postgres::{PgConfig, PgConnect};
use kernway_orm_sql::{Param, SqlConn, SqlConnect, SqlDb, SqlTx};
use kernway_orm_sqlite::{SqliteConfig, SqliteConnect};
use kernway_server::{KernwayApp, Request, RequestScope};
use kernway_sync::{OpMeta, SyncLog};
use rt_core::Shutdown;
use serde::{Deserialize, Serialize};

const TOKEN: &str = "s3cret";

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TicketPaid {
    ticket: i64,
    cents: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PriceSet {
    service: String,
    cents: i64,
}

fn run<F: std::future::Future<Output = ()>>(f: F) {
    rt_core::Executor::new().unwrap().block_on(f).unwrap();
}

/// Registrations whose SQL is in `C`'s dialect, on tables named after `tag`.
fn log<C: SqlConnect + 'static>(connect: impl Fn() -> C + Send + Sync + 'static, node: &str, tag: &str) -> SyncLog<C> {
    let d = <C::Sql as SqlConn>::dialect();
    let tickets = format!("INSERT INTO {} (id, cents) VALUES ({}, {})", d.quote_identifier(&format!("{tag}_tickets")), d.placeholder(1), d.placeholder(2));
    let prices = format!("INSERT INTO {} (service, cents) VALUES ({}, {})", d.quote_identifier(&format!("{tag}_prices")), d.placeholder(1), d.placeholder(2));
    SyncLog::new(connect, node)
        .token(TOKEN)
        .table_prefix(&format!("{tag}_sync"))
        .op("ticket-paid", move |op: TicketPaid, tx: SqlTx<C>, _meta: OpMeta| {
            let sql = tickets.clone();
            async move { tx.execute_with(&sql, &[Param::from(op.ticket), Param::from(op.cents)]).await.map(drop).map_err(|e| e.to_string()) }
        })
        .op("price-set", move |op: PriceSet, tx: SqlTx<C>, _meta: OpMeta| {
            let sql = prices.clone();
            async move { tx.execute_with(&sql, &[Param::from(op.service.as_str()), Param::from(op.cents)]).await.map(drop).map_err(|e| e.to_string()) }
        })
}

async fn schema<C: SqlConnect + 'static>(db: &SqlDb<C>, tag: &str) {
    let d = <C::Sql as SqlConn>::dialect();
    db.execute(&format!("CREATE TABLE {} (id BIGINT PRIMARY KEY, cents BIGINT NOT NULL)", d.quote_identifier(&format!("{tag}_tickets")))).await.unwrap();
    db.execute(&format!("CREATE TABLE {} (service VARCHAR(64) PRIMARY KEY, cents BIGINT NOT NULL)", d.quote_identifier(&format!("{tag}_prices")))).await.unwrap();
}

async fn drop_all<C: SqlConnect + 'static>(db: &SqlDb<C>, tag: &str) {
    let d = <C::Sql as SqlConn>::dialect();
    for t in ["tickets", "prices", "sync_ops", "sync_applied", "sync_epoch", "sync_peer", "sync_puller", "sync_pulled"] {
        let _ = db.execute(&format!("DROP TABLE {}", d.quote_identifier(&format!("{tag}_{t}")))).await;
    }
}

async fn count<C: SqlConnect + 'static>(db: &SqlDb<C>, sql: &str) -> i64 {
    let v = db.query_scalar(sql, &[]).await.unwrap();
    v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())).unwrap()
}

struct Hub {
    url: String,
    stop: Shutdown,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Hub {
    fn start<C: SqlConnect + 'static>(hub: SyncLog<C>) -> Self {
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let (push, pull) = (hub.clone(), hub);
        let app = KernwayApp::builder()
            .bind(&format!("127.0.0.1:{port}"))
            .workers(2)
            .post("/_sync/push", move |req: Request, _s: &RequestScope| {
                let s = push.clone();
                async move { s.handle_push(&req).await }
            })
            .post("/_sync/pull", move |req: Request, _s: &RequestScope| {
                let s = pull.clone();
                async move { s.handle_pull(&req).await }
            })
            .build();
        let stop = app.shutdown_handle();
        let thread = std::thread::spawn(move || app.run_until_shutdown().unwrap());
        for _ in 0..200 {
            if TcpStream::connect(("127.0.0.1", port)).is_ok() {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        Self { url: format!("http://127.0.0.1:{port}/_sync"), stop, thread: Some(thread) }
    }
}

impl Drop for Hub {
    fn drop(&mut self) {
        self.stop.trigger();
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

fn scenario<C: SqlConnect + 'static>(hub_connect: impl Fn() -> C + Send + Sync + Clone + 'static, name: &str) {
    let tag = format!("kwsync_{name}_{}", std::process::id());
    let dir = std::env::temp_dir().join(format!("{tag}-edge"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let edge_cfg = SqliteConfig::file(dir.join("edge.db")).busy_timeout(Duration::from_secs(5));
    let e = edge_cfg.clone();
    let edge_log = log(move || SqliteConnect(e.clone()), "shop-17-edge", &tag);
    let hub_log = log(hub_connect.clone(), "cloud", &tag);
    run(async {
        let hub_db = SqlDb::open(hub_connect(), 2).await.unwrap();
        drop_all(&hub_db, &tag).await;
        let edge_db = SqlDb::open(SqliteConnect(edge_cfg.clone()), 2).await.unwrap();
        schema(&hub_db, &tag).await;
        schema(&edge_db, &tag).await;
        hub_log.ensure_tables().await.unwrap();
        edge_log.ensure_tables().await.unwrap();
        let hub = Hub::start(hub_log.clone());
        let peer = edge_log.peer(&hub.url, &["shop-17"]);
        let tickets = format!("{tag}_tickets");

        let pay = |ticket: i64, commit: bool| {
            let (node, sql) = (edge_log.clone(), format!("INSERT INTO {tickets} (id, cents) VALUES (?, ?)"));
            let db = edge_db.clone();
            async move {
                db.transaction(move |tx| {
                    Box::pin(async move {
                        tx.execute_with(&sql, &[Param::from(ticket), Param::from(100 * ticket)]).await?;
                        node.record(&tx, "shop-17", &TicketPaid { ticket, cents: 100 * ticket }).await?;
                        if commit { Ok(()) } else { Err(OrmError::Query("declined".into())) }
                    })
                })
                .await
            }
        };
        pay(1, true).await.unwrap();
        assert!(pay(2, false).await.is_err());
        pay(3, true).await.unwrap();

        // The hub records its own op, in its own dialect.
        let (h, d) = (hub_log.clone(), <C::Sql as SqlConn>::dialect());
        let price_sql = format!("INSERT INTO {} (service, cents) VALUES ({}, {})", d.quote_identifier(&format!("{tag}_prices")), d.placeholder(1), d.placeholder(2));
        hub_db
            .transaction(move |tx| {
                Box::pin(async move {
                    tx.execute_with(&price_sql, &[Param::from("gel"), Param::from(3500i64)]).await?;
                    h.record(&tx, "shop-17", &PriceSet { service: "gel".into(), cents: 3500 }).await?;
                    Ok(())
                })
            })
            .await
            .unwrap();

        let round = peer.sync_once().await.unwrap();
        assert_eq!((round.pushed, round.pulled), (2, 1));
        let q = |t: &str| format!("SELECT COUNT(*) FROM {}", d.quote_identifier(&format!("{tag}_{t}")));
        assert_eq!(count(&hub_db, &q("tickets")).await, 2);
        assert_eq!(count(&edge_db, &q("prices")).await, 1);
        assert_eq!(peer.sync_once().await.unwrap().pushed, 0, "nothing twice");
        assert_eq!(hub_log.applied().await.unwrap()["shop-17-edge"], 2);

        // Failover: the hub takes the shop, the edge's unsynced sale arrives late
        // (applied by default), and the edge is fenced.
        assert_eq!(hub_log.take_over("shop-17").await.unwrap().epoch, 1);
        pay(4, true).await.unwrap();
        peer.sync_once().await.unwrap();
        assert_eq!(count(&hub_db, &q("tickets")).await, 3);
        assert!(pay(5, true).await.unwrap_err().to_string().contains("written by cloud"));
        hub_log.assign_writer("shop-17", "shop-17-edge").await.unwrap();
        peer.sync_once().await.unwrap();
        pay(5, true).await.unwrap();
        peer.sync_once().await.unwrap();
        assert_eq!(count(&hub_db, &q("tickets")).await, 4);

        // Pruning: the edge's next pull tells the hub it holds everything.
        peer.sync_once().await.unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        assert!(hub_log.prune(std::time::Duration::ZERO).await.unwrap() > 0);
        assert_eq!(count(&hub_db, &q("sync_ops")).await, 0, "the only puller holds every op");

        drop(hub);
        drop_all(&hub_db, &tag).await;
    });
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn hub_on_postgres() {
    let Ok(url) = std::env::var("KERNWAY_PG_URL") else {
        eprintln!("KERNWAY_PG_URL not set: skipped");
        return;
    };
    let cfg = PgConfig::from_url(&url).unwrap();
    scenario(move || PgConnect(cfg.clone()), "pg");
}

#[test]
fn hub_on_mysql() {
    let Ok(url) = std::env::var("KERNWAY_MYSQL_URL") else {
        eprintln!("KERNWAY_MYSQL_URL not set: skipped");
        return;
    };
    let cfg = MysqlConfig::from_url(&url).unwrap();
    scenario(move || MySqlConnect(cfg.clone()), "mysql");
}
