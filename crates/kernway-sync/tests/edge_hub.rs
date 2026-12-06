//! An edge and a hub, each with its own SQLite database, syncing over real HTTP:
//! ops reach the other side once and in order, a rolled-back change never leaves,
//! the hub's writes come down, a take-over fences the edge, late ops follow the
//! policy, and the hub refuses what a node may not do.

use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use kernway_orm_core::error::OrmError;
use kernway_orm_core::transaction::TransactionalDriver;
use kernway_orm_sql::{Param, SqlDb, SqlTx};
use kernway_orm_sqlite::{SqliteConfig, SqliteConnect};
use kernway_server::{KernwayApp, Request, RequestScope};
use rt_core::Shutdown;
use kernway_sync::{Ingested, OpMeta, SyncError, SyncLog, WireOp};
use serde::{Deserialize, Serialize};

const TOKEN: &str = "s3cret";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct TicketPaid {
    ticket: i64,
    cents: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct PriceSet {
    service: String,
    cents: i64,
}

fn run<F: std::future::Future<Output = ()>>(f: F) {
    rt_core::Executor::new().unwrap().block_on(f).unwrap();
}

struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Self {
        let d = std::env::temp_dir().join(format!("kw-sync-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        Self(d)
    }

    fn config(&self, db: &str) -> SqliteConfig {
        SqliteConfig::file(self.0.join(db)).busy_timeout(Duration::from_secs(5))
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The same registrations on every node: how a node applies the others' ops.
fn log(config: SqliteConfig, node: &str) -> SyncLog<SqliteConnect> {
    SyncLog::new(move || SqliteConnect(config.clone()), node)
        .token(TOKEN)
        .op("ticket-paid", |op: TicketPaid, tx: SqlTx<SqliteConnect>, _meta: OpMeta| async move {
            tx.execute_with("INSERT INTO tickets (id, cents) VALUES (?, ?)", &[Param::from(op.ticket), Param::from(op.cents)])
                .await
                .map(drop)
                .map_err(|e| e.to_string())
        })
        .op("price-set", |op: PriceSet, tx: SqlTx<SqliteConnect>, _meta: OpMeta| async move {
            tx.execute_with("INSERT INTO prices (service, cents) VALUES (?, ?)", &[Param::from(op.service.as_str()), Param::from(op.cents)])
                .await
                .map(drop)
                .map_err(|e| e.to_string())
        })
}

async fn schema(config: &SqliteConfig) -> SqlDb<SqliteConnect> {
    let db = SqlDb::open(SqliteConnect(config.clone()), 2).await.unwrap();
    db.execute("CREATE TABLE IF NOT EXISTS tickets (id INTEGER PRIMARY KEY, cents INTEGER NOT NULL)").await.unwrap();
    db.execute("CREATE TABLE IF NOT EXISTS prices (service TEXT PRIMARY KEY, cents INTEGER NOT NULL)").await.unwrap();
    db
}

async fn count(db: &SqlDb<SqliteConnect>, sql: &str) -> i64 {
    db.query_scalar(sql, &[]).await.unwrap().as_i64().unwrap()
}

/// A hub serving `log` on a free port; stopped when dropped.
struct Hub {
    url: String,
    stop: Shutdown,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Hub {
    fn start(hub: SyncLog<SqliteConnect>) -> Self {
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

/// Pay `ticket` on `node`: the local change and its op in one transaction.
async fn pay(db: &SqlDb<SqliteConnect>, node: &SyncLog<SqliteConnect>, ticket: i64, cents: i64, commit: bool) -> Result<(), OrmError> {
    let node = node.clone();
    db.transaction(move |tx| {
        Box::pin(async move {
            tx.execute_with("INSERT INTO tickets (id, cents) VALUES (?, ?)", &[Param::from(ticket), Param::from(cents)]).await?;
            node.record(&tx, "shop-17", &TicketPaid { ticket, cents }).await?;
            if commit { Ok(()) } else { Err(OrmError::Query("card declined".into())) }
        })
    })
    .await
}

#[test]
fn edge_ops_reach_the_hub_once_and_hub_ops_come_down() {
    let dir = Dir::new("both-ways");
    let (hub_cfg, edge_cfg) = (dir.config("hub.db"), dir.config("edge.db"));
    let hub_log = log(hub_cfg.clone(), "cloud");
    let edge_log = log(edge_cfg.clone(), "shop-17-edge");
    run(async {
        let (hub_db, edge_db) = (schema(&hub_cfg).await, schema(&edge_cfg).await);
        hub_log.ensure_tables().await.unwrap();
        edge_log.ensure_tables().await.unwrap();
        let hub = Hub::start(hub_log.clone());
        let peer = edge_log.peer(&hub.url, &["shop-17"]);

        pay(&edge_db, &edge_log, 1, 4500, true).await.unwrap();
        assert!(pay(&edge_db, &edge_log, 2, 999, false).await.is_err());
        pay(&edge_db, &edge_log, 3, 3000, true).await.unwrap();

        // The hub sets a price (its own op, its own seq).
        let h = hub_log.clone();
        hub_db
            .transaction(move |tx| {
                Box::pin(async move {
                    tx.execute_with("INSERT INTO prices (service, cents) VALUES ('gel', 3500)", &[]).await?;
                    h.record(&tx, "shop-17", &PriceSet { service: "gel".into(), cents: 3500 }).await?;
                    Ok(())
                })
            })
            .await
            .unwrap();

        let round = peer.sync_once().await.unwrap();
        assert_eq!((round.pushed, round.pulled), (2, 1));
        assert_eq!(count(&hub_db, "SELECT COUNT(*) FROM tickets").await, 2, "the rolled-back payment never left the edge");
        assert_eq!(count(&hub_db, "SELECT SUM(cents) FROM tickets").await, 7500);
        assert_eq!(count(&edge_db, "SELECT cents FROM prices WHERE service = 'gel'").await, 3500);

        let again = peer.sync_once().await.unwrap();
        assert_eq!((again.pushed, again.pulled), (0, 0), "nothing twice");
        assert_eq!(count(&hub_db, "SELECT COUNT(*) FROM tickets").await, 2);
        assert_eq!(edge_log.applied().await.unwrap()["shop-17-edge"], 2, "gapless: the rolled-back op took no number");
        assert_eq!(hub_log.applied().await.unwrap()["shop-17-edge"], 2);
    });
}

#[test]
fn a_take_over_fences_the_edge_and_late_ops_follow_the_policy() {
    let dir = Dir::new("fence");
    let (hub_cfg, edge_cfg) = (dir.config("hub.db"), dir.config("edge.db"));
    let rejected = Arc::new(std::sync::Mutex::new(Vec::new()));
    let r = Arc::clone(&rejected);
    // This hub keeps late payments aside instead of applying them.
    let hub_log = log(hub_cfg.clone(), "cloud").on_late(move |meta| {
        r.lock().unwrap().push(meta.seq);
        false
    });
    let edge_log = log(edge_cfg.clone(), "shop-17-edge");
    run(async {
        let (hub_db, edge_db) = (schema(&hub_cfg).await, schema(&edge_cfg).await);
        hub_log.ensure_tables().await.unwrap();
        edge_log.ensure_tables().await.unwrap();
        let hub = Hub::start(hub_log.clone());
        let peer = edge_log.peer(&hub.url, &["shop-17"]);

        pay(&edge_db, &edge_log, 1, 100, true).await.unwrap();
        peer.sync_once().await.unwrap();

        // The edge goes dark; the hub takes the shop over. The edge, unaware,
        // keeps selling.
        let w = hub_log.take_over("shop-17").await.unwrap();
        assert_eq!((w.epoch, w.writer.as_str()), (1, "cloud"));
        pay(&edge_db, &edge_log, 2, 200, true).await.unwrap();

        // Back online: the late op is kept aside, and the edge learns it is fenced.
        peer.sync_once().await.unwrap();
        assert_eq!(*rejected.lock().unwrap(), vec![2]);
        assert_eq!(count(&hub_db, "SELECT COUNT(*) FROM tickets").await, 1, "the late payment was not applied");
        assert_eq!(count(&hub_db, "SELECT COUNT(*) FROM kernway_sync_ops WHERE rejected = 1").await, 1, "but it is kept");
        assert_eq!(edge_log.writer("shop-17").await.unwrap().unwrap().writer, "cloud");
        match pay(&edge_db, &edge_log, 3, 300, true).await {
            Err(e) => assert!(e.to_string().contains("written by cloud"), "{e}"),
            Ok(()) => panic!("a fenced edge must not write"),
        }

        // The hub hands the shop back; the edge writes again under the new epoch.
        hub_log.assign_writer("shop-17", "shop-17-edge").await.unwrap();
        peer.sync_once().await.unwrap();
        pay(&edge_db, &edge_log, 4, 400, true).await.unwrap();
        peer.sync_once().await.unwrap();
        assert_eq!(count(&hub_db, "SELECT COUNT(*) FROM tickets WHERE id = 4").await, 1);
    });
}

#[test]
fn the_hub_refuses_wrong_credentials_foreign_scopes_and_forged_origins() {
    let dir = Dir::new("auth");
    let (hub_cfg, edge_cfg) = (dir.config("hub.db"), dir.config("edge.db"));
    // Each edge may touch only its own shop.
    let hub_log = log(hub_cfg.clone(), "cloud").authorize(|_req, node, scope| node.strip_suffix("-edge") == Some(scope));
    let edge_log = log(edge_cfg.clone(), "shop-17-edge");
    run(async {
        let edge_db = schema(&edge_cfg).await;
        schema(&hub_cfg).await;
        hub_log.ensure_tables().await.unwrap();
        edge_log.ensure_tables().await.unwrap();
        let hub = Hub::start(hub_log.clone());

        pay(&edge_db, &edge_log, 1, 100, true).await.unwrap();
        let wrong = edge_log.peer(&hub.url, &["shop-17"]).token("guess");
        assert!(wrong.sync_once().await.unwrap_err().contains("403"));
        assert!(hub_log.applied().await.unwrap().get("shop-17-edge").copied().unwrap_or(0) == 0, "nothing taken with a wrong token");
        // Its own shop's ops go up; asking for another shop's is refused.
        let nosy = edge_log.peer(&hub.url, &["shop-17", "shop-18"]);
        let err = nosy.sync_once().await.unwrap_err();
        assert!(err.contains("403"), "{err}");
        assert_eq!(hub_log.applied().await.unwrap()["shop-17-edge"], 1);
        assert_eq!(edge_log.peer(&hub.url, &["shop-17"]).sync_once().await.unwrap().pushed, 0, "already there");

        // A node may not push ops under another origin's name.
        let forged = serde_json::json!({ "from": "shop-17-edge", "ops": [{
            "origin": "shop-18-edge", "seq": 1, "scope": "shop-17", "epoch": 0,
            "kind": "ticket-paid", "payload": "{\"ticket\":9,\"cents\":1}", "at": 0 }] });
        let url = kernway_http_client::Url::parse(&format!("{}/push", hub.url)).unwrap();
        let req = kernway_http_client::Request::new(kernway_http_client::Method::Post, url)
            .bearer_auth(TOKEN)
            .body("application/json", forged.to_string());
        assert_eq!(kernway_http_client::HttpClient::new().send(req).await.unwrap().status, 403);
    });
}

#[test]
fn ingest_applies_each_origin_in_order_and_once() {
    let dir = Dir::new("order");
    let cfg = dir.config("hub.db");
    let hub_log = log(cfg.clone(), "cloud");
    run(async {
        let db = schema(&cfg).await;
        hub_log.ensure_tables().await.unwrap();
        let op = |seq: i64| WireOp {
            origin: "shop-9-edge".into(),
            seq,
            scope: "shop-9".into(),
            epoch: 0,
            kind: "ticket-paid".into(),
            payload: serde_json::to_string(&TicketPaid { ticket: seq, cents: 10 }).unwrap(),
            at: 0,
        };
        assert_eq!(hub_log.ingest(&op(2)).await.unwrap(), Ingested::Gap { expected: 1 });
        assert_eq!(hub_log.ingest(&op(1)).await.unwrap(), Ingested::Applied);
        assert_eq!(hub_log.ingest(&op(1)).await.unwrap(), Ingested::Duplicate);
        assert_eq!(hub_log.ingest(&op(2)).await.unwrap(), Ingested::Applied);
        assert_eq!(count(&db, "SELECT COUNT(*) FROM tickets").await, 2);

        // An op whose applier fails leaves nothing behind: not applied, not held.
        let mut bad = op(3);
        bad.payload = serde_json::to_string(&TicketPaid { ticket: 1, cents: 10 }).unwrap(); // duplicate key
        assert!(matches!(hub_log.ingest(&bad).await, Err(SyncError::Orm(_))));
        assert_eq!(hub_log.applied().await.unwrap()["shop-9-edge"], 2);
        assert_eq!(hub_log.ingest(&op(3)).await.unwrap(), Ingested::Applied, "the corrected op goes through");

        let mut unknown = op(4);
        unknown.kind = "from-a-newer-build".into();
        assert!(matches!(hub_log.ingest(&unknown).await, Err(SyncError::Usage(_))));
    });
}

#[test]
fn a_running_peer_ships_a_new_op_at_once() {
    let dir = Dir::new("run");
    let (hub_cfg, edge_cfg) = (dir.config("hub.db"), dir.config("edge.db"));
    let hub_log = log(hub_cfg.clone(), "cloud");
    let edge_log = log(edge_cfg.clone(), "shop-17-edge");
    run(async {
        let (hub_db, edge_db) = (schema(&hub_cfg).await, schema(&edge_cfg).await);
        hub_log.ensure_tables().await.unwrap();
        edge_log.ensure_tables().await.unwrap();
        let hub = Hub::start(hub_log.clone());
        // A long period: only the kick from `record` can make it this fast.
        let peer = edge_log.peer(&hub.url, &["shop-17"]).every(Duration::from_secs(30));
        let stop = Shutdown::new();
        rt_core::spawn(peer.run(stop.clone()));
        rt_core::sleep(Duration::from_millis(100)).await;

        pay(&edge_db, &edge_log, 1, 4500, true).await.unwrap();
        let started = std::time::Instant::now();
        while count(&hub_db, "SELECT COUNT(*) FROM tickets").await == 0 {
            assert!(started.elapsed() < Duration::from_secs(5), "the op did not reach the hub");
            rt_core::sleep(Duration::from_millis(10)).await;
        }
        assert!(started.elapsed() < Duration::from_secs(2), "shipped on the kick, took {:?}", started.elapsed());
        stop.trigger();
    });
}

#[test]
fn prune_drops_only_what_every_node_that_needs_it_holds() {
    let dir = Dir::new("prune");
    let (hub_cfg, a_cfg, b_cfg, c_cfg) = (dir.config("hub.db"), dir.config("a.db"), dir.config("b.db"), dir.config("c.db"));
    let hub_log = log(hub_cfg.clone(), "cloud");
    let a_log = log(a_cfg.clone(), "shop-17-a");
    let b_log = log(b_cfg.clone(), "shop-17-b");
    let c_log = log(c_cfg.clone(), "shop-17-c");
    let ops = "SELECT COUNT(*) FROM kernway_sync_ops";
    let settle = || std::thread::sleep(Duration::from_millis(5));
    run(async {
        let hub_db = schema(&hub_cfg).await;
        let (a_db, b_db) = (schema(&a_cfg).await, schema(&b_cfg).await);
        schema(&c_cfg).await;
        for l in [&hub_log, &a_log, &b_log, &c_log] {
            l.ensure_tables().await.unwrap();
        }
        let hub = Hub::start(hub_log.clone());
        let (a, b, c) = (a_log.peer(&hub.url, &["shop-17"]), b_log.peer(&hub.url, &["shop-17"]), c_log.peer(&hub.url, &["shop-17"]));

        // b pulls once (holding nothing of a's yet), then a writes and ships.
        b.sync_once().await.unwrap();
        pay(&a_db, &a_log, 1, 4500, true).await.unwrap();
        pay(&a_db, &a_log, 2, 3000, true).await.unwrap();
        assert_eq!(a_log.prune(Duration::ZERO).await.unwrap(), 0, "not acknowledged by the hub yet");
        a.sync_once().await.unwrap();
        settle();

        assert_eq!(hub_log.prune(Duration::from_secs(3600)).await.unwrap(), 0, "younger than keep");
        assert_eq!(hub_log.prune(Duration::ZERO).await.unwrap(), 0, "b has not pulled them");
        assert_eq!(a_log.prune(Duration::ZERO).await.unwrap(), 2, "the hub holds a's own ops");
        assert_eq!(count(&a_db, ops).await, 0);

        // b pulls them; its next pull tells the hub it holds them.
        assert_eq!(b.sync_once().await.unwrap().pulled, 2);
        assert_eq!(count(&b_db, "SELECT COUNT(*) FROM tickets").await, 2);
        b.sync_once().await.unwrap();
        settle();
        assert_eq!(hub_log.prune(Duration::ZERO).await.unwrap(), 2, "every puller of shop-17 holds them");
        assert_eq!(count(&hub_db, ops).await, 0);
        assert_eq!(b_log.prune(Duration::ZERO).await.unwrap(), 2, "nobody pulls from b");

        // c joins and never catches up: it holds the next op back until forgotten.
        c.sync_once().await.unwrap();
        pay(&a_db, &a_log, 3, 100, true).await.unwrap();
        a.sync_once().await.unwrap();
        b.sync_once().await.unwrap();
        b.sync_once().await.unwrap();
        settle();
        assert_eq!(hub_log.prune(Duration::ZERO).await.unwrap(), 0, "c has not pulled it");
        hub_log.forget_puller("shop-17-c").await.unwrap();
        assert_eq!(hub_log.prune(Duration::ZERO).await.unwrap(), 1);

        // Pruning loses no order: the next op still goes through, once.
        pay(&a_db, &a_log, 4, 200, true).await.unwrap();
        a.sync_once().await.unwrap();
        assert_eq!(b.sync_once().await.unwrap().pulled, 1);
        assert_eq!(count(&b_db, "SELECT COUNT(*) FROM tickets").await, 4);
        assert_eq!(count(&hub_db, "SELECT COUNT(*) FROM tickets").await, 4);
    });
}

#[test]
fn metrics_show_the_backlog_rounds_and_lag() {
    let dir = Dir::new("metrics");
    let (hub_cfg, edge_cfg) = (dir.config("hub.db"), dir.config("edge.db"));
    let (hub_reg, edge_reg) = (kernway_metrics::Registry::new(), kernway_metrics::Registry::new());
    let hub_log = log(hub_cfg.clone(), "cloud").metrics(&hub_reg);
    let edge_log = log(edge_cfg.clone(), "shop-17-edge").metrics(&edge_reg);
    run(async {
        schema(&hub_cfg).await;
        let edge_db = schema(&edge_cfg).await;
        hub_log.ensure_tables().await.unwrap();
        edge_log.ensure_tables().await.unwrap();
        pay(&edge_db, &edge_log, 1, 4500, true).await.unwrap();
        pay(&edge_db, &edge_log, 2, 3000, true).await.unwrap();

        // The hub is down: the round fails, the two ops wait.
        let gone = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let offline = edge_log.peer(&format!("http://127.0.0.1:{gone}/_sync"), &["shop-17"]);
        assert!(offline.sync_once().await.is_err());
        let text = kernway_metrics::exposition(&edge_reg);
        let at = |peer: &str, rest: &str| format!("{{peer=\"{peer}\"{rest}}}");
        let down = format!("http://127.0.0.1:{gone}/_sync");
        assert!(text.contains(&format!("kernway_sync_unacked{} 2\n", at(&down, ""))), "{text}");
        assert!(text.contains(&format!("kernway_sync_rounds_total{} 1\n", at(&down, ",result=\"error\""))), "{text}");

        let hub = Hub::start(hub_log.clone());
        edge_log.peer(&hub.url, &["shop-17"]).sync_once().await.unwrap();
        let text = kernway_metrics::exposition(&edge_reg);
        assert!(text.contains(&format!("kernway_sync_unacked{} 0\n", at(&hub.url, ""))), "{text}");
        assert!(text.contains(&format!("kernway_sync_ops_total{} 2\n", at(&hub.url, ",direction=\"pushed\""))), "{text}");
        assert!(text.contains(&format!("kernway_sync_rounds_total{} 1\n", at(&hub.url, ",result=\"ok\""))), "{text}");
        let hub_text = kernway_metrics::exposition(&hub_reg);
        let line = hub_text.lines().find(|l| l.starts_with("kernway_sync_applied_timestamp_seconds{origin=\"shop-17-edge\"}")).expect("the edge's lag");
        let secs: i64 = line.rsplit(' ').next().unwrap().parse().unwrap();
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs() as i64;
        assert!((now - secs).abs() <= 5, "written just now: {line}");
    });
}

#[test]
fn the_dev_panel_shows_writers_cursors_and_pullers() {
    let dir = Dir::new("panel");
    let (hub_cfg, edge_cfg) = (dir.config("hub.db"), dir.config("edge.db"));
    let hub_log = log(hub_cfg.clone(), "cloud");
    let edge_log = log(edge_cfg.clone(), "shop-17-edge");
    run(async {
        schema(&hub_cfg).await;
        let edge_db = schema(&edge_cfg).await;
        hub_log.ensure_tables().await.unwrap();
        edge_log.ensure_tables().await.unwrap();
        let hub = Hub::start(hub_log.clone());
        pay(&edge_db, &edge_log, 1, 4500, true).await.unwrap();
        hub_log.take_over("shop-17").await.unwrap();
        let peer = edge_log.peer(&hub.url, &["shop-17"]);
        peer.sync_once().await.unwrap();
        peer.sync_once().await.unwrap();

        let page = hub_log.dev_panel()(kernway_core::request::Request::new("GET", "/__kernway/sync")).await;
        let html = String::from_utf8(page.body_bytes().to_vec()).unwrap();
        assert!(html.contains("<h1>Edge sync · cloud</h1>"), "{html}");
        assert!(html.contains("<td>shop-17</td><td>1</td><td>cloud</td>"), "the writer: {html}");
        assert!(html.contains("<td>shop-17-edge</td><td>1</td>"), "held from the edge: {html}");
        assert!(html.contains("<td>shop-17-edge</td><td>[&quot;shop-17&quot;]</td>"), "the puller: {html}");
    });
}
