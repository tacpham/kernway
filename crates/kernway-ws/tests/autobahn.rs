//! The Autobahn|Testsuite (<https://github.com/crossbario/autobahn-testsuite>),
//! the reference conformance suite for RFC 6455, against kernway-ws: a real
//! `KernwayApp` echo server, the suite's `fuzzingclient` (in Docker) running
//! every case at it, and each case's verdict read from the suite's report.
//!
//! Needs `KERNWAY_AUTOBAHN_IMAGE` (the testsuite image, pinned by digest) and
//! Docker; without it the test says so and does nothing. The HTML report is
//! kept in `KERNWAY_AUTOBAHN_REPORTS` (default: a directory under the target
//! dir).
//!
//! Verdicts are the suite's own: OK, NON-STRICT and INFORMATIONAL pass;
//! FAILED, WRONG CODE and UNCLEAN fail, and so does UNIMPLEMENTED (an
//! optional feature, here permessage-deflate, that was not negotiated) — as
//! does a run that reports fewer cases than the pinned image has.
//! `KERNWAY_AUTOBAHN_CASES` (comma-separated ids or patterns such as
//! `12.2.*`) runs only those cases.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::Command;

use di_core::RequestScope;
use kernway_core::request::Request;
use kernway_server::KernwayApp;
use kernway_ws::{DeflateConfig, Message, WebSocket, WsConfig};

/// The echo the suite expects: every message straight back, as it came.
async fn echo(mut ws: WebSocket) {
    let tx = ws.sender();
    while let Some(m) = ws.recv().await {
        let sent = match m {
            Message::Text(t) => tx.send_text(&t),
            Message::Binary(b) => tx.send_binary(&b),
        };
        if sent.is_err() {
            break;
        }
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

/// Cases of the pinned image (sections 1-13). A run that reports fewer did
/// not finish — wstest stopped or the server dropped out — and fails.
const CASES: usize = 517;

/// A case passes on these behaviors (the suite's legend).
fn passes(behavior: &str) -> bool {
    matches!(behavior, "OK" | "NON-STRICT" | "INFORMATIONAL")
}

#[test]
fn autobahn_fuzzingclient() {
    let Ok(image) = std::env::var("KERNWAY_AUTOBAHN_IMAGE") else {
        return eprintln!("skip: KERNWAY_AUTOBAHN_IMAGE not set");
    };
    let reports = std::env::var("KERNWAY_AUTOBAHN_REPORTS").map(PathBuf::from).unwrap_or_else(|_| {
        PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("autobahn")
    });
    let _ = std::fs::remove_dir_all(&reports);
    std::fs::create_dir_all(&reports).unwrap();

    // The suite's cases 9.* send messages and frames up to 16 MiB.
    let config = WsConfig {
        max_message: 64 << 20,
        max_frame: 64 << 20,
        send_queue: 1 << 16,
        // Sections 12 and 13: permessage-deflate (RFC 7692).
        deflate: Some(DeflateConfig::default()),
        ..WsConfig::default()
    };
    let port = free_port();
    // Linux: the container shares the host's network. Docker Desktop (macOS,
    // Windows): it reaches the host as host.docker.internal.
    let linux = cfg!(target_os = "linux");
    let bind = if linux { "127.0.0.1" } else { "0.0.0.0" };
    let host = if linux { "127.0.0.1" } else { "host.docker.internal" };
    let app = KernwayApp::builder()
        .bind(&format!("{bind}:{port}"))
        .workers(2)
        .get("/echo", move |req: Request, _s: &RequestScope| {
            let r = kernway_ws::upgrade(&req, config.clone(), echo);
            async move { r }
        })
        .build();
    let stop = app.shutdown_handle();
    let server = std::thread::spawn(move || app.run_until_shutdown());

    // `KERNWAY_AUTOBAHN_CASES`: comma-separated case ids or patterns (`12.2.*`) to run only those.
    let only = std::env::var("KERNWAY_AUTOBAHN_CASES").ok();
    // The full suite runs as several wstest processes — sections 1–11, then
    // each subsection of the compression sections 12 and 13 on its own — each
    // case exactly as in one run: wstest (pypy) keeps every case's traffic
    // until the end, and one process for all of section 12 still reached the
    // runner's memory limit on CI (15 GB, OOM-killed with exit 137, in 12.3)
    // while the server stayed under 10 MB.
    let groups: Vec<Vec<String>> = match &only {
        Some(c) => vec![c.split(',').map(str::to_string).collect()],
        None => std::iter::once((1..=11).map(|n| format!("{n}.*")).collect())
            .chain((1..=5).map(|n| vec![format!("12.{n}.*")]))
            .chain((1..=7).map(|n| vec![format!("13.{n}.*")]))
            .collect(),
    };
    let mut status = Ok(());
    let mut cases = serde_json::Map::new();
    for (n, group) in groups.iter().enumerate() {
        let dir = reports.join(format!("part{}", n + 1));
        std::fs::create_dir_all(&dir).unwrap();
        let spec = serde_json::json!({
            "outdir": "/reports",
            "servers": [{"agent": "kernway-ws", "url": format!("ws://{host}:{port}/echo")}],
            "cases": group,
            "exclude-cases": [],
            "exclude-agent-cases": {},
        });
        std::fs::write(dir.join("fuzzingclient.json"), spec.to_string()).unwrap();
        let mut docker = Command::new("docker");
        // Unbuffered: pypy otherwise holds wstest's progress lines back, and
        // a killed wstest takes the last ones with it.
        docker.args(["run", "--rm", "-e", "PYTHONUNBUFFERED=1", "--name", &format!("kw-autobahn-{}", n + 1), "-v"]).arg(format!("{}:/reports", dir.display()));
        if linux {
            docker.args(["--network", "host"]);
        }
        docker.args([image.as_str(), "wstest", "-m", "fuzzingclient", "-s", "/reports/fuzzingclient.json"]);
        let s = docker.status().expect("docker");
        if !s.success() {
            status = Err(format!("wstest ({}) exited with {s}", group.join(",")));
            break;
        }
        let index: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(dir.join("index.json")).expect("index.json")).unwrap();
        cases.extend(index["kernway-ws"].as_object().expect("the agent's cases").clone());
    }
    stop.trigger();
    server.join().unwrap().unwrap();
    if let Err(e) = status {
        panic!("{e}");
    }
    let cases = &cases;

    // Per behavior, and per top-level section, how many cases.
    let mut by_behavior: BTreeMap<String, usize> = BTreeMap::new();
    let mut unimplemented: BTreeMap<String, usize> = BTreeMap::new();
    let mut failed = Vec::new();
    for (id, case) in cases {
        let behavior = case["behavior"].as_str().unwrap_or("?");
        let close = case["behaviorClose"].as_str().unwrap_or("?");
        *by_behavior.entry(behavior.to_string()).or_default() += 1;
        let section = id.split('.').next().unwrap_or(id).to_string();
        if behavior == "UNIMPLEMENTED" {
            *unimplemented.entry(section).or_default() += 1;
        } else if !passes(behavior) || !passes(close) {
            failed.push(format!("{id}: {behavior} (close: {close}, code {})", case["remoteCloseCode"]));
        }
    }
    let mut order: Vec<&String> = cases.keys().collect();
    order.sort_by_key(|id| id.split('.').map(|p| p.parse::<u32>().unwrap_or(0)).collect::<Vec<_>>());
    let summary: Vec<String> = by_behavior.iter().map(|(b, n)| format!("{n} {b}")).collect();
    println!(
        "autobahn/kernway-ws: TOTAL {} cases ({} … {}) — {}; {} failed",
        cases.len(),
        order.first().map_or("", |s| s.as_str()),
        order.last().map_or("", |s| s.as_str()),
        summary.join(", "),
        failed.len()
    );
    for (section, n) in &unimplemented {
        println!("  UNIMPLEMENTED section {section}: {n} cases");
    }
    for f in &failed {
        println!("  FAIL {f}");
    }
    for n in 1..=groups.len() {
        println!("  report: {}", reports.join(format!("part{n}/index.html")).display());
    }
    if only.is_none() {
        assert_eq!(cases.len(), CASES, "the suite reported {} of its {CASES} cases", cases.len());
    }
    assert!(unimplemented.is_empty(), "cases left unimplemented: {unimplemented:?}");
    assert!(failed.is_empty(), "{} Autobahn cases failed", failed.len());
}
