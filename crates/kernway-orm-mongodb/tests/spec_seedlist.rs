//! The Initial DNS Seedlist Discovery spec's tests (replica-set, sharded,
//! load-balanced): real SRV / TXT lookups of MongoDB's public test records
//! under `test.build.10gen.cc`, through the system's resolver. Each test's
//! `error`, `seeds` / `numSeeds`, `options` and `parsed_options` are checked.
//! Its `hosts` / `numHosts` / `ping` part needs a TLS deployment on
//! localhost:27017–27019 (the spec's test setup), which the test environment
//! does not run: those parts are counted as not runnable here, never as
//! passed. Spec data: `tests/support/specs-fetch.sh` (`KERNWAY_MONGO_SPECS`).

mod common;
use kernway_orm_mongodb::{Address, ClientOptions};
use serde_json::Value;

/// Every JSON test of the three directories at the pinned spec commit.
const FILES: usize = 66;

fn check(t: &Value) -> Result<(), String> {
    let uri = t["uri"].as_str().ok_or("uri")?;
    let want_error = t["error"].as_bool() == Some(true);
    let outcome = rt_core::Executor::new().unwrap().block_on(async {
        let mut o = ClientOptions::parse(uri)?;
        o.resolve_srv().await?;
        Ok::<_, kernway_orm_mongodb::Error>(o)
    }).unwrap();
    let o = match (outcome, want_error) {
        (Err(_), true) => return Ok(()),
        (Ok(_), true) => return Err("expected an error, got none".into()),
        (Err(e), false) => return Err(format!("unexpected error: {e}")),
        (Ok(o), false) => o,
    };
    let seeds: Vec<String> = o.hosts.iter().map(|h| match h { Address::Tcp(h, p) => format!("{h}:{p}"), other => format!("{other:?}") }).collect();
    if let Some(want) = t["seeds"].as_array() {
        let mut want: Vec<String> = want.iter().filter_map(Value::as_str).map(str::to_ascii_lowercase).collect();
        let mut got = seeds.clone();
        want.sort();
        got.sort();
        if want != got {
            return Err(format!("seeds {got:?}, expected {want:?}"));
        }
    }
    if let Some(n) = t["numSeeds"].as_i64() {
        if seeds.len() as i64 != n {
            return Err(format!("{} seeds, expected {n}", seeds.len()));
        }
    }
    for (k, v) in t["options"].as_object().into_iter().flatten() {
        let ok = match k.as_str() {
            "replicaSet" => o.replica_set.as_deref() == v.as_str(),
            "ssl" | "tls" => Some(o.tls.is_some()) == v.as_bool(),
            "authSource" => o.auth_source.as_deref() == v.as_str(),
            "loadBalanced" => Some(o.load_balanced) == v.as_bool(),
            "srvMaxHosts" => v.as_i64() == Some(o.srv_max_hosts as i64),
            "srvServiceName" => Some(o.srv_service_name.as_str()) == v.as_str(),
            "directConnection" => o.direct_connection == v.as_bool(),
            other => return Err(format!("option {other} not checked by this runner")),
        };
        if !ok {
            return Err(format!("option {k}: expected {v:?}"));
        }
    }
    for (k, v) in t["parsed_options"].as_object().into_iter().flatten() {
        let cred = o.credential.as_ref();
        let ok = match k.as_str() {
            "user" => cred.and_then(|c| c.username.as_deref()) == v.as_str(),
            "password" => cred.and_then(|c| c.password.as_deref()) == v.as_str(),
            "db" | "defaultDatabase" | "auth_database" => o.default_database.as_deref() == v.as_str(),
            other => return Err(format!("parsed option {other} not checked by this runner")),
        };
        if !ok {
            return Err(format!("parsed option {k}: expected {v:?}"));
        }
    }
    Ok(())
}

#[test]
fn initial_dns_seedlist_discovery() {
    let Some(root) = common::env("KERNWAY_MONGO_SPECS") else { return };
    let base = std::path::Path::new(&root).join("initial-dns-seedlist-discovery/tests");
    let mut files = Vec::new();
    for dir in ["replica-set", "sharded", "load-balanced"] {
        for e in std::fs::read_dir(base.join(dir)).expect("spec directory").flatten() {
            if e.path().extension().is_some_and(|x| x == "json") {
                files.push(e.path());
            }
        }
    }
    files.sort();
    let (mut passed, mut failed, mut hosts_not_runnable) = (0, Vec::new(), 0);
    for f in &files {
        let name = f.strip_prefix(&base).unwrap().display().to_string();
        let t: Value = serde_json::from_str(&std::fs::read_to_string(f).unwrap()).expect("JSON");
        match check(&t) {
            Ok(()) => passed += 1,
            Err(e) => failed.push(format!("{name}: {e}")),
        }
        if t.get("hosts").is_some() || t.get("numHosts").is_some() || t["ping"].as_bool() == Some(true) {
            hosts_not_runnable += 1;
        }
    }
    eprintln!(
        "initial-dns-seedlist-discovery: {} files — {passed} passed, {} failed; the hosts / ping part of {hosts_not_runnable} not runnable here (no TLS deployment on localhost:27017–27019)",
        files.len(),
        failed.len()
    );
    for f in &failed {
        eprintln!("  FAIL {f}");
    }
    assert_eq!(files.len(), FILES, "the spec directory is incomplete");
    assert!(failed.is_empty(), "{} failed", failed.len());
}
