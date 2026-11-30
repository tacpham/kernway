//! The AWS Signature Version 4 test suite — the request / canonical
//! request / string to sign / signature vectors AWS publishes with its
//! signer (`aws-c-auth`, tests/aws-signing-test-suite/v4, vendored with its
//! license in tests/support/sigv4-suite). Every case is signed both ways,
//! in the `Authorization` header and in the query string, and every
//! intermediate form must be byte-identical.

use kernway_s3::sigv4::{self, Credentials, SignRequest, Signer};
use std::path::{Path, PathBuf};

/// The number of cases in the vendored suite: a missing directory fails.
const CASES: usize = 38;

struct Request {
    method: String,
    path: String,
    query: Vec<(String, String)>,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            if let Ok(v) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8(out).expect("UTF-8 query")
}

/// `request.txt`: the request line, headers (a line starting with
/// whitespace continues the one before), a blank line, the body.
fn parse_request(text: &str) -> Request {
    let (head, body) = match text.split_once("\n\n") {
        Some((h, b)) => (h, b.as_bytes().to_vec()),
        None => (text.trim_end_matches('\n'), Vec::new()),
    };
    let mut lines = head.split('\n');
    let line = lines.next().unwrap();
    let method = line[..line.find(' ').unwrap()].to_string();
    let target = line[method.len() + 1..line.rfind(" HTTP/").unwrap()].to_string();
    let (path, query) = match target.split_once('?') {
        Some((p, q)) => (p.to_string(), q),
        None => (target.clone(), ""),
    };
    let query = query
        .split('&')
        .filter(|p| !p.is_empty())
        .map(|p| match p.split_once('=') {
            Some((k, v)) => (percent_decode(k), percent_decode(v)),
            None => (percent_decode(p), String::new()),
        })
        .collect();
    let mut headers: Vec<(String, String)> = Vec::new();
    for l in lines {
        if l.starts_with(' ') || l.starts_with('\t') {
            let last = headers.last_mut().expect("continuation after a header");
            last.1.push('\n');
            last.1.push_str(l);
        } else {
            let (k, v) = l.split_once(':').expect("header");
            headers.push((k.to_string(), v.to_string()));
        }
    }
    Request { method, path, query, headers, body }
}

fn read(dir: &Path, f: &str) -> String {
    std::fs::read_to_string(dir.join(f)).unwrap_or_else(|e| panic!("{}: {e}", dir.join(f).display()))
}

/// The parameters of a presigned request line, decoded and sorted (the
/// suite's order is not canonical, and it echoes the request's own
/// parameters unencoded).
fn query_of(line: &str) -> Vec<(String, String)> {
    let target = &line[line.find(' ').unwrap() + 1..line.rfind(" HTTP/").unwrap()];
    let mut q: Vec<(String, String)> = target
        .split_once('?')
        .map(|(_, q)| q.split('&').map(|p| p.split_once('=').map(|(k, v)| (percent_decode(k), percent_decode(v))).unwrap_or((percent_decode(p), String::new()))).collect())
        .unwrap_or_default();
    q.sort();
    q
}

fn check(problems: &mut Vec<String>, what: &str, got: &str, want: &str) {
    if got != want.trim_end_matches('\n') {
        problems.push(format!("{what}:\n--- want\n{want}\n--- got\n{got}"));
    }
}

fn run_case(dir: &Path) -> Result<(), String> {
    let ctx: serde_json::Value = serde_json::from_str(&read(dir, "context.json")).map_err(|e| e.to_string())?;
    let cred = &ctx["credentials"];
    let credentials = Credentials {
        access_key: cred["access_key_id"].as_str().unwrap().into(),
        secret_key: cred["secret_access_key"].as_str().unwrap().into(),
        session_token: cred["token"].as_str().map(str::to_string),
        region: ctx["region"].as_str().unwrap().into(),
    };
    let date: String = ctx["timestamp"].as_str().unwrap().chars().filter(|c| *c != '-' && *c != ':').collect();
    let mut signer = Signer::new(&credentials, ctx["service"].as_str().unwrap(), &date);
    signer.normalize_path = ctx["normalize"].as_bool().unwrap();
    signer.sign_session_token = !ctx["omit_session_token"].as_bool().unwrap_or(false);
    let sign_body = ctx["sign_body"].as_bool().unwrap();
    let expires = ctx["expiration_in_seconds"].as_u64().unwrap();
    let req = parse_request(&read(dir, "request.txt"));
    let payload = sigv4::sha256_hex(&req.body);

    let mut problems = Vec::new();

    // Header mode; a signed body is announced in x-amz-content-sha256.
    let mut headers = req.headers.clone();
    if sign_body {
        headers.push(("X-Amz-Content-Sha256".into(), payload.clone()));
    }
    let r = SignRequest { method: &req.method, path: &req.path, query: &req.query, headers: &headers, payload_hash: &payload };
    let s = signer.sign_headers(&r);
    check(&mut problems, "header canonical request", &s.canonical_request, &read(dir, "header-canonical-request.txt"));
    check(&mut problems, "header string to sign", &s.string_to_sign, &read(dir, "header-string-to-sign.txt"));
    check(&mut problems, "header signature", &s.signature, &read(dir, "header-signature.txt"));
    // The signed request: every header we add must be there, as written.
    let signed = read(dir, "header-signed-request.txt");
    for (k, v) in &s.add {
        let line = format!("{k}:{v}");
        if !signed.lines().any(|l| l == line) {
            problems.push(format!("signed request lacks `{line}`"));
        }
    }

    // Query mode.
    let r = SignRequest { method: &req.method, path: &req.path, query: &req.query, headers: &req.headers, payload_hash: &payload };
    let s = signer.presign(&r, expires);
    check(&mut problems, "query canonical request", &s.canonical_request, &read(dir, "query-canonical-request.txt"));
    check(&mut problems, "query string to sign", &s.string_to_sign, &read(dir, "query-string-to-sign.txt"));
    check(&mut problems, "query signature", &s.signature, &read(dir, "query-signature.txt"));
    let want_line = read(dir, "query-signed-request.txt");
    let want = query_of(want_line.lines().next().unwrap());
    let mut got: Vec<(String, String)> = req.query.iter().chain(s.add.iter()).cloned().collect();
    got.sort();
    if got != want {
        problems.push(format!("presigned query:\n--- want\n{want:?}\n--- got\n{got:?}"));
    }

    if problems.is_empty() {
        Ok(())
    } else {
        Err(problems.join("\n"))
    }
}

#[test]
fn the_aws_sigv4_test_suite_passes() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/support/sigv4-suite");
    let mut dirs: Vec<PathBuf> = std::fs::read_dir(&root).unwrap().map(|e| e.unwrap().path()).filter(|p| p.is_dir()).collect();
    dirs.sort();
    let mut failed = Vec::new();
    for d in &dirs {
        let name = d.file_name().unwrap().to_string_lossy().to_string();
        match run_case(d) {
            Ok(()) => println!("sigv4-suite: {name} ok"),
            Err(e) => {
                println!("sigv4-suite: {name} FAILED\n{e}");
                failed.push(name);
            }
        }
    }
    println!("sigv4-suite: TOTAL {} cases, {} passed, {} failed", dirs.len(), dirs.len() - failed.len(), failed.len());
    assert_eq!(dirs.len(), CASES, "the vendored suite is incomplete");
    assert!(failed.is_empty(), "failed: {failed:?}");
}
