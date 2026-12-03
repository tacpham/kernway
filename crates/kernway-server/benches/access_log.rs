#![allow(missing_docs)] // a benchmark binary, not public API
//! The access log's cost per request: one request through the real connection
//! loop (in memory, no socket), with the log off, in the combined format, and
//! in JSON. The difference is what turning the log on costs a request.

use criterion::{criterion_group, criterion_main, Criterion};
use kernway_core::{error::StatusCode, request::Request, response::Response};
use kernway_server::testing::TestClient;
use kernway_server::{AccessFormat, AccessLog, KernwayApp, RequestScope};

fn client(log: Option<AccessLog>) -> TestClient {
    let mut b = KernwayApp::builder()
        .get("/plaintext", |_r: Request, _s: &RequestScope| async { Response::new(StatusCode::OK).body(b"Hello, World!".to_vec()) });
    if let Some(log) = log {
        b = b.access_log(log);
    }
    TestClient::new(b.build())
}

fn bench(c: &mut Criterion) {
    let mut group = c.benchmark_group("access_log");
    for (name, log) in [
        ("off", None),
        ("combined", Some(AccessLog::to(std::io::sink()))),
        ("json", Some(AccessLog::to(std::io::sink()).format(AccessFormat::Json))),
    ] {
        let client = client(log);
        group.bench_function(name, |b| {
            b.iter(|| {
                client
                    .get("/plaintext")
                    .header("user-agent", "Mozilla/5.0 (X11; Linux x86_64) bench/1.0")
                    .header("x-request-id", "0123456789abcdef")
                    .send()
            });
        });
    }
    group.finish();
}

criterion_group!(benches, bench);
criterion_main!(benches);
