//! Kernway server for the framework comparison — three routes, one per workload.
//!
//!   GET  /download   → stream a fixed file (Response::file, off the blocking pool)
//!   POST /upload     → ingest the body (spooled to disk) and 200
//!   POST /multipart  → parse the form, spool the file part to disk, 200
//!   POST /json       → deserialize an Order, reply with a Receipt as JSON
//!   GET  /plaintext  → a fixed 13-byte text body
//!
//! PORT and BENCH_FILE_MIB come from the environment so the orchestration controls them.

use std::path::PathBuf;

use di_core::RequestScope;
use kernway_core::error::StatusCode;
use kernway_core::request::Request;
use kernway_core::response::Response;
use framework_comparison::{Order, Receipt, HELLO};
use kernway_core::response::IntoResponse;
use kernway_server::{KernwayApp, Multipart, UploadFile};
use kernway_web::Json;

fn main() -> std::io::Result<()> {
    let port = std::env::var("PORT").unwrap_or_else(|_| "8080".into());
    let file_mib: usize = std::env::var("BENCH_FILE_MIB").ok().and_then(|s| s.parse().ok()).unwrap_or(8);

    // The file /download serves. Written once at startup.
    let download_path: PathBuf = std::env::temp_dir().join("kwbench-download.bin");
    std::fs::write(&download_path, vec![b'x'; file_mib * 1024 * 1024])?;
    let download_len = std::fs::metadata(&download_path)?.len();
    let dl_path = download_path.clone();

    println!("kernway listening on :{port}  (file {file_mib} MiB)");

    let mut builder = KernwayApp::builder();
    if let Ok(path) = std::env::var("KW_ACCESS_LOG") {
        // Diagnostics: KW_ACCESS_LOG=/path logs every request (status, bytes, µs).
        builder = builder.access_log(kernway_server::AccessLog::file(path)?);
    }
    if let Some((cert, key)) = framework_comparison::tls_paths() {
        builder = builder.tls_files(cert, key);
    }
    builder
        .bind(&format!("0.0.0.0:{port}"))
        // Small threshold so an upload streams to disk — the realistic large-body path.
        .max_inmemory_body(64 * 1024)
        // Experiments only: the default is what the comparison measures.
        .workers(std::env::var("KW_SHARDS").ok().and_then(|s| s.parse().ok()).unwrap_or_else(rt_core_default_shards))
        .file_chunk_size(std::env::var("KW_FILE_CHUNK").ok().and_then(|s| s.parse().ok()).unwrap_or(256 * 1024))
        .get("/download", move |_req: Request, _s: &RequestScope| {
            let path = dl_path.clone();
            async move { Response::new(StatusCode::OK).file(path, download_len) }
        })
        .post("/upload", |req: Request, _s: &RequestScope| async move {
            // The body was already spooled to disk by the connection task; the handle's
            // Drop removes the temp file. This mirrors "receive a file, write it, done".
            let n = UploadFile::from_request(&req).map(|u| u.len()).unwrap_or(req.body.len() as u64);
            Response::new(StatusCode::OK).body(format!("ok {n}").into_bytes())
        })
        .post("/multipart", |req: Request, _s: &RequestScope| async move {
            match Multipart::from_request(&req) {
                Ok(mut form) => {
                    let mut saved = 0u64;
                    while let Ok(Some(part)) = form.next().await {
                        if part.is_file() {
                            if let Ok(f) = part.file().await {
                                saved += f.len(); // f drops → temp file cleaned
                            }
                        }
                    }
                    Response::new(StatusCode::OK).body(format!("ok {saved}").into_bytes())
                }
                Err(e) => Response::new(StatusCode::BAD_REQUEST).body(e.to_string().into_bytes()),
            }
        })
        .post("/json", |req: Request, _s: &RequestScope| async move {
            match Json::<Order>::from_request(&req) {
                Ok(Json(order)) => Json(Receipt::for_order(order)).into_response(),
                Err(e) => Response::new(StatusCode::BAD_REQUEST).body(e.into_bytes()),
            }
        })
        .get("/plaintext", |_req: Request, _s: &RequestScope| async move {
            Response::new(StatusCode::OK)
                .content_type("text/plain; charset=utf-8")
                .body(HELLO.as_bytes().to_vec())
        })
        .build()
        .run()
}

/// One shard per CPU — what Kernway does when `KW_SHARDS` is not set.
fn rt_core_default_shards() -> usize {
    std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get)
}
