//! Static files: lookup off the shard, ETag / If-None-Match, Range,
//!  precompressed variants, and streaming the file to the connection.

use super::*;

/// Stream a file (or a byte range of it) to the socket, chunk by chunk. Each
/// open, seek, and read runs on the blocking pool via `spawn_blocking`; only the
/// socket write is on the shard. Memory is O(chunk), not O(file).
///
/// The head — with its `Content-Length` — is already on the wire, so a read
/// failure mid-stream cannot be signalled in band; the connection is simply
/// closed (returning `Ok`, since there is nothing more to do).
pub(super) async fn stream_file(
    stream: &mut AsyncTcpStream,
    path: std::path::PathBuf,
    range: Option<(u64, u64)>,
    len: u64,
    file_chunk: usize,
) -> std::io::Result<()> {
    use std::io::{Read, Seek, SeekFrom};

    let start = range.map_or(0, |(s, _)| s);
    let total = range.map_or(len, |(s, e)| e - s);

    // Open and seek on the blocking pool.
    let opened = rt_core::spawn_blocking(move || {
        let mut f = std::fs::File::open(&path)?;
        if start > 0 {
            f.seek(SeekFrom::Start(start))?;
        }
        std::io::Result::Ok(f)
    })
    .await;
    let mut file = match opened {
        Some(Ok(f)) => f,
        _ => return Ok(()), // open failed after the head went out — close
    };

    let mut remaining = total;
    while remaining > 0 {
        let want = remaining.min(file_chunk as u64) as usize;
        // Read one chunk on the blocking pool; move the file in and back out.
        let read = rt_core::spawn_blocking(move || {
            let mut buf = vec![0u8; want];
            let mut got = 0;
            while got < buf.len() {
                match file.read(&mut buf[got..])? {
                    0 => break, // EOF
                    n => got += n,
                }
            }
            buf.truncate(got);
            std::io::Result::Ok((buf, file))
        })
        .await;
        let (chunk, returned) = match read {
            Some(Ok(x)) => x,
            _ => return Ok(()),
        };
        if chunk.is_empty() {
            break; // EOF before the expected length — stop
        }
        file = returned;
        stream.write_all(&chunk).await?;
        remaining -= chunk.len() as u64;
    }
    Ok(())
}

/// What the blocking file lookup decided. Note it carries no file *contents* —
/// the file is named, not read; the connection task streams it (KEP-0002).
pub(super) enum StaticOutcome {
    /// The client's cached copy is current — send `304` with the validator, no body.
    NotModified {
        etag: String,
        /// Emit `Vary: Accept-Encoding` — set when the resource was negotiated.
        vary_encoding: bool,
    },
    /// Send the file with a `200`, streamed. `path`/`len` name it for the body.
    File {
        path: std::path::PathBuf,
        len: u64,
        etag: String,
        mime: &'static str,
        /// The `Content-Encoding` token when a precompressed variant is served
        /// (`"br"`/`"gzip"`); `None` for the identity file.
        encoding: Option<&'static str>,
        /// Emit `Vary: Accept-Encoding` — set when the resource was negotiated,
        /// even on the identity fallback, so a cache never serves a `.br` body
        /// to a client that cannot decode it.
        vary_encoding: bool,
    },
}

impl StaticOutcome {
    /// Build the response, tagging the file body with `cache_control` (the static
    /// root passes `"no-cache"`; a media handler passes a long `max-age`).
    fn into_response(self, cache_control: &str) -> Response {
        match self {
            StaticOutcome::NotModified {
                etag,
                vary_encoding,
            } => {
                let mut r = Response::new(StatusCode::NOT_MODIFIED);
                r.headers.insert("etag", &etag);
                r.headers.insert("cache-control", cache_control);
                if vary_encoding {
                    r.headers.insert("vary", "Accept-Encoding");
                }
                r
            }
            StaticOutcome::File {
                path,
                len,
                etag,
                mime,
                encoding,
                vary_encoding,
            } => {
                // `Body::File`: the response names the file; the connection task
                // streams it in bounded chunks off the blocking pool, so a large
                // download is never read whole into memory.
                let mut r = Response::new(StatusCode::OK)
                    .content_type(mime)
                    .file(path, len);
                r.headers.insert("etag", &etag);
                // Caller's policy: `no-cache` (revalidate each time) for the static
                // root; a long, immutable `max-age` for content-addressed media so
                // an edge/CDN absorbs repeats and the origin is hit once.
                r.headers.insert("cache-control", cache_control);
                // The extension-derived type is authoritative; stop the browser sniffing.
                r.headers.insert("x-content-type-options", "nosniff");
                // Advertise range support so clients (video players, resumers) ask.
                r.headers.insert("accept-ranges", "bytes");
                // A precompressed variant: the body is `.br`/`.gz` bytes, but the
                // Content-Type stayed the *original* type — the client decodes,
                // then interprets. `Content-Encoding` tells it how.
                if let Some(enc) = encoding {
                    r.headers.insert("content-encoding", enc);
                }
                if vary_encoding {
                    r.headers.insert("vary", "Accept-Encoding");
                }
                r
            }
        }
    }
}

/// Resolve, verify, and stat a static file — but do **not** read it. Runs on the
/// blocking pool. `None` means "not served here" — the caller falls through to
/// the router, which 404s.
///
/// The symlink re-check is here rather than in `kernway-static` because it needs
/// I/O: `resolve` guarantees *lexical* containment, but a file inside the root
/// can be a symlink pointing outside it, and only `canonicalize` sees that.
/// The canonical path and metadata of `path` if it is a regular file that really
/// lives under `root`. Symlinks and `.`/`..` are resolved for real and the result
/// must stay under the canonical root — a file that links outside the root fails
/// here, the defence lexical checks cannot provide. A missing file is a miss.
/// Shared by GET/HEAD (`load_static`) and OPTIONS, so both see the same files.
/// Returns `(canonical file, its metadata, canonical root)`.
pub(super) fn confined_file(
    root: &std::path::Path,
    path: &std::path::Path,
) -> Option<(std::path::PathBuf, std::fs::Metadata, std::path::PathBuf)> {
    let canon = std::fs::canonicalize(path).ok()?;
    let canon_root = std::fs::canonicalize(root).ok()?;
    if !canon.starts_with(&canon_root) {
        return None;
    }
    let meta = std::fs::metadata(&canon).ok()?;
    meta.is_file().then_some((canon, meta, canon_root))
}

pub(super) fn load_static(
    root: &std::path::Path,
    path: std::path::PathBuf,
    if_none_match: Option<&str>,
    accept_encoding: Option<&str>,
) -> Option<StaticOutcome> {
    let (canon, meta, canon_root) = confined_file(root, &path)?;

    // The Content-Type is always the *original* file's — a `.br` variant of
    // `app.js` is still JavaScript once decoded.
    let mime = mime_for(&path);

    // Content negotiation. Only attempted for a compressible type, and only when
    // the caller enabled precompression (so `accept_encoding` is `None` and this
    // whole block is skipped on the default path). `vary_encoding` is set for
    // every compressible resource once negotiation is in play — including the
    // identity fallback below — so a shared cache keys on `Accept-Encoding`.
    let vary_encoding = accept_encoding.is_some() && kernway_static::is_compressible(mime);

    // Default to the identity file; a matching variant replaces it.
    let mut served = canon.clone();
    let mut served_meta = meta;
    let mut encoding: Option<&'static str> = None;

    if vary_encoding {
        if let Some(ae) = accept_encoding {
            for enc in kernway_static::accepted_encodings(ae) {
                let variant = with_suffix(&canon, enc.extension());
                // The variant gets the same symlink re-check as the original: a
                // `.br` that links outside the root must not escape it either.
                let Ok(vc) = std::fs::canonicalize(&variant) else {
                    continue;
                };
                if !vc.starts_with(&canon_root) {
                    continue;
                }
                let Ok(vm) = std::fs::metadata(&vc) else {
                    continue;
                };
                if vm.is_file() {
                    served = vc;
                    served_meta = vm;
                    encoding = Some(enc.token());
                    break;
                }
            }
        }
    }

    // The validator comes from the file *actually served*, so `br`, `gz`, and the
    // identity each get a distinct ETag — a cache cannot confuse one for another.
    let mtime_nanos = served_meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let etag = kernway_static::etag(served_meta.len(), mtime_nanos);

    // Conditional request: if the client's validator still matches, answer 304
    // and stream nothing — the whole point of caching.
    if let Some(inm) = if_none_match {
        if kernway_static::etag_matches(inm, &etag) {
            return Some(StaticOutcome::NotModified {
                etag,
                vary_encoding,
            });
        }
    }

    Some(StaticOutcome::File {
        path: served,
        len: served_meta.len(),
        etag,
        mime,
        encoding,
        vary_encoding,
    })
}

/// Append a suffix to a path's filename: `/root/app.js` + `.br` → `/root/app.js.br`.
/// `PathBuf::set_extension`/`push` would replace or nest, not append, so this
/// works on the raw `OsString`.
pub(super) fn with_suffix(path: &std::path::Path, suffix: &str) -> std::path::PathBuf {
    let mut s = path.as_os_str().to_os_string();
    s.push(suffix);
    std::path::PathBuf::from(s)
}

/// Try to answer a request from the static file root.
///
/// Returns `Some` only for a GET the router does not claim, whose path resolves
/// to a readable file under the root. Everything else — no root, a non-GET
/// method, a route that owns the path, a rejected or escaping path, a missing
/// file — is `None`, and the caller falls through to the router.
///
/// All I/O (canonicalize, stat, read) runs on the blocking pool via
/// [`rt_core::spawn_blocking`], so it never stalls the shard ([KEP-0000 §4]).
/// Handles GET and HEAD (plus OPTIONS — see [`static_options`]), conditional
/// (`If-None-Match` → 304), and a single byte
/// `Range` (→ 206, or 416 if unsatisfiable). The HEAD/body distinction is the
/// caller's — [`write_response`] writes head-only for a HEAD.
///
/// [KEP-0000 §4]: https://github.com/tacpham/kernway/blob/main/docs/kep/0000-principles.md
pub(super) async fn try_static(
    static_files: Option<&StaticFiles>,
    router: &Router,
    request: &Request,
) -> Option<Response> {
    let sf = static_files?;

    let method = &request.method;
    if method.eq_ignore_ascii_case("OPTIONS") {
        return static_options(sf, router, request).await;
    }
    // GET and HEAD are served from the filesystem; other methods fall through.
    if !method.eq_ignore_ascii_case("GET") && !method.eq_ignore_ascii_case("HEAD") {
        return None;
    }
    // The router wins: a dynamic route for this path takes precedence over a
    // file that happens to share it.
    if router.find(method, &request.path).is_some() {
        return None;
    }
    // Reject hostile or malformed paths before any I/O. A rejection is a miss —
    // indistinguishable from "no such file", so a 404 either way reveals nothing.
    let path = sf.resolve(&request.path).ok()?;
    let root = sf.root().to_path_buf();
    let if_none_match = request.headers.get("if-none-match").map(str::to_string);
    // Negotiate only when this root serves precompressed variants — otherwise
    // `load_static` gets `None` and skips the extra `stat`s entirely. When it is
    // on, pass `Some` even if the request sent no `Accept-Encoding` (as `""`):
    // that still marks the resource negotiated, so its response carries a
    // consistent `Vary: Accept-Encoding` and a shared cache keys on the encoding.
    let accept_encoding = sf.serves_precompressed().then(|| {
        request
            .headers
            .get("accept-encoding")
            .unwrap_or("")
            .to_string()
    });

    // `spawn_blocking` yields `None` if the closure panicked; `load_static`
    // yields `None` for any miss. Both fall through to the router.
    let outcome = rt_core::spawn_blocking(move || {
        load_static(
            &root,
            path,
            if_none_match.as_deref(),
            accept_encoding.as_deref(),
        )
    })
    .await??;

    let mut response = outcome.into_response("no-cache");

    // A byte range applies only to a 200 file body. Capture the length first so
    // the borrow of `response.body` ends before the mutation.
    let file_len = if let Body::File { len, .. } = &response.body {
        Some(*len)
    } else {
        None
    };
    if let (Some(len), Some(range_header)) = (file_len, request.headers.get("range")) {
        apply_range(&mut response, range_header, len);
    }

    Some(response)
}

/// `OPTIONS` for a path that names a static file: `204` + `Allow: GET, HEAD,
/// OPTIONS`, plus whatever methods routes serve at the same path (routes first).
/// `None` — fall through to the router — when an explicit OPTIONS route exists
/// (it wins, as for GET), or when no file is there: a miss, a hostile path, a
/// directory without an index, or a symlink out of the root all look alike.
pub(super) async fn static_options(
    sf: &StaticFiles,
    router: &Router,
    request: &Request,
) -> Option<Response> {
    if router.find("OPTIONS", &request.path).is_some() {
        return None;
    }
    let path = sf.resolve(&request.path).ok()?;
    let root = sf.root().to_path_buf();
    rt_core::spawn_blocking(move || confined_file(&root, &path))
        .await??;

    let mut methods = router.allowed_methods(&request.path);
    for m in ["GET", "HEAD", "OPTIONS"] {
        if !methods.iter().any(|seen| seen == m) {
            methods.push(m.to_string());
        }
    }
    let mut response = Response::new(StatusCode::NO_CONTENT);
    response.headers.insert("allow", &methods.join(", "));
    Some(response)
}

/// Serve a single file from an **explicit path** — the same streaming, `ETag`/
/// `If-None-Match` → `304`, single byte `Range` → `206`/`416`, and extension MIME
/// as the static-file root, but the *caller* picks the file and the
/// `Cache-Control` policy.
///
/// This is what a media proxy needs: expose an opaque id (e.g. `/media/{token}`)
/// that maps to a file the caller resolves, so the real path/origin never appears
/// in a URL, and set a long immutable `cache_control` so an edge/CDN absorbs
/// repeats — the origin (a local box on a tunnel) is hit once per file. The body
/// streams in bounded chunks off the blocking pool; a large audio file is never
/// read whole into memory, and a player's range request seeks without pulling it all.
///
/// Returns `404` when `path` is not a readable regular file. The caller owns the
/// path it passes: map ids to files from trusted data, never from raw user input.
/// All filesystem I/O runs on the blocking pool via [`rt_core::spawn_blocking`].
pub async fn serve_file(
    request: &Request,
    path: impl Into<std::path::PathBuf>,
    cache_control: &str,
) -> Response {
    let path = path.into();
    let if_none_match = request.headers.get("if-none-match").map(str::to_string);

    let outcome = rt_core::spawn_blocking(move || stat_file(&path, if_none_match.as_deref())).await;
    let Some(Some(outcome)) = outcome else {
        return Response::new(StatusCode::NOT_FOUND)
            .content_type("text/plain; charset=utf-8")
            .body(b"404 not found".to_vec());
    };

    let mut response = outcome.into_response(cache_control);

    let file_len = if let Body::File { len, .. } = &response.body {
        Some(*len)
    } else {
        None
    };
    if let (Some(len), Some(range_header)) = (file_len, request.headers.get("range")) {
        apply_range(&mut response, range_header, len);
    }
    response
}

/// Stat an explicit file and build its [`StaticOutcome`] — like [`load_static`]
/// but without a root/URL resolve or precompression negotiation (the caller chose
/// the path). Canonicalises to reject a path that is not a regular file. Runs on
/// the blocking pool.
pub(super) fn stat_file(path: &std::path::Path, if_none_match: Option<&str>) -> Option<StaticOutcome> {
    let canon = std::fs::canonicalize(path).ok()?;
    let meta = std::fs::metadata(&canon).ok()?;
    if !meta.is_file() {
        return None;
    }
    let mime = mime_for(&canon);
    let mtime_nanos = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let etag = kernway_static::etag(meta.len(), mtime_nanos);

    if let Some(inm) = if_none_match {
        if kernway_static::etag_matches(inm, &etag) {
            return Some(StaticOutcome::NotModified { etag, vary_encoding: false });
        }
    }
    Some(StaticOutcome::File {
        path: canon,
        len: meta.len(),
        etag,
        mime,
        encoding: None,
        vary_encoding: false,
    })
}

/// A parsed single byte range against a resource of known length.
pub(super) enum RangeSpec {
    /// No usable range — serve the full `200` (bad syntax, or multi-range, which
    /// this cut answers with the whole body as RFC 9110 §14.2 permits).
    Full,
    /// Send `[start, end)` — half-open. `206`.
    Satisfiable { start: u64, end: u64 },
    /// The range lies outside the resource — `416`.
    Unsatisfiable,
}

/// Parse a single `Range: bytes=…` value against a resource of length `len`.
///
/// Supports `bytes=start-end`, `bytes=start-` (to the end), and `bytes=-suffix`
/// (the last N bytes). A missing `bytes=` unit, malformed digits, or a
/// comma-separated multi-range all return [`RangeSpec::Full`] — the server then
/// sends the whole body, which the spec allows. A start past the end is
/// [`RangeSpec::Unsatisfiable`].
pub(super) fn parse_range(header: &str, len: u64) -> RangeSpec {
    let Some(spec) = header.trim().strip_prefix("bytes=") else {
        return RangeSpec::Full;
    };
    let spec = spec.trim();
    if spec.contains(',') {
        return RangeSpec::Full; // multi-range: single-range only in this cut
    }
    let Some((a, b)) = spec.split_once('-') else {
        return RangeSpec::Full;
    };

    let (start, end_incl) = if a.is_empty() {
        // Suffix range: the last `n` bytes.
        let Ok(n) = b.parse::<u64>() else {
            return RangeSpec::Full;
        };
        if n == 0 {
            return RangeSpec::Unsatisfiable;
        }
        if n >= len {
            (0, len.saturating_sub(1))
        } else {
            (len - n, len - 1)
        }
    } else {
        let Ok(start) = a.parse::<u64>() else {
            return RangeSpec::Full;
        };
        let end_incl = if b.is_empty() {
            len.saturating_sub(1)
        } else {
            let Ok(end) = b.parse::<u64>() else {
                return RangeSpec::Full;
            };
            end.min(len.saturating_sub(1))
        };
        (start, end_incl)
    };

    if len == 0 || start >= len || start > end_incl {
        return RangeSpec::Unsatisfiable;
    }
    RangeSpec::Satisfiable {
        start,
        end: end_incl + 1,
    }
}

/// Turn a `200` file response into a `206` (or `416`) per the `Range` header.
pub(super) fn apply_range(response: &mut Response, header: &str, len: u64) {
    match parse_range(header, len) {
        RangeSpec::Full => {} // leave the 200 as-is
        RangeSpec::Satisfiable { start, end } => {
            response.status = StatusCode::PARTIAL_CONTENT;
            response.headers.insert(
                "content-range",
                &format!("bytes {}-{}/{}", start, end - 1, len),
            );
            if let Body::File { range, .. } = &mut response.body {
                *range = Some((start, end));
            }
        }
        RangeSpec::Unsatisfiable => {
            response.status = StatusCode::RANGE_NOT_SATISFIABLE;
            response
                .headers
                .insert("content-range", &format!("bytes */{len}"));
            response.body = Body::Empty;
        }
    }
}
