//! Static files: the lookup on the blocking pool, conditional and range
//! requests, and `serve_file` for handlers that send a file.


use kernway_core::{
    error::StatusCode,
    request::Request,
    response::{Body, Response},
};
use kernway_static::{mime_for, StaticFiles};

use crate::router::Router;

/// What the blocking file lookup decided. Note it carries no file *contents* —
/// the file is named, not read; the connection task streams it (KEP-0002).
pub(crate) enum StaticOutcome {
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
pub(crate) fn confined_file(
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

pub(crate) fn load_static(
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
pub(crate) fn with_suffix(path: &std::path::Path, suffix: &str) -> std::path::PathBuf {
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
pub(crate) async fn try_static(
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
    // `/r/<release>/…` (KEP-0016): a file of one build, cached for good. Another
    // release's id is looked up in its own directory, so a page that build
    // served keeps loading what it was written against.
    let scoped = crate::release::split_scoped(&request.path);
    let (lookup, cache_control) = match scoped {
        // In development every build is `dev`: nothing may be cached for good.
        Some((_, rest)) if !crate::dev::enabled() => (rest, crate::release::IMMUTABLE),
        Some((_, rest)) => (rest, "no-cache"),
        None => (request.path.as_str(), "no-cache"),
    };
    let path = sf.resolve(lookup).ok()?;
    let root = sf.root().to_path_buf();
    let release = scoped.map(|(id, _)| id.to_string());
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
        let (root, path) = match release {
            Some(id) => {
                let other = crate::release::root_of(&root, &id)?;
                let path = other.join(path.strip_prefix(&root).ok()?);
                (other, path)
            }
            None => (root, path),
        };
        load_static(
            &root,
            path,
            if_none_match.as_deref(),
            accept_encoding.as_deref(),
        )
    })
    .await??;

    let mut response = outcome.into_response(cache_control);

    // Development: an HTML page is read whole, so the reload script can be
    // added to it (`dev::inject`, as the response is written).
    if crate::dev::enabled() && response.headers.get("content-type").is_some_and(|t| t.starts_with("text/html")) {
        if let Body::File { path, range: None, .. } = &response.body {
            let path = path.clone();
            if let Some(Ok(bytes)) = rt_core::spawn_blocking(move || std::fs::read(path)).await {
                response.body = Body::Bytes(bytes);
            }
        }
    }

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
pub(crate) async fn static_options(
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
pub(crate) fn stat_file(path: &std::path::Path, if_none_match: Option<&str>) -> Option<StaticOutcome> {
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
pub(crate) enum RangeSpec {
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
pub(crate) fn parse_range(header: &str, len: u64) -> RangeSpec {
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
pub(crate) fn apply_range(response: &mut Response, header: &str, len: u64) {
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


#[cfg(test)]
mod static_file_tests {
    use super::*;
    use crate::app::{sync_handler, KeepAliveConfig, UploadConfig};
    
    
    
    
    
    
    use std::sync::Arc;
    
    
    use di_core::AppContext;
    
    use kernway_core::{
        error::StatusCode,
        response::Response,
    };
    
    use kernway_static::StaticFiles;
    use rt_core::Shutdown;
    
    use crate::{
        limits::ServerLimits,
        middleware::Middleware,
        router::Router,
    };
    
    
    use crate::conn::*;
    use crate::conn::h1::*;
    
    
    use std::fs;

    /// A fresh, empty temp directory unique to this test and process.
    fn tmpdir(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "kw-static-{}-{}-{}",
            tag,
            std::process::id(),
            line!()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn serves_a_file_with_an_etag_and_mime() {
        let root = tmpdir("serve");
        fs::write(root.join("a.txt"), b"hello").unwrap();

        match load_static(&root, root.join("a.txt"), None, None).expect("should serve") {
            StaticOutcome::File {
                path,
                len,
                etag,
                mime,
                encoding,
                ..
            } => {
                // The file is named, not read — verify by size and by reading it here.
                assert_eq!(len, 5);
                assert_eq!(std::fs::read(&path).unwrap(), b"hello");
                assert!(
                    etag.starts_with('"') && etag.ends_with('"'),
                    "etag quoted: {etag}"
                );
                assert_eq!(mime, "text/plain; charset=utf-8");
                assert_eq!(encoding, None, "identity file carries no Content-Encoding");
            }
            StaticOutcome::NotModified { .. } => panic!("expected a file, got 304"),
        }
        fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn a_matching_etag_yields_304_without_rereading() {
        let root = tmpdir("cond");
        fs::write(root.join("a.txt"), b"hello").unwrap();

        let etag = match load_static(&root, root.join("a.txt"), None, None).unwrap() {
            StaticOutcome::File { etag, .. } => etag,
            StaticOutcome::NotModified { .. } => unreachable!(),
        };
        match load_static(&root, root.join("a.txt"), Some(&etag), None).unwrap() {
            StaticOutcome::NotModified { etag: e, .. } => assert_eq!(e, etag),
            StaticOutcome::File { .. } => panic!("a current cache should get 304, not the body"),
        }
        fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn a_stale_etag_serves_the_body() {
        let root = tmpdir("stale");
        fs::write(root.join("a.txt"), b"hello").unwrap();
        assert!(matches!(
            load_static(&root, root.join("a.txt"), Some("\"stale-0\""), None).unwrap(),
            StaticOutcome::File { .. }
        ));
        fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn a_missing_file_is_a_miss() {
        let root = tmpdir("missing");
        assert!(load_static(&root, root.join("nope.txt"), None, None).is_none());
        fs::remove_dir_all(&root).ok();
    }

    #[cfg(unix)]
    #[test]
    fn a_symlink_escaping_the_root_is_rejected() {
        // The lexical check in `resolve` cannot see this: the path is a plain
        // name under the root, but the file it names links outside. Only the
        // canonicalize-and-recheck in `load_static` catches it.
        let root = tmpdir("symlink");
        let outside = tmpdir("symlink-out");
        fs::write(outside.join("secret.txt"), b"secret").unwrap();
        std::os::unix::fs::symlink(outside.join("secret.txt"), root.join("leak.txt")).unwrap();

        assert!(
            load_static(&root, root.join("leak.txt"), None, None).is_none(),
            "a symlink pointing outside the root must not be served, even though its target exists"
        );

        fs::remove_dir_all(&root).ok();
        fs::remove_dir_all(&outside).ok();
    }

    // --- precompressed variants -------------------------------------------

    /// The `.br` is preferred over `.gz`, its bytes are what gets served, the
    /// Content-Type stays the original, and the ETag is the variant's own.
    #[test]
    fn a_brotli_variant_is_preferred_and_served_with_the_original_type() {
        let root = tmpdir("precomp-br");
        fs::write(root.join("app.js"), b"the original javascript source").unwrap();
        fs::write(root.join("app.js.gz"), b"GZIPPED").unwrap();
        fs::write(root.join("app.js.br"), b"BROTLI").unwrap();

        match load_static(&root, root.join("app.js"), None, Some("br, gzip")).unwrap() {
            StaticOutcome::File {
                path,
                len,
                mime,
                encoding,
                vary_encoding,
                etag,
            } => {
                assert_eq!(
                    std::fs::read(&path).unwrap(),
                    b"BROTLI",
                    "the .br bytes are served"
                );
                assert_eq!(len, 6);
                assert_eq!(
                    mime, "text/javascript; charset=utf-8",
                    "type is the original's"
                );
                assert_eq!(encoding, Some("br"));
                assert!(vary_encoding);
                // ETag is the variant's (len 6), not the identity's (len 30).
                assert!(
                    etag.starts_with("\"6-"),
                    "etag from the served file: {etag}"
                );
            }
            StaticOutcome::NotModified { .. } => panic!("expected the file"),
        }
        fs::remove_dir_all(&root).ok();
    }

    /// Only gzip on offer, or only gzip accepted → the `.gz` is served.
    #[test]
    fn gzip_is_served_when_brotli_is_absent_or_unaccepted() {
        let root = tmpdir("precomp-gz");
        fs::write(root.join("app.css"), b"body{}").unwrap();
        fs::write(root.join("app.css.gz"), b"GZ").unwrap();
        fs::write(root.join("app.css.br"), b"BR").unwrap();

        // Client refuses brotli.
        match load_static(&root, root.join("app.css"), None, Some("br;q=0, gzip")).unwrap() {
            StaticOutcome::File { encoding, path, .. } => {
                assert_eq!(encoding, Some("gzip"));
                assert_eq!(std::fs::read(&path).unwrap(), b"GZ");
            }
            StaticOutcome::NotModified { .. } => panic!("expected the file"),
        }
        fs::remove_dir_all(&root).ok();
    }

    /// No variant on disk → the identity file, but still `Vary: Accept-Encoding`
    /// so a cache does not later feed a `.br` to a client that cannot decode it.
    #[test]
    fn identity_is_served_when_no_variant_exists_but_still_varies() {
        let root = tmpdir("precomp-none");
        fs::write(root.join("app.js"), b"source").unwrap();

        match load_static(&root, root.join("app.js"), None, Some("br, gzip")).unwrap() {
            StaticOutcome::File {
                encoding,
                vary_encoding,
                len,
                ..
            } => {
                assert_eq!(encoding, None, "no variant → identity");
                assert_eq!(len, 6);
                assert!(
                    vary_encoding,
                    "a negotiated resource varies even on the fallback"
                );
            }
            StaticOutcome::NotModified { .. } => panic!("expected the file"),
        }
        fs::remove_dir_all(&root).ok();
    }

    /// A binary type is never probed for a variant — no `.stat`, no `Vary` — even
    /// if a stray `.gz` sits next to it.
    #[test]
    fn already_compressed_media_is_not_negotiated() {
        let root = tmpdir("precomp-bin");
        fs::write(root.join("logo.png"), b"\x89PNG....").unwrap();
        fs::write(root.join("logo.png.gz"), b"NOPE").unwrap();

        match load_static(&root, root.join("logo.png"), None, Some("gzip")).unwrap() {
            StaticOutcome::File {
                encoding,
                vary_encoding,
                path,
                ..
            } => {
                assert_eq!(encoding, None, "png is already compressed — serve it as-is");
                assert!(!vary_encoding);
                assert_eq!(std::fs::read(&path).unwrap(), b"\x89PNG....");
            }
            StaticOutcome::NotModified { .. } => panic!("expected the file"),
        }
        fs::remove_dir_all(&root).ok();
    }

    /// A negotiated root with a client that sent no `Accept-Encoding` (passed as
    /// `Some("")`) still serves identity *and* marks `Vary` — so the same URL
    /// answers with a consistent `Vary` whether or not the header was present.
    #[test]
    fn an_empty_accept_encoding_still_varies_on_a_negotiated_root() {
        let root = tmpdir("precomp-empty");
        fs::write(root.join("app.js"), b"source").unwrap();
        fs::write(root.join("app.js.br"), b"BR").unwrap();

        match load_static(&root, root.join("app.js"), None, Some("")).unwrap() {
            StaticOutcome::File {
                encoding,
                vary_encoding,
                ..
            } => {
                assert_eq!(encoding, None, "no encoding accepted → identity");
                assert!(
                    vary_encoding,
                    "still Vary, so a cache keys on Accept-Encoding"
                );
            }
            StaticOutcome::NotModified { .. } => panic!("expected the file"),
        }
        fs::remove_dir_all(&root).ok();
    }

    /// Precompression off (`accept_encoding = None`) → the old behaviour exactly,
    /// no probing regardless of what sits on disk.
    #[test]
    fn variants_are_ignored_when_precompression_is_off() {
        let root = tmpdir("precomp-off");
        fs::write(root.join("app.js"), b"source").unwrap();
        fs::write(root.join("app.js.br"), b"BROTLI").unwrap();

        match load_static(&root, root.join("app.js"), None, None).unwrap() {
            StaticOutcome::File {
                encoding,
                vary_encoding,
                path,
                ..
            } => {
                assert_eq!(encoding, None);
                assert!(!vary_encoding);
                assert_eq!(
                    std::fs::read(&path).unwrap(),
                    b"source",
                    "identity, not the .br"
                );
            }
            StaticOutcome::NotModified { .. } => panic!("expected the file"),
        }
        fs::remove_dir_all(&root).ok();
    }

    // --- the real thing: static files over an actual socket ----------------

    /// Serve one connection with a static root over a real TCP socket, and
    /// return exactly what the client received. This exercises the whole path a
    /// deployed server runs — accept, parse, resolve, stat, read, encode, write
    /// — not just `load_static` in isolation. Keep-alive off, so the client
    /// reads to EOF.
    fn serve_static(root: std::path::PathBuf, request: String) -> String {
        serve_static_with(root, Router::new(), request)
    }

    #[test]
    fn options_on_a_static_file_lists_get_and_head() {
        let root = tmpdir("options-static");
        fs::write(root.join("a.txt"), b"hello").unwrap();

        let got = serve_static(root.clone(), "OPTIONS /a.txt HTTP/1.1\r\nHost: x\r\n\r\n".into());
        assert!(got.starts_with("HTTP/1.1 204 No Content\r\n"), "got {got:?}");
        assert!(got.contains("allow: GET, HEAD, OPTIONS\r\n"), "got {got:?}");
        assert!(got.ends_with("\r\n\r\n"), "no body: {got:?}");

        // A missing file is still 404.
        let got = serve_static(root.clone(), "OPTIONS /missing.txt HTTP/1.1\r\nHost: x\r\n\r\n".into());
        assert!(got.starts_with("HTTP/1.1 404"), "got {got:?}");

        // A traversal attempt is a miss, never a 204.
        let got = serve_static(root.clone(), "OPTIONS /../etc/passwd HTTP/1.1\r\nHost: x\r\n\r\n".into());
        assert!(got.starts_with("HTTP/1.1 404"), "got {got:?}");

        fs::remove_dir_all(&root).ok();
    }

    /// `/r/<id>/…` is one build's file (KEP-0016): a release that is neither
    /// this one nor on disk beside it is a miss — never this build's bytes
    /// under another build's immutable URL. Unscoped paths stay `no-cache`.
    #[test]
    fn a_release_scoped_path_of_another_build_is_not_served_from_this_one() {
        let root = tmpdir("release-scoped");
        fs::write(root.join("app.js"), b"v2").unwrap();

        let got = serve_static(root.clone(), "GET /r/v1/app.js HTTP/1.1\r\nHost: x\r\n\r\n".into());
        assert!(got.starts_with("HTTP/1.1 404"), "got {got:?}");
        let got = serve_static(root.clone(), "GET /r/../app.js HTTP/1.1\r\nHost: x\r\n\r\n".into());
        assert!(got.starts_with("HTTP/1.1 404"), "got {got:?}");

        let got = serve_static(root.clone(), "GET /app.js HTTP/1.1\r\nHost: x\r\n\r\n".into());
        assert!(got.starts_with("HTTP/1.1 200"), "got {got:?}");
        assert!(got.contains("cache-control: no-cache\r\n"), "got {got:?}");

        fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn options_on_a_static_file_that_also_has_a_route_unions_both() {
        let root = tmpdir("options-static-route");
        fs::write(root.join("form.html"), b"<form>").unwrap();
        let mut router = Router::new();
        router.add(
            "POST",
            "/form.html",
            sync_handler(|_req, _ctx| Response::new(StatusCode::OK)),
        );

        let got = serve_static_with(
            root.clone(),
            router,
            "OPTIONS /form.html HTTP/1.1\r\nHost: x\r\n\r\n".into(),
        );
        assert!(got.starts_with("HTTP/1.1 204 No Content\r\n"), "got {got:?}");
        assert!(got.contains("allow: POST, GET, HEAD, OPTIONS\r\n"), "got {got:?}");

        fs::remove_dir_all(&root).ok();
    }

    fn serve_static_with(root: std::path::PathBuf, router: Router, request: String) -> String {
        use std::io::{Read, Write};

        let ex = rt_core::Executor::new().unwrap();
        let (mut listener, addr) = ex
            .block_on(async {
                let l = rt_net::AsyncTcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
                let a = l.local_addr().unwrap();
                (l, a)
            })
            .unwrap();

        let client = std::thread::spawn(move || {
            let mut sock = std::net::TcpStream::connect(addr).unwrap();
            sock.write_all(request.as_bytes()).unwrap();
            let mut got = String::new();
            sock.read_to_string(&mut got).unwrap();
            got
        });

        let router = Arc::new(router);
        let context = Arc::new(AppContext::new());
        let middlewares: Arc<Vec<Arc<dyn Middleware>>> = Arc::new(Vec::new());
        let static_files = Some(Arc::new(StaticFiles::new(root)));
        let keep_alive = KeepAliveConfig {
            enabled: false,
            ..Default::default()
        };
        ex.block_on(async move {
            let (stream, _) = listener.accept().await.unwrap();
            serve_connection(
                stream,
                router,
                context,
                middlewares,
                static_files,
                Arc::new(ConnConfig::new(keep_alive, FILE_CHUNK, UploadConfig::default(), ServerLimits::default())),
                Shutdown::new(),
            )
            .await;
        })
        .unwrap();

        client.join().unwrap()
    }

    /// The `etag:` value from a raw response, quotes included.
    fn etag_of(response: &str) -> String {
        response
            .lines()
            .find(|l| l.to_ascii_lowercase().starts_with("etag:"))
            .and_then(|l| l.split_once(':').map(|(_, v)| v))
            .map(|v| v.trim().to_string())
            .expect("response has an etag")
    }

    #[test]
    fn serves_a_real_file_over_http() {
        let root = tmpdir("http-serve");
        fs::write(root.join("index.html"), b"<h1>hi</h1>").unwrap();

        let got = serve_static(
            root.clone(),
            "GET / HTTP/1.1\r\nHost: x\r\n\r\n".to_string(),
        );
        assert!(got.starts_with("HTTP/1.1 200 OK\r\n"), "got {got:?}");
        assert!(got.contains("content-type: text/html"), "got {got:?}");
        assert!(got.to_ascii_lowercase().contains("etag:"), "got {got:?}");
        assert!(
            got.contains("x-content-type-options: nosniff"),
            "got {got:?}"
        );
        assert!(got.ends_with("<h1>hi</h1>"), "got {got:?}");

        fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn streams_a_large_file_in_chunks_over_http() {
        // Larger than FILE_CHUNK (256 KiB), so the streaming loop runs several
        // read-a-chunk/write-a-chunk iterations — the path a real download takes,
        // and the reason Body::File exists (never the whole file in memory).
        let root = tmpdir("large");
        let content = "x".repeat(700_000); // ~2.7 chunks at the 256 KiB default
        fs::write(root.join("big.txt"), &content).unwrap();

        let got = serve_static(
            root.clone(),
            "GET /big.txt HTTP/1.1\r\nHost: x\r\n\r\n".to_string(),
        );
        assert!(got.starts_with("HTTP/1.1 200 OK\r\n"), "got head");
        assert!(
            got.contains("content-length: 700000"),
            "content-length must be the file size"
        );
        assert!(
            got.ends_with(&content),
            "the whole file must arrive intact across chunk boundaries (got {} body bytes)",
            got.len() - got.find("\r\n\r\n").map_or(0, |i| i + 4)
        );

        fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn head_returns_the_length_without_a_body_over_http() {
        let root = tmpdir("head");
        fs::write(root.join("a.txt"), b"hello").unwrap();

        let got = serve_static(
            root.clone(),
            "HEAD /a.txt HTTP/1.1\r\nHost: x\r\n\r\n".to_string(),
        );
        assert!(got.starts_with("HTTP/1.1 200 OK\r\n"), "got {got:?}");
        assert!(
            got.contains("content-length: 5"),
            "HEAD must send the length: {got:?}"
        );
        assert!(
            got.contains("accept-ranges: bytes"),
            "and advertise ranges: {got:?}"
        );
        // Head only — the response ends at the blank line, no "hello".
        assert!(got.ends_with("\r\n\r\n"), "HEAD must send no body: {got:?}");

        fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn a_byte_range_returns_206_over_http() {
        let root = tmpdir("range");
        fs::write(root.join("f.txt"), b"0123456789abcdef").unwrap(); // 16 bytes

        let got = serve_static(
            root.clone(),
            "GET /f.txt HTTP/1.1\r\nHost: x\r\nRange: bytes=4-7\r\n\r\n".to_string(),
        );
        assert!(
            got.starts_with("HTTP/1.1 206 Partial Content\r\n"),
            "got {got:?}"
        );
        assert!(got.contains("content-range: bytes 4-7/16"), "got {got:?}");
        assert!(got.contains("content-length: 4"), "got {got:?}");
        assert!(
            got.ends_with("4567"),
            "the 4 bytes [4,8) must be sent: {got:?}"
        );

        fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn an_unsatisfiable_range_returns_416_over_http() {
        let root = tmpdir("range416");
        fs::write(root.join("f.txt"), b"short").unwrap(); // 5 bytes

        let got = serve_static(
            root.clone(),
            "GET /f.txt HTTP/1.1\r\nHost: x\r\nRange: bytes=100-200\r\n\r\n".to_string(),
        );
        assert!(
            got.starts_with("HTTP/1.1 416 Range Not Satisfiable\r\n"),
            "got {got:?}"
        );
        assert!(
            got.contains("content-range: bytes */5"),
            "must state the real length: {got:?}"
        );

        fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn parse_range_cases() {
        use super::{parse_range, RangeSpec};
        let len = 100;
        assert!(matches!(
            parse_range("bytes=0-9", len),
            RangeSpec::Satisfiable { start: 0, end: 10 }
        ));
        assert!(matches!(
            parse_range("bytes=90-", len),
            RangeSpec::Satisfiable {
                start: 90,
                end: 100
            }
        ));
        assert!(matches!(
            parse_range("bytes=-10", len),
            RangeSpec::Satisfiable {
                start: 90,
                end: 100
            }
        ));
        // end past the resource is clamped to the last byte.
        assert!(matches!(
            parse_range("bytes=50-999", len),
            RangeSpec::Satisfiable {
                start: 50,
                end: 100
            }
        ));
        // start past the end → unsatisfiable.
        assert!(matches!(
            parse_range("bytes=100-200", len),
            RangeSpec::Unsatisfiable
        ));
        // bad syntax / multi-range / wrong unit → serve full.
        assert!(matches!(parse_range("bytes=abc", len), RangeSpec::Full));
        assert!(matches!(
            parse_range("bytes=0-9,20-29", len),
            RangeSpec::Full
        ));
        assert!(matches!(parse_range("items=0-9", len), RangeSpec::Full));
    }

    #[test]
    fn a_conditional_request_gets_304_over_http() {
        let root = tmpdir("http-304");
        fs::write(root.join("index.html"), b"the page").unwrap();

        let first = serve_static(
            root.clone(),
            "GET / HTTP/1.1\r\nHost: x\r\n\r\n".to_string(),
        );
        let etag = etag_of(&first);

        let second = serve_static(
            root.clone(),
            format!("GET / HTTP/1.1\r\nHost: x\r\nIf-None-Match: {etag}\r\n\r\n"),
        );
        assert!(
            second.starts_with("HTTP/1.1 304 Not Modified\r\n"),
            "got {second:?}"
        );
        // 304 carries no body — the client's cached copy is current.
        assert!(
            !second.ends_with("the page"),
            "304 must not send the body: {second:?}"
        );

        fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn a_traversal_attempt_over_http_is_a_404() {
        let root = tmpdir("http-traversal");
        fs::write(root.join("index.html"), b"x").unwrap();

        // Raw, un-normalised path on the wire — the server, not a client library,
        // must reject it.
        let got = serve_static(
            root.clone(),
            "GET /%2e%2e/%2e%2e/etc/passwd HTTP/1.1\r\nHost: x\r\n\r\n".to_string(),
        );
        assert!(got.starts_with("HTTP/1.1 404"), "got {got:?}");

        fs::remove_dir_all(&root).ok();
    }
}
