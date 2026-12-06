//! Development mode (KEP-0016): `KW_DEV=1`, which `kernway dev` sets.
//!
//! - Every HTML response gets `<script src="/__kernway/reload.js">`; the script
//!   listens on `/__kernway/reload` (SSE) and reloads the page when a file
//!   under the static root changes, or when a new build has taken over (its
//!   `hello` names another boot).
//! - Static files, `/r/<release>/…` included, are served `no-cache`: an edit is
//!   seen on the next load, without a rebuild.
//!
//! Off unless `KW_DEV` is `1` or `true`; nothing of this is reachable in
//! production.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use kernway_core::error::StatusCode;
use kernway_core::layer::BoxFuture;
use kernway_core::response::{Body, BodyStream, Response};

/// The environment variable that turns development mode on.
pub const ENV: &str = "KW_DEV";
/// The SSE endpoint the reload script listens on.
pub const RELOAD_PATH: &str = "/__kernway/reload";
/// The reload script.
pub const SCRIPT_PATH: &str = "/__kernway/reload.js";

const SCRIPT_TAG: &str = "<script src=\"/__kernway/reload.js\"></script>";

const SCRIPT: &str = r#"// kernway dev: reload when a static file changes or a new build takes over.
(() => {
  let boot = null;
  const events = new EventSource("/__kernway/reload");
  events.addEventListener("hello", (e) => {
    if (boot !== null && boot !== e.data) location.reload();
    boot = e.data;
  });
  events.addEventListener("reload", () => location.reload());
})();
"#;

/// How often the static root is scanned for changes.
const SCAN_EVERY: Duration = Duration::from_millis(250);
const HEARTBEAT: Duration = Duration::from_secs(15);

/// Whether `KW_DEV` turned development mode on (read once).
pub fn enabled() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| std::env::var(ENV).is_ok_and(|v| matches!(v.trim(), "1" | "true")))
}

/// Bumped each time a file under a watched root changes.
static GENERATION: AtomicU64 = AtomicU64::new(0);

/// Identifies this process to the reload script: a new build that took over
/// says another boot, and the page reloads.
fn boot() -> &'static str {
    static BOOT: OnceLock<String> = OnceLock::new();
    BOOT.get_or_init(|| {
        let nanos = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_nanos());
        format!("{:x}-{nanos:x}", std::process::id())
    })
}

/// Watch `root` (the static files) on a background thread; a change bumps the
/// generation every reload stream compares against. Once per process.
pub(crate) fn watch(root: &Path) {
    static STARTED: OnceLock<()> = OnceLock::new();
    let root = root.to_path_buf();
    STARTED.get_or_init(|| {
        let spawned = std::thread::Builder::new().name("kernway-dev-watch".into()).spawn(move || {
            let mut seen = fingerprint(&root);
            loop {
                std::thread::sleep(SCAN_EVERY);
                let now = fingerprint(&root);
                if now != seen {
                    seen = now;
                    GENERATION.fetch_add(1, Ordering::Release);
                }
            }
        });
        if let Err(e) = spawned {
            kernway_log::warn!(target: "kernway_server", "dev: cannot watch static files: {e}");
        }
    });
}

/// Every file's path, size and mtime under `root`, folded into one number:
/// an edit, a new file, a removed one or a rename changes it.
fn fingerprint(root: &Path) -> u64 {
    fn walk(dir: &Path, hash: &mut u64) {
        let Ok(entries) = std::fs::read_dir(dir) else { return };
        let mut entries: Vec<PathBuf> = entries.filter_map(|e| e.ok().map(|e| e.path())).collect();
        entries.sort();
        for path in entries {
            let Ok(meta) = std::fs::metadata(&path) else { continue };
            if meta.is_dir() {
                walk(&path, hash);
                continue;
            }
            let mtime = meta.modified().ok().and_then(|t| t.duration_since(UNIX_EPOCH).ok()).map_or(0, |d| d.as_nanos());
            for part in [path.as_os_str().as_encoded_bytes(), &meta.len().to_le_bytes(), &mtime.to_le_bytes()] {
                for &b in part {
                    // FNV-1a.
                    *hash = (*hash ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3);
                }
            }
        }
    }
    let mut hash = 0xcbf2_9ce4_8422_2325;
    walk(root, &mut hash);
    hash
}

/// `GET /__kernway/reload.js`.
pub(crate) fn script() -> Response {
    let mut response = Response::new(StatusCode::OK).content_type("text/javascript; charset=utf-8").body(SCRIPT.as_bytes().to_vec());
    response.headers.insert("cache-control", "no-cache");
    response
}

/// `GET /__kernway/reload`: `hello` with this process's boot, then `reload`
/// on every change.
pub(crate) fn reload_stream() -> Response {
    let mut response = Response::new(StatusCode::OK).content_type("text/event-stream; charset=utf-8");
    response.headers.insert("cache-control", "no-cache");
    response.chunked(Box::new(ReloadStream { hello: false, seen: GENERATION.load(Ordering::Acquire) }))
}

struct ReloadStream {
    hello: bool,
    seen: u64,
}

impl BodyStream for ReloadStream {
    fn next(&mut self) -> BoxFuture<'_, std::io::Result<Option<Vec<u8>>>> {
        Box::pin(async move {
            if !std::mem::replace(&mut self.hello, true) {
                return Ok(Some(format!("retry: 300\nevent: hello\ndata: {}\n\n", boot()).into_bytes()));
            }
            let mut idle = Duration::ZERO;
            loop {
                let now = GENERATION.load(Ordering::Acquire);
                if now != self.seen {
                    self.seen = now;
                    return Ok(Some(b"event: reload\ndata: \n\n".to_vec()));
                }
                if idle >= HEARTBEAT {
                    return Ok(Some(b": keep-alive\n\n".to_vec()));
                }
                rt_core::sleep(SCAN_EVERY).await;
                idle += SCAN_EVERY;
            }
        })
    }

    /// A new build is taking over: reconnect to it at once; its `hello`
    /// reloads the page.
    fn on_shutdown(&mut self) -> Option<Vec<u8>> {
        Some(b"retry: 300\n\n".to_vec())
    }
}

/// Add the reload script to an HTML response held in memory: before the last
/// `</body>`, else at the end.
pub(crate) fn inject(response: &mut Response) {
    let html = response.headers.get("content-type").is_some_and(|t| t.trim_start().to_ascii_lowercase().starts_with("text/html"));
    if !html || response.headers.contains_key("content-encoding") {
        return;
    }
    let Body::Bytes(bytes) = &mut response.body else { return };
    let at = find_last_ci(bytes, b"</body>").unwrap_or(bytes.len());
    let mut out = Vec::with_capacity(bytes.len() + SCRIPT_TAG.len());
    out.extend_from_slice(&bytes[..at]);
    out.extend_from_slice(SCRIPT_TAG.as_bytes());
    out.extend_from_slice(&bytes[at..]);
    *bytes = out;
}

fn find_last_ci(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    (0..=haystack.len().checked_sub(needle.len())?).rev().find(|&i| haystack[i..i + needle.len()].eq_ignore_ascii_case(needle))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn html(body: &str) -> Response {
        Response::new(StatusCode::OK).content_type("text/html; charset=utf-8").body(body.as_bytes().to_vec())
    }

    fn text(response: &Response) -> String {
        String::from_utf8(response.body_bytes().to_vec()).unwrap()
    }

    #[test]
    fn the_script_goes_before_the_last_body_end_tag() {
        let mut r = html("<html><BODY><p>x</p></Body></html>");
        inject(&mut r);
        assert_eq!(text(&r), format!("<html><BODY><p>x</p>{SCRIPT_TAG}</Body></html>"));
        let mut fragment = html("<p>partial</p>");
        inject(&mut fragment);
        assert_eq!(text(&fragment), format!("<p>partial</p>{SCRIPT_TAG}"));
    }

    #[test]
    fn only_plain_html_is_touched() {
        let mut json = Response::new(StatusCode::OK).content_type("application/json").body(b"{}".to_vec());
        inject(&mut json);
        assert_eq!(text(&json), "{}");
        let mut gzipped = html("</body>");
        gzipped.headers.insert("content-encoding", "gzip");
        inject(&mut gzipped);
        assert_eq!(text(&gzipped), "</body>");
    }

    #[test]
    fn a_change_under_the_root_changes_the_fingerprint() {
        let root = std::env::temp_dir().join(format!("kw-dev-{}", std::process::id()));
        std::fs::create_dir_all(root.join("js")).unwrap();
        std::fs::write(root.join("js/app.js"), "a").unwrap();
        let before = fingerprint(&root);
        assert_eq!(fingerprint(&root), before, "stable while nothing changes");
        std::fs::write(root.join("js/app.js"), "ab").unwrap();
        let edited = fingerprint(&root);
        std::fs::write(root.join("new.css"), "").unwrap();
        let added = fingerprint(&root);
        std::fs::remove_dir_all(&root).unwrap();
        assert_ne!(edited, before);
        assert_ne!(added, edited);
    }
}

/// The development dashboard's home.
pub use kernway_core::dev_page::DASHBOARD_PATH;

/// A page of the dashboard: a crate's own view (jobs, sync …), added with
/// [`AppBuilder::dev_panel`](crate::AppBuilder::dev_panel).
pub(crate) struct Panel {
    pub(crate) name: String,
    pub(crate) title: String,
    pub(crate) handler: crate::router::Handler,
}

pub use kernway_core::dev_page::{escape, page};

/// `GET /__kernway/`: the panels, then every route of the app.
pub(crate) fn dashboard(panels: &[(String, String)], routes: &[(String, String)]) -> String {
    let mut body = String::from("<h2>Panels</h2>");
    if panels.is_empty() {
        body.push_str("<p>None added. A crate adds one with <code>.dev_panel(…)</code>: <code>jobs.dev_panel()</code>, <code>sync.dev_panel()</code>.</p>");
    } else {
        body.push_str("<ul>");
        for (name, title) in panels {
            body.push_str(&format!("<li><a href=\"{DASHBOARD_PATH}{n}\">{t}</a></li>", n = escape(name), t = escape(title)));
        }
        body.push_str("</ul>");
    }
    body.push_str(&format!("<h2>Routes ({})</h2><table><tr><th>Method</th><th>Path</th></tr>", routes.len()));
    for (method, path) in routes {
        body.push_str(&format!("<tr><td><code>{}</code></td><td><code>{}</code></td></tr>", escape(method), escape(path)));
    }
    body.push_str("</table>");
    body
}

/// Whether a request that changes something comes from the dashboard's own
/// pages: a form another site posts to `localhost` is refused.
pub(crate) fn same_origin(req: &kernway_core::request::Request) -> bool {
    if let Some(site) = req.header("sec-fetch-site") {
        if !matches!(site, "same-origin" | "none") {
            return false;
        }
    }
    match (req.header("origin"), req.header("host")) {
        (None, _) => true,
        (Some(origin), Some(host)) => origin.split_once("://").is_some_and(|(_, h)| h.eq_ignore_ascii_case(host)),
        (Some(_), None) => false,
    }
}

#[cfg(test)]
mod dashboard_tests {
    use super::*;

    fn request(headers: &[(&str, &str)]) -> kernway_core::request::Request {
        let mut req = kernway_core::request::Request::new("POST", "/__kernway/jobs");
        for (k, v) in headers {
            req.headers.insert(k, v);
        }
        req
    }

    #[test]
    fn only_the_dashboards_own_pages_may_post() {
        assert!(same_origin(&request(&[("host", "localhost:8080")])));
        assert!(same_origin(&request(&[("host", "localhost:8080"), ("origin", "http://localhost:8080")])));
        assert!(!same_origin(&request(&[("host", "localhost:8080"), ("origin", "https://evil.example")])));
        assert!(!same_origin(&request(&[("host", "localhost:8080"), ("sec-fetch-site", "cross-site")])));
    }

}
