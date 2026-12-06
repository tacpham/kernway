//! The look of the development dashboard (`/__kernway/`, KEP-0016): the page
//! shell and escaping that the server's dashboard and each crate's panel
//! (`jobs.dev_panel()`, `sync.dev_panel()`) share.

use crate::error::StatusCode;
use crate::response::Response;

/// Where the dashboard lives.
pub const DASHBOARD_PATH: &str = "/__kernway/";

/// The dashboard's style, for panels that want to look the same
/// ([`page`]).
const STYLE: &str = "body{font:14px/1.45 system-ui,sans-serif;margin:2rem auto;max-width:72rem;padding:0 1rem;color:#1d1d1f}\
h1{font-size:1.4rem}h2{font-size:1.1rem;margin-top:2rem}table{border-collapse:collapse;width:100%}\
th,td{text-align:left;padding:.3rem .6rem;border-bottom:1px solid #ddd;vertical-align:top}th{background:#f4f4f5}\
code{font:12px ui-monospace,monospace}a{color:#0b57d0}nav{margin-bottom:1rem}button{cursor:pointer}";

/// A whole dashboard page around `body` (HTML), with a link home.
#[must_use]
pub fn page(title: &str, body: &str) -> Response {
    let html = format!(
        "<!doctype html><html><head><meta charset=\"utf-8\"><title>{t} · kernway dev</title><style>{STYLE}</style></head>\
<body><nav><a href=\"{DASHBOARD_PATH}\">kernway dev</a></nav><h1>{t}</h1>{body}</body></html>",
        t = escape(title)
    );
    let mut response = Response::new(StatusCode::OK).content_type("text/html; charset=utf-8").body(html.into_bytes());
    response.headers.insert("cache-control", "no-store");
    response
}

/// `text` with `& < > " '` escaped, for HTML text and attribute values.
#[must_use]
pub fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            c => out.push(c),
        }
    }
    out
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_is_escaped() {
        assert_eq!(escape("<a href=\"x\">'&'</a>"), "&lt;a href=&quot;x&quot;&gt;&#39;&amp;&#39;&lt;/a&gt;");
    }

    #[test]
    fn a_page_links_home_and_escapes_its_title() {
        let page = page("<jobs>", "<p>ok</p>");
        let html = String::from_utf8(page.body_bytes().to_vec()).unwrap();
        assert!(html.contains("<h1>&lt;jobs&gt;</h1><p>ok</p>"));
        assert!(html.contains("href=\"/__kernway/\""));
    }
}
