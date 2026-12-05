//! Which release this process is (KEP-0016).
//!
//! A release is one directory built by `kernway build`; its `manifest.toml`
//! names it (`release = "1.4.2+3f9c2ab"`). The server reads that once at start
//! — or `KW_RELEASE`, which wins — and then:
//!
//! - answers every response with `X-Release: <id>`, so a client (kernway-ui's
//!   data client, a deploy tool waiting for the new build) sees which build
//!   served it;
//! - offers the id to pages, for `<meta name="ui-release">` and the
//!   `/r/<id>/…` prefix of release-scoped static files ([`release`],
//!   [`meta_tag`]).
//!
//! No manifest and no variable (development, tests): no header, and
//! [`release`] is `None`.

use std::path::Path;
use std::sync::OnceLock;

/// The response header naming the release that served it.
pub const HEADER: &str = "x-release";

/// Overrides the manifest's release id.
pub const ENV: &str = "KW_RELEASE";

/// The file `kernway build` writes at the top of a release directory.
pub const MANIFEST: &str = "manifest.toml";

static RELEASE: OnceLock<Option<String>> = OnceLock::new();

/// This process's release id: `KW_RELEASE`, else `manifest.toml`'s `release`
/// in the working directory, else `None`. Read once.
pub fn release() -> Option<&'static str> {
    RELEASE.get_or_init(|| detect(std::env::var(ENV).ok(), Path::new(MANIFEST))).as_deref()
}

/// `<meta name="ui-release" content="…">` for this release, or an empty string
/// with none — written into each HTML entry point (served `no-cache`).
pub fn meta_tag() -> String {
    release().map_or_else(String::new, |id| format!("<meta name=\"ui-release\" content=\"{}\">", escape(id)))
}

fn detect(env: Option<String>, manifest: &Path) -> Option<String> {
    if let Some(id) = env.map(|v| v.trim().to_string()).filter(|v| !v.is_empty()) {
        return Some(id);
    }
    let text = std::fs::read_to_string(manifest).ok()?;
    manifest_release(&text)
}

/// The top-level `release = "…"` of a manifest (before any `[table]`).
pub(crate) fn manifest_release(text: &str) -> Option<String> {
    for line in text.lines() {
        let line = line.trim();
        if line.starts_with('[') {
            break;
        }
        let Some((key, value)) = line.split_once('=') else { continue };
        if key.trim() == "release" {
            let value = value.trim().trim_matches('"').trim();
            return (!value.is_empty()).then(|| value.to_string());
        }
    }
    None
}

/// Usable in a header and an attribute: printable ASCII without quotes or `<`.
fn escape(id: &str) -> String {
    id.chars().filter(|c| c.is_ascii_graphic() && !matches!(c, '"' | '<' | '>' | '&')).collect()
}

/// URL prefix of release-scoped static files: `/r/<release>/app/main.js`.
pub const PREFIX: &str = "/r/";

/// `Cache-Control` of a release-scoped file: its URL names one build, so its
/// bytes never change.
pub const IMMUTABLE: &str = "public, max-age=31536000, immutable";

/// `/r/<id>/rest` → `(id, "/rest")`. `None` for any other path, or an id that
/// could name something other than a sibling release directory.
pub(crate) fn split_scoped(path: &str) -> Option<(&str, &str)> {
    let rest = path.strip_prefix(PREFIX)?;
    let slash = rest.find('/')?;
    let (id, file) = rest.split_at(slash);
    let safe = !id.is_empty() && !id.starts_with('.') && id.bytes().all(|b| b.is_ascii_graphic() && b != b'\\' && b != b'%');
    safe.then_some((id, file))
}

/// Where release `id`'s copy of `root` is. This release: `root` itself. Another
/// one: the same path inside the sibling directory `releases/<id>` — the
/// previous release's files stay reachable while pages built for it are open
/// (KEP-0016). Blocking: resolves the real directory of `root`.
pub(crate) fn root_of(root: &Path, id: &str) -> Option<std::path::PathBuf> {
    root_in(Path::new("."), release(), root, id)
}

/// [`root_of`], from release directory `here` running release `current`.
fn root_in(here: &Path, current: Option<&str>, root: &Path, id: &str) -> Option<std::path::PathBuf> {
    if current == Some(id) {
        return Some(root.to_path_buf());
    }
    let here = std::fs::canonicalize(here).ok()?;
    let canon = std::fs::canonicalize(root).ok()?;
    let inside = canon.strip_prefix(&here).ok()?;
    let sibling = here.parent()?.join(id);
    sibling.is_dir().then(|| sibling.join(inside))
}

/// The id as it may go on the wire, `None` when nothing usable is left.
pub(crate) fn header_value() -> Option<String> {
    release().map(escape).filter(|v| !v.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_manifest_names_the_release_and_the_variable_wins() {
        let dir = std::env::temp_dir().join(format!("kw-release-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let manifest = dir.join(MANIFEST);
        std::fs::write(&manifest, "name = \"joypos\"\nrelease = \"1.4.2+3f9c2ab\"\n\n[files]\nrelease = \"no\"\n").unwrap();
        assert_eq!(detect(None, &manifest).as_deref(), Some("1.4.2+3f9c2ab"));
        assert_eq!(detect(Some("hotfix-7".into()), &manifest).as_deref(), Some("hotfix-7"));
        assert_eq!(detect(Some("  ".into()), &manifest).as_deref(), Some("1.4.2+3f9c2ab"), "blank is unset");
        assert_eq!(detect(None, &dir.join("missing.toml")), None);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn only_a_top_level_release_key_counts() {
        assert_eq!(manifest_release("[files]\nrelease = \"x\"\n"), None);
        assert_eq!(manifest_release("released = \"x\"\n"), None);
        assert_eq!(manifest_release("release = \"\"\n"), None);
        assert_eq!(manifest_release("  release=\"a+b\"  \n").as_deref(), Some("a+b"));
    }

    #[test]
    fn only_a_plain_id_is_release_scoped() {
        assert_eq!(split_scoped("/r/1.4.2+3f9c2ab/app/main.js"), Some(("1.4.2+3f9c2ab", "/app/main.js")));
        assert_eq!(split_scoped("/r/v1/"), Some(("v1", "/")));
        assert_eq!(split_scoped("/r/v1"), None, "no file part");
        assert_eq!(split_scoped("/r//x.js"), None);
        assert_eq!(split_scoped("/r/../x.js"), None);
        assert_eq!(split_scoped("/r/%2e%2e/x.js"), None);
        assert_eq!(split_scoped("/app/r/v1/x.js"), None);
    }

    #[test]
    fn another_release_is_found_beside_this_one() {
        let base = std::env::temp_dir().join(format!("kw-releases-{}", std::process::id()));
        for id in ["v1", "v2"] {
            std::fs::create_dir_all(base.join(id).join("static")).unwrap();
        }
        let here = base.join("v2");
        let root = here.join("static");
        assert_eq!(root_in(&here, Some("v2"), &root, "v2"), Some(root.clone()), "this release: its own root");
        let v1 = root_in(&here, Some("v2"), &root, "v1").unwrap();
        assert_eq!(std::fs::canonicalize(v1).unwrap(), std::fs::canonicalize(base.join("v1/static")).unwrap());
        assert_eq!(root_in(&here, Some("v2"), &root, "v0"), None, "a release no longer on disk");
        // A root outside the release directory has no sibling to look in.
        assert_eq!(root_in(&base.join("v1"), Some("v2"), &root, "v1"), None);
        std::fs::remove_dir_all(&base).unwrap();
    }

    #[test]
    fn an_id_cannot_break_out_of_its_attribute_or_header() {
        assert_eq!(escape("1.0\"><script>\r\n"), "1.0script");
    }
}
