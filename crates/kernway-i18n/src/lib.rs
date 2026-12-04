//! Messages in the user's language, on the server: receipts, emails, the
//! `detail` of an error, anything rendered before it reaches a browser.
//!
//! A [`Catalog`] holds one bundle of messages per locale, loaded from the same
//! JSON files a front end uses: `{ "shell.hello": "Xin chào, {name}" }`, flat
//! keys or nested objects. A lookup walks a fallback chain — `vi-VN`, then
//! `vi`, then the default locale — and fills `{placeholders}`:
//!
//! ```
//! use kernway_i18n::Catalog;
//!
//! let mut c = Catalog::new("en");
//! c.add_json("en", r#"{ "hello": "Hello, {name}", "cart": { "items.one": "{n} item", "items.other": "{n} items" } }"#).unwrap();
//! c.add_json("vi", r#"{ "hello": "Xin chào, {name}", "cart.items.other": "{n} món" }"#).unwrap();
//!
//! let lang = c.negotiate(Some("vi-VN,vi;q=0.9,en;q=0.5"));
//! assert_eq!(lang, "vi");
//! assert_eq!(c.t(&lang, "hello", &[("name", &"Ân")]), "Xin chào, Ân");
//! assert_eq!(c.plural("en", "cart.items", 1, &[]), "1 item");
//! assert_eq!(c.plural(&lang, "cart.items", 1, &[]), "1 món");   // Vietnamese has no singular form
//! assert!(c.missing().is_empty());                                // every key in every locale
//! ```
//!
//! Plurals follow CLDR's cardinal categories (`zero one two few many other`)
//! for the common languages; [`Catalog::plural_rule`] sets one for any other.
//! [`Catalog::missing`] lists keys a locale lacks: run it in a test and an
//! untranslated string fails the build instead of leaking into the UI.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::{self, Display};
use std::path::Path;

/// A CLDR plural category.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PluralCategory {
    /// `zero` (Arabic 0).
    Zero,
    /// `one`.
    One,
    /// `two` (Arabic 2).
    Two,
    /// `few` (Russian 2–4, Polish 2–4…).
    Few,
    /// `many` (Russian 5–20…).
    Many,
    /// `other`: every language has it.
    Other,
}

impl PluralCategory {
    /// The key suffix: `one`, `other`…
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            PluralCategory::Zero => "zero",
            PluralCategory::One => "one",
            PluralCategory::Two => "two",
            PluralCategory::Few => "few",
            PluralCategory::Many => "many",
            PluralCategory::Other => "other",
        }
    }
}

const SUFFIXES: [&str; 6] = ["zero", "one", "two", "few", "many", "other"];

/// A plural rule: the category of an integer count.
pub type PluralRule = fn(u64) -> PluralCategory;

/// The CLDR cardinal rule for integers in `lang` (a base language: `vi`, `ru`).
/// Languages it does not know get English's: `one` for 1, else `other`.
#[must_use]
pub fn plural_category(lang: &str, n: u64) -> PluralCategory {
    use PluralCategory::{Few, Many, One, Other, Two, Zero};
    let (m10, m100) = (n % 10, n % 100);
    match base(lang).as_str() {
        // No plural forms.
        "vi" | "ja" | "zh" | "ko" | "th" | "id" | "ms" | "lo" | "km" | "my" | "yo" => Other,
        // 0 and 1 are singular.
        "fr" | "pt" | "hi" | "bn" | "fa" | "zu" | "am" => {
            if n <= 1 {
                One
            } else {
                Other
            }
        }
        "ru" | "uk" | "be" => {
            if m10 == 1 && m100 != 11 {
                One
            } else if (2..=4).contains(&m10) && !(12..=14).contains(&m100) {
                Few
            } else {
                Many
            }
        }
        "pl" => {
            if n == 1 {
                One
            } else if (2..=4).contains(&m10) && !(12..=14).contains(&m100) {
                Few
            } else {
                Many
            }
        }
        "cs" | "sk" => match n {
            1 => One,
            2..=4 => Few,
            _ => Other,
        },
        "ar" => match (n, m100) {
            (0, _) => Zero,
            (1, _) => One,
            (2, _) => Two,
            (_, 3..=10) => Few,
            (_, 11..=99) => Many,
            _ => Other,
        },
        _ => {
            if n == 1 {
                One
            } else {
                Other
            }
        }
    }
}

/// `vi-VN`, `VI_vn` → `vi-vn`: the form locales are compared in.
fn normalize(locale: &str) -> String {
    locale.trim().replace('_', "-").to_ascii_lowercase()
}

/// The base language of a locale: `vi-VN` → `vi`.
fn base(locale: &str) -> String {
    let n = normalize(locale);
    n.split('-').next().unwrap_or_default().to_string()
}

/// Why a catalog could not be loaded.
#[derive(Debug)]
pub enum Error {
    /// Reading a file or directory failed.
    Io(std::io::Error),
    /// The text is not JSON, or not an object of strings.
    Format(String),
}

impl Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(e) => write!(f, "i18n: {e}"),
            Error::Format(m) => write!(f, "i18n: {m}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Io(e)
    }
}

/// A key a locale lacks, from [`Catalog::missing`].
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Missing {
    /// The locale without it.
    pub locale: String,
    /// The key (for a plural, its base: `cart.items`).
    pub key: String,
}

/// Message bundles per locale ([module docs](self)).
#[derive(Debug, Clone)]
pub struct Catalog {
    default: String,
    /// Normalized locale → (the locale as added, its messages).
    bundles: BTreeMap<String, (String, HashMap<String, String>)>,
    rules: HashMap<String, PluralRule>,
}

impl Catalog {
    /// An empty catalog whose last resort is `default_locale`.
    #[must_use]
    pub fn new(default_locale: &str) -> Self {
        Self { default: default_locale.to_string(), bundles: BTreeMap::new(), rules: HashMap::new() }
    }

    /// Every `*.json` file in `dir`, each named for its locale (`vi.json`,
    /// `pt-BR.json`) — the layout a front end's `i18n/` folder already has.
    pub fn load_dir(dir: impl AsRef<Path>, default_locale: &str) -> Result<Self, Error> {
        let mut c = Self::new(default_locale);
        for entry in std::fs::read_dir(dir)? {
            let path = entry?.path();
            if path.extension().and_then(|e| e.to_str()) != Some("json") {
                continue;
            }
            let Some(locale) = path.file_stem().and_then(|s| s.to_str()) else { continue };
            let text = std::fs::read_to_string(&path)?;
            c.add_json(locale, &text).map_err(|e| Error::Format(format!("{}: {e}", path.display())))?;
        }
        Ok(c)
    }

    /// Add `messages` to `locale` (later keys replace earlier ones).
    pub fn add<K: Into<String>, V: Into<String>>(&mut self, locale: &str, messages: impl IntoIterator<Item = (K, V)>) -> &mut Self {
        let bundle = &mut self.bundles.entry(normalize(locale)).or_insert_with(|| (locale.to_string(), HashMap::new())).1;
        bundle.extend(messages.into_iter().map(|(k, v)| (k.into(), v.into())));
        self
    }

    /// Add a JSON object of messages to `locale`. Nested objects are keys
    /// joined with `.`: `{ "cart": { "empty": "…" } }` is `cart.empty`.
    pub fn add_json(&mut self, locale: &str, json: &str) -> Result<&mut Self, Error> {
        let value: serde_json::Value = serde_json::from_str(json).map_err(|e| Error::Format(e.to_string()))?;
        let serde_json::Value::Object(map) = value else { return Err(Error::Format("a catalog is a JSON object".into())) };
        let mut flat = Vec::new();
        flatten("", &map, &mut flat)?;
        Ok(self.add(locale, flat))
    }

    /// Set the plural rule for a language CLDR rules here do not cover.
    pub fn plural_rule(&mut self, lang: &str, rule: PluralRule) -> &mut Self {
        self.rules.insert(base(lang), rule);
        self
    }

    /// The locales with a bundle, as they were added.
    #[must_use]
    pub fn locales(&self) -> Vec<&str> {
        self.bundles.values().map(|(name, _)| name.as_str()).collect()
    }

    /// The default locale.
    #[must_use]
    pub fn default_locale(&self) -> &str {
        &self.default
    }

    /// The locale to answer in for an `Accept-Language` header: the most
    /// preferred one with a bundle, exactly (`vi-VN`) or by its language
    /// (`vi-VN` asked, `vi` held; `vi` asked, `vi-VN` held). `q=0` excludes; no
    /// match, or no header, is the default locale.
    #[must_use]
    pub fn negotiate(&self, accept_language: Option<&str>) -> String {
        let mut asked: Vec<(f32, usize, String)> = accept_language
            .unwrap_or_default()
            .split(',')
            .enumerate()
            .filter_map(|(i, part)| {
                let mut it = part.split(';');
                let tag = normalize(it.next()?);
                let q = it.find_map(|p| p.trim().strip_prefix("q=").map(|q| q.trim().parse::<f32>().unwrap_or(0.0))).unwrap_or(1.0);
                (!tag.is_empty() && q > 0.0).then_some((q, i, tag))
            })
            .collect();
        asked.sort_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
        for (_, _, tag) in asked {
            if tag == "*" {
                break;
            }
            if let Some((name, _)) = self.bundles.get(&tag) {
                return name.clone();
            }
            let lang = base(&tag);
            if let Some((name, _)) = self.bundles.get(&lang) {
                return name.clone();
            }
            if let Some((_, (name, _))) = self.bundles.iter().find(|(k, _)| base(k) == lang) {
                return name.clone();
            }
        }
        self.default.clone()
    }

    /// The bundles a lookup in `locale` tries, in order: `vi-vn`, `vi`, the default.
    fn chain(&self, locale: &str) -> Vec<&HashMap<String, String>> {
        let n = normalize(locale);
        let mut names = vec![n.clone()];
        let mut cut = n.as_str();
        while let Some(i) = cut.rfind('-') {
            cut = &cut[..i];
            names.push(cut.to_string());
        }
        names.push(normalize(&self.default));
        names.push(base(&self.default));
        let mut seen = BTreeSet::new();
        names.into_iter().filter(|n| seen.insert(n.clone())).filter_map(|n| self.bundles.get(&n).map(|(_, b)| b)).collect()
    }

    /// The raw message for `key` in `locale`, through the fallback chain.
    #[must_use]
    pub fn get(&self, locale: &str, key: &str) -> Option<&str> {
        self.chain(locale).into_iter().find_map(|b| b.get(key)).map(String::as_str)
    }

    /// `key` in `locale` with `{placeholders}` filled from `args`. A key no
    /// bundle has comes back as the key itself, so a gap shows on the page
    /// instead of an empty string. See [`format`](fn@format) for the placeholder syntax.
    #[must_use]
    pub fn t(&self, locale: &str, key: &str, args: &[(&str, &dyn Display)]) -> String {
        match self.get(locale, key) {
            Some(m) => format(m, args),
            None => key.to_string(),
        }
    }

    /// `key` for `n` things: `key.<category>` for `n` in `locale`'s plural
    /// rule, else `key.other`, else `key`; `{n}` is filled with `n`.
    #[must_use]
    pub fn plural(&self, locale: &str, key: &str, n: u64, args: &[(&str, &dyn Display)]) -> String {
        let lang = base(locale);
        let cat = self.rules.get(&lang).map_or_else(|| plural_category(&lang, n), |rule| rule(n));
        let found = [cat.as_str(), "other"].iter().find_map(|s| self.get(locale, &format!("{key}.{s}"))).or_else(|| self.get(locale, key));
        let Some(m) = found else { return key.to_string() };
        let mut all: Vec<(&str, &dyn Display)> = vec![("n", &n)];
        all.extend_from_slice(args);
        format(m, &all)
    }

    /// A handle bound to one locale, for rendering a whole page or email.
    #[must_use]
    pub fn locale<'a>(&'a self, locale: &str) -> Messages<'a> {
        Messages { catalog: self, locale: locale.to_string() }
    }

    /// Every message `locale` resolves to, fallbacks filled in: the dictionary
    /// to serve a front end, so the browser and the server say the same thing.
    #[must_use]
    pub fn export(&self, locale: &str) -> BTreeMap<String, String> {
        let mut out = BTreeMap::new();
        for bundle in self.chain(locale).into_iter().rev() {
            out.extend(bundle.iter().map(|(k, v)| (k.clone(), v.clone())));
        }
        out
    }

    /// The keys some locale has and another lacks — the gate that keeps a
    /// half-translated UI from shipping. A plural counts as present when the
    /// locale has its `.other` form (or the bare key): Vietnamese needs no
    /// `.one`.
    #[must_use]
    pub fn missing(&self) -> Vec<Missing> {
        let plural_base = |k: &str| k.rsplit_once('.').filter(|(_, s)| SUFFIXES.contains(s)).map(|(b, _)| b.to_string());
        let wanted: BTreeSet<String> = self.bundles.values().flat_map(|(_, b)| b.keys()).map(|k| plural_base(k).unwrap_or_else(|| k.clone())).collect();
        let mut out = Vec::new();
        for (name, bundle) in self.bundles.values() {
            for key in &wanted {
                let present = bundle.contains_key(key) || bundle.contains_key(&format!("{key}.other"));
                if !present {
                    out.push(Missing { locale: name.clone(), key: key.clone() });
                }
            }
        }
        out
    }
}

fn flatten(prefix: &str, map: &serde_json::Map<String, serde_json::Value>, out: &mut Vec<(String, String)>) -> Result<(), Error> {
    for (k, v) in map {
        let key = if prefix.is_empty() { k.clone() } else { format!("{prefix}.{k}") };
        match v {
            serde_json::Value::String(s) => out.push((key, s.clone())),
            serde_json::Value::Object(inner) => flatten(&key, inner, out)?,
            other => return Err(Error::Format(format!("{key}: a message is a string, not {other}"))),
        }
    }
    Ok(())
}

/// [`Catalog`] bound to one locale.
#[derive(Debug, Clone)]
pub struct Messages<'a> {
    catalog: &'a Catalog,
    locale: String,
}

impl Messages<'_> {
    /// The locale.
    #[must_use]
    pub fn locale(&self) -> &str {
        &self.locale
    }
    /// [`Catalog::t`] in this locale.
    #[must_use]
    pub fn t(&self, key: &str, args: &[(&str, &dyn Display)]) -> String {
        self.catalog.t(&self.locale, key, args)
    }
    /// [`Catalog::plural`] in this locale.
    #[must_use]
    pub fn plural(&self, key: &str, n: u64, args: &[(&str, &dyn Display)]) -> String {
        self.catalog.plural(&self.locale, key, n, args)
    }
}

/// Fill `{name}` placeholders in `message` from `args`. `{{` and `}}` are
/// literal braces; a placeholder with no argument is left as written, so the
/// gap is visible.
#[must_use]
pub fn format(message: &str, args: &[(&str, &dyn Display)]) -> String {
    let mut out = String::with_capacity(message.len() + 16);
    let mut rest = message;
    while let Some(i) = rest.find(['{', '}']) {
        out.push_str(&rest[..i]);
        let tail = &rest[i..];
        if tail.starts_with("{{") || tail.starts_with("}}") {
            out.push_str(&tail[..1]);
            rest = &tail[2..];
            continue;
        }
        if let Some(end) = tail.strip_prefix('{').and_then(|t| t.find('}')) {
            let name = &tail[1..=end];
            match args.iter().find(|(k, _)| *k == name) {
                Some((_, v)) => {
                    use fmt::Write;
                    let _ = write!(out, "{v}");
                }
                None => out.push_str(&tail[..end + 2]),
            }
            rest = &tail[end + 2..];
        } else {
            out.push_str(&tail[..1]);
            rest = &tail[1..];
        }
    }
    out.push_str(rest);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn catalog() -> Catalog {
        let mut c = Catalog::new("en");
        c.add_json("en", r#"{ "hi": "Hi {name}", "only.en": "English only", "files.one": "{n} file", "files.other": "{n} files" }"#).unwrap();
        c.add_json("vi", r#"{ "hi": "Chào {name}", "files.other": "{n} tệp" }"#).unwrap();
        c.add_json("vi-VN", r#"{ "hi": "Chào bạn {name}" }"#).unwrap();
        c.add_json("ru", r#"{ "files.one": "{n} файл", "files.few": "{n} файла", "files.many": "{n} файлов" }"#).unwrap();
        c
    }

    #[test]
    fn the_fallback_chain_runs_region_language_default() {
        let c = catalog();
        assert_eq!(c.t("vi-VN", "hi", &[("name", &"An")]), "Chào bạn An");
        assert_eq!(c.t("vi_vn", "files.other", &[]), "{n} tệp", "region → language");
        assert_eq!(c.t("vi", "only.en", &[]), "English only", "→ the default");
        assert_eq!(c.t("de", "hi", &[("name", &1)]), "Hi 1", "an unknown locale is the default");
        assert_eq!(c.t("vi", "no.such", &[]), "no.such", "a missing key shows itself");
    }

    #[test]
    fn negotiation_respects_q_and_matches_by_language() {
        let c = catalog();
        assert_eq!(c.negotiate(Some("fr-CH, fr;q=0.9, vi;q=0.8, en;q=0.7")), "vi");
        assert_eq!(c.negotiate(Some("en;q=0.2, vi-VN")), "vi-VN");
        assert_eq!(c.negotiate(Some("vi-CN")), "vi", "language, region unknown");
        assert_eq!(c.negotiate(Some("ru-RU;q=0, de")), "en", "q=0 excludes; nothing matches");
        assert_eq!(c.negotiate(Some("*")), "en");
        assert_eq!(c.negotiate(None), "en");
        assert_eq!(c.negotiate(Some(";;,q=,")), "en", "garbage is no preference");
    }

    #[test]
    fn plurals_follow_cldr() {
        let c = catalog();
        let n = |lc: &str, n: u64| c.plural(lc, "files", n, &[]);
        assert_eq!((n("en", 1), n("en", 0), n("en", 2)), ("1 file".into(), "0 files".into(), "2 files".into()));
        assert_eq!((n("vi", 1), n("vi", 5)), ("1 tệp".into(), "5 tệp".into()));
        let ru: Vec<String> = [1, 2, 5, 11, 21, 22, 112].iter().map(|&k| n("ru", k)).collect();
        assert_eq!(ru, ["1 файл", "2 файла", "5 файлов", "11 файлов", "21 файл", "22 файла", "112 файлов"]);
        assert_eq!(plural_category("fr", 0), PluralCategory::One);
        assert_eq!(plural_category("pl", 22), PluralCategory::Few);
        assert_eq!(plural_category("ar", 103), PluralCategory::Few);
        let mut c = catalog();
        c.plural_rule("xx", |n| if n == 7 { PluralCategory::Few } else { PluralCategory::Other });
        c.add("xx", [("files.few", "lucky {n}"), ("files.other", "{n}")]);
        assert_eq!(c.plural("xx", "files", 7, &[]), "lucky 7");
    }

    #[test]
    fn placeholders_escape_and_show_gaps() {
        assert_eq!(format("{{a}} {a} {b} {", &[("a", &1)]), "{a} 1 {b} {");
        assert_eq!(format("}} done", &[]), "} done");
        assert_eq!(format("Xin chào, {name} 👋", &[("name", &"Ân")]), "Xin chào, Ân 👋");
    }

    #[test]
    fn missing_keys_and_export() {
        let c = catalog();
        let gaps: Vec<(String, String)> = c.missing().into_iter().map(|m| (m.locale, m.key)).collect();
        assert!(gaps.contains(&("vi".into(), "only.en".into())));
        assert!(!gaps.iter().any(|(l, k)| l == "vi" && k == "files"), "vi has files.other: enough");
        assert!(gaps.contains(&("ru".into(), "files".into())), "ru has no .other");
        let vi = c.export("vi-VN");
        assert_eq!((vi["hi"].as_str(), vi["only.en"].as_str()), ("Chào bạn {name}", "English only"));
        assert!(Catalog::new("en").add_json("en", r#"{ "n": 1 }"#).is_err());
        assert!(Catalog::new("en").add_json("en", "[]").is_err());
    }
}
