//! A front end's `i18n/` folder (`vi.json`, `en.json`) loaded as it is.

use kernway_i18n::Catalog;

#[test]
fn a_folder_of_locale_files_loads_and_gaps_are_reported() {
    let dir = std::env::temp_dir().join(format!("kw-i18n-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("vi.json"), r#"{ "login.signin": "ĐĂNG NHẬP", "shell.hello": "Xin chào, {name} 👋" }"#).unwrap();
    std::fs::write(dir.join("en.json"), r#"{ "login": { "signin": "SIGN IN" }, "shell.hello": "Hello, {name} 👋", "only.en": "x" }"#).unwrap();
    std::fs::write(dir.join("README.md"), "not a catalog").unwrap();
    let c = Catalog::load_dir(&dir, "vi").unwrap();
    assert_eq!(c.locales(), ["en", "vi"]);
    assert_eq!(c.t("en", "login.signin", &[]), "SIGN IN", "nested keys flatten");
    assert_eq!(c.locale("vi").t("shell.hello", &[("name", &"Lan")]), "Xin chào, Lan 👋");
    let gaps: Vec<String> = c.missing().into_iter().map(|m| format!("{}:{}", m.locale, m.key)).collect();
    assert_eq!(gaps, ["vi:only.en"]);
    std::fs::write(dir.join("bad.json"), r#"{ "a": [1] }"#).unwrap();
    let err = Catalog::load_dir(&dir, "vi").unwrap_err().to_string();
    assert!(err.contains("bad.json") && err.contains("a:"), "{err}");
    std::fs::remove_dir_all(&dir).unwrap();
}
