//! kernway-ui's conformance suite (backend-contract.md section 4): a server
//! validator is compatible when, for every vector, it returns exactly the expected
//! errors (compared as a set). The vectors are vendored in `ui-conformance/`
//! (`SOURCE` names the kernway-ui commit); set `KERNWAY_UI_DIR` to a kernway-ui
//! checkout to also check the copy is current.
#![cfg(feature = "ui-schema")]

use std::path::{Path, PathBuf};

use kernway_validation::ui_schema::{RuleError, UiRegistry, UiValidator};
use serde_json::{json, Map, Value};

fn vectors_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/ui-conformance")
}

/// The named functions the vectors call — `ui-conformance/registry.ts`, in Rust.
fn registry() -> UiRegistry {
    UiRegistry::new()
        .rule("even", |v, _| match v.as_f64() {
            Some(n) if n % 2.0 != 0.0 => vec![RuleError::default()],
            _ => vec![],
        })
        .rule("dateOrder", |_, ctx| match (ctx.get("/from").and_then(Value::as_str), ctx.get("/to").and_then(Value::as_str)) {
            (Some(from), Some(to)) if from > to => vec![RuleError::default()],
            _ => vec![],
        })
        .rule("vnPhone", |v, _| match v.as_str() {
            Some(s) if !(s.len() == 10 && s.starts_with('0') && s.bytes().all(|b| b.is_ascii_digit())) => {
                let mut params = Map::new();
                params.insert("digits".into(), json!(10));
                vec![RuleError { path: None, code: Some("phone".into()), params }]
            }
            _ => vec![],
        })
        .predicate("isCompany", |root| root.get("type") == Some(&json!("company")))
        .dates("closedDays", |day| day == "2026-12-25" || matches!(weekday(day), 0 | 6))
}

/// 0 = Sunday … 6 = Saturday, for a `YYYY-MM-DD`.
fn weekday(day: &str) -> u32 {
    let (y, m, d): (i64, i64, i64) = (day[..4].parse().unwrap(), day[5..7].parse().unwrap(), day[8..].parse().unwrap());
    // Sakamoto's method.
    let t = [0, 3, 2, 5, 0, 3, 5, 1, 4, 6, 2, 4];
    let y = if m < 3 { y - 1 } else { y };
    ((y + y / 4 - y / 100 + y / 400 + t[(m - 1) as usize] + d).rem_euclid(7)) as u32
}

fn as_set(errors: &[Value]) -> Vec<String> {
    let mut v: Vec<String> = errors.iter().map(|e| canonical(e).to_string()).collect();
    v.sort();
    v
}

/// Numbers compared by value (`1` = `1.0`), keys in order.
fn canonical(v: &Value) -> Value {
    match v {
        Value::Number(n) => json!(n.as_f64()),
        Value::Array(a) => Value::Array(a.iter().map(canonical).collect()),
        Value::Object(o) => {
            let mut keys: Vec<_> = o.keys().collect();
            keys.sort();
            Value::Object(keys.into_iter().map(|k| (k.clone(), canonical(&o[k]))).collect())
        }
        other => other.clone(),
    }
}

#[test]
fn every_conformance_vector_passes() {
    let registry = registry();
    let mut files: Vec<PathBuf> = std::fs::read_dir(vectors_dir())
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "json"))
        .collect();
    files.sort();
    assert!(files.len() >= 13, "the vendored suite is there");
    let (mut passed, mut failures) = (0, Vec::new());
    for file in &files {
        let groups: Vec<Value> = serde_json::from_str(&std::fs::read_to_string(file).unwrap()).unwrap();
        let name = file.file_name().unwrap().to_string_lossy().to_string();
        for group in groups {
            let validator = match UiValidator::new(group["schema"].clone(), registry.clone()) {
                Ok(v) => v,
                Err(e) => {
                    failures.push(format!("{name} / {}: schema refused: {e}", group["description"]));
                    continue;
                }
            };
            for test in group["tests"].as_array().unwrap() {
                let got: Vec<Value> = validator.validate(&test["data"]).iter().map(|e| serde_json::to_value(e).unwrap()).collect();
                let want = test["errors"].as_array().unwrap();
                if as_set(&got) == as_set(want) {
                    passed += 1;
                } else {
                    failures.push(format!(
                        "{name} / {} / {}\n    data: {}\n    want: {}\n    got:  {}",
                        group["description"],
                        test["description"],
                        test["data"],
                        Value::Array(want.clone()),
                        Value::Array(got)
                    ));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{} passed, {} failed:\n{}", passed, failures.len(), failures.join("\n"));
    assert!(passed >= 350, "all {passed} vectors ran");
}

#[test]
fn the_vendored_vectors_match_kernway_ui_when_it_is_checked_out() {
    let Some(ui) = std::env::var_os("KERNWAY_UI_DIR") else { return };
    let upstream = Path::new(&ui).join("conformance");
    for entry in std::fs::read_dir(&upstream).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap();
        let ours = vectors_dir().join(name);
        assert_eq!(
            std::fs::read(&path).unwrap(),
            std::fs::read(&ours).unwrap_or_default(),
            "{} differs from kernway-ui: copy conformance/ again (and update SOURCE)",
            name.to_string_lossy()
        );
    }
}

#[test]
fn a_schema_naming_an_unregistered_function_or_format_is_refused() {
    let refused = |schema: Value| UiValidator::new(schema, UiRegistry::new()).err().map(|e| e.to_string());
    assert!(refused(json!({ "x-ui-validate": "nobody" })).unwrap().contains("no rule named \"nobody\""));
    assert!(refused(json!({ "properties": { "a": { "x-ui-visibleWhen": { "fn": "nope" } } } })).unwrap().contains("predicate"));
    assert!(refused(json!({ "format": "ipv4" })).unwrap().contains("unknown format"));
    assert!(refused(json!({ "$ref": "#/$defs/missing" })).unwrap().contains("points at nothing"));
    assert!(refused(json!({ "pattern": "a(?=b)" })).unwrap().contains("lookaround"));
}
