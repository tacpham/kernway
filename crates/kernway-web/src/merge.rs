//! Three-way merge of JSON records: two people edit one record at once, and
//! only the fields **both** changed are a conflict.
//!
//! A version check (`#[version]`, `If-Match`) refuses the second save outright,
//! even when the two edits touched different fields — one changed the phone
//! number, the other the address. With the record the client started from
//! (`base`), the server can tell which fields each side changed and keep both:
//!
//! ```
//! use kernway_web::merge::merge3;
//! use serde_json::json;
//!
//! let base   = json!({ "name": "An",  "phone": "090", "address": { "city": "HCM", "street": "1 Le Loi" } });
//! let mine   = json!({ "name": "An",  "phone": "091", "address": { "city": "HCM", "street": "1 Le Loi" } });
//! let theirs = json!({ "name": "Ân",  "phone": "090", "address": { "city": "HN",  "street": "1 Le Loi" } });
//! let merged = merge3(&base, &mine, &theirs);
//! assert!(merged.conflicts.is_empty());
//! assert_eq!(merged.value, json!({ "name": "Ân", "phone": "091", "address": { "city": "HN", "street": "1 Le Loi" } }));
//! ```
//!
//! Objects merge field by field, recursively; anything else — numbers, text,
//! arrays — is one value: an order's lines edited on both sides conflict as a
//! whole rather than being spliced into something neither person saw. Where
//! both sides changed a field to *different* values, [`Merged::value`] keeps
//! `theirs` (what is stored) and the field is listed in [`Merged::conflicts`] as
//! a JSON Pointer, for the client to ask the user.

use serde::Serialize;
use serde_json::{Map, Value};

/// The result of [`merge3`].
#[derive(Debug, Clone, PartialEq)]
pub struct Merged {
    /// Both sides' changes; `theirs` where they conflict.
    pub value: Value,
    /// The fields both sides changed differently.
    pub conflicts: Vec<Conflict>,
}

/// A field both sides changed, to different values.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Conflict {
    /// JSON Pointer to the field, like `/address/city` (RFC 6901).
    pub path: String,
    /// This side's value (`null` when it removed the field).
    pub mine: Value,
    /// The stored value.
    pub theirs: Value,
}

/// Merge `mine` and `theirs`, both edited from `base`.
#[must_use]
pub fn merge3(base: &Value, mine: &Value, theirs: &Value) -> Merged {
    let mut conflicts = Vec::new();
    let value = merge_at(Some(base), Some(mine), Some(theirs), &mut String::new(), &mut conflicts).unwrap_or(Value::Null);
    Merged { value, conflicts }
}

/// `None` is "absent": a field one side removed.
fn merge_at(base: Option<&Value>, mine: Option<&Value>, theirs: Option<&Value>, path: &mut String, out: &mut Vec<Conflict>) -> Option<Value> {
    if mine == base {
        return theirs.cloned();
    }
    if theirs == base || mine == theirs {
        return mine.cloned();
    }
    if let (Some(Value::Object(m)), Some(Value::Object(t))) = (mine, theirs) {
        let empty = Map::new();
        let b = match base {
            Some(Value::Object(b)) => b,
            _ => &empty,
        };
        let mut merged = Map::new();
        // Their key order first (what is stored), then keys only this side added.
        let keys = t.keys().chain(m.keys().filter(|k| !t.contains_key(*k))).chain(b.keys().filter(|k| !t.contains_key(*k) && !m.contains_key(*k)));
        let keys: Vec<&String> = keys.collect();
        for k in keys {
            let len = path.len();
            path.push('/');
            path.push_str(&k.replace('~', "~0").replace('/', "~1"));
            if let Some(v) = merge_at(b.get(k), m.get(k), t.get(k), path, out) {
                merged.insert(k.clone(), v);
            }
            path.truncate(len);
        }
        return Some(Value::Object(merged));
    }
    out.push(Conflict { path: if path.is_empty() { "/".into() } else { path.clone() }, mine: mine.cloned().unwrap_or(Value::Null), theirs: theirs.cloned().unwrap_or(Value::Null) });
    theirs.cloned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn only_fields_both_sides_changed_differently_conflict() {
        let base = json!({ "a": 1, "b": 1, "c": 1, "d": { "x": 1, "y": 1 }, "lines": [1, 2] });
        let mine = json!({ "a": 2, "b": 1, "c": 5, "d": { "x": 2, "y": 1 }, "lines": [1, 2, 3] });
        let theirs = json!({ "a": 1, "b": 3, "c": 5, "d": { "x": 3, "y": 1 }, "lines": [2] });
        let m = merge3(&base, &mine, &theirs);
        assert_eq!(m.value, json!({ "a": 2, "b": 3, "c": 5, "d": { "x": 3, "y": 1 }, "lines": [2] }));
        assert_eq!(m.conflicts.iter().map(|c| c.path.as_str()).collect::<Vec<_>>(), ["/d/x", "/lines"]);
        assert_eq!((&m.conflicts[0].mine, &m.conflicts[0].theirs), (&json!(2), &json!(3)));
    }

    #[test]
    fn added_and_removed_fields_and_odd_keys() {
        let base = json!({ "keep": 1, "gone": 1, "a/b": 1 });
        let mine = json!({ "keep": 1, "new": true, "a/b": 2 });
        let theirs = json!({ "keep": 2, "gone": 1, "a/b": 3 });
        let m = merge3(&base, &mine, &theirs);
        assert_eq!(m.value, json!({ "keep": 2, "a/b": 3, "new": true }), "mine removed `gone`, nobody else touched it");
        assert_eq!(m.conflicts, vec![Conflict { path: "/a~1b".into(), mine: json!(2), theirs: json!(3) }]);
        // Removed on one side, changed on the other: a conflict, not a silent loss.
        let m = merge3(&json!({ "f": 1 }), &json!({}), &json!({ "f": 2 }));
        assert_eq!((m.value, m.conflicts[0].mine.clone()), (json!({ "f": 2 }), Value::Null));
        // Not objects at all.
        assert_eq!(merge3(&json!(1), &json!(2), &json!(3)).conflicts[0].path, "/");
    }
}
