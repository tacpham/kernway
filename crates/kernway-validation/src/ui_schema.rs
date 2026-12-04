//! The kernway-ui schema validator, server side (feature `ui-schema`).
//!
//! kernway-ui forms validate with a JSON Schema dialect (`x-ui-*` keywords for
//! conditions, ranges, wizard steps, named rules). Its backend contract asks the
//! server to **re-run the same schema** and answer `422` with the same error list —
//! `{ path, code, params }`, `path` a JSON Pointer — so a field error lands on the
//! same field whichever side found it. This module is that validator for a Rust
//! server. It passes every vector of kernway-ui's `conformance/` suite (vendored in
//! `tests/ui-conformance/`); the rules that differ from plain JSON Schema are
//! listed in that suite's README and repeated where they are implemented below.
//!
//! ```
//! use kernway_validation::ui_schema::{UiRegistry, UiValidator};
//! use serde_json::json;
//!
//! let schema = json!({
//!     "type": "object",
//!     "required": ["email"],
//!     "properties": { "email": { "type": "string", "format": "email" }, "qty": { "type": "integer", "minimum": 1 } }
//! });
//! let validator = UiValidator::new(schema, UiRegistry::new()).unwrap();
//! let errors = validator.validate(&json!({ "email": "", "qty": 0 }));
//! assert_eq!(serde_json::to_value(&errors).unwrap(), json!([
//!     { "path": "/email", "code": "required" },
//!     { "path": "/qty", "code": "minimum", "params": { "minimum": 1 } }
//! ]));
//! ```
//!
//! Named functions (`x-ui-validate`, `{ "fn": … }` conditions, `x-ui-disabledDates`)
//! are registered on a [`UiRegistry`] under the names the schema uses. A name the
//! schema uses but nobody registered is a [`SchemaError`] when the validator is built
//! — never a rule silently skipped.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use regex::Regex;
use serde::Serialize;
use serde_json::{Map, Value};

/// One validation error, in the backend contract's shape (section 3).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct UiError {
    /// JSON Pointer to the value at fault (`""` is the whole document).
    pub path: String,
    /// The keyword that failed (`required`, `minimum`, `x-ui-range`…) or a rule's own code.
    pub code: String,
    /// The keyword's value under its own name (`{ "minimum": 1 }`), when it has one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub params: Option<Map<String, Value>>,
}

/// A schema the validator cannot run: an unknown format, a `$ref` to nothing, a
/// pattern ECMAScript and Rust disagree on, a named function nobody registered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaError {
    /// Where in the schema (JSON Pointer).
    pub at: String,
    /// What is wrong.
    pub message: String,
}

impl fmt::Display for SchemaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "schema at {}: {}", if self.at.is_empty() { "/" } else { &self.at }, self.message)
    }
}

impl std::error::Error for SchemaError {}

/// What a named rule reports: nothing (valid), or errors whose `path` defaults to
/// the rule's place and `code` to `x-ui-validate`; `params` always gets `rule: <name>`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RuleError {
    /// Where, if not the rule's own place (or its first `fields` entry).
    pub path: Option<String>,
    /// The code, if not `x-ui-validate`.
    pub code: Option<String>,
    /// Extra params, merged after `rule`.
    pub params: Map<String, Value>,
}

/// What a rule sees besides the value: where it is and the whole document.
pub struct RuleContext<'a> {
    /// The pointer of the value being checked.
    pub path: &'a str,
    /// The whole document.
    pub root: &'a Value,
}

impl RuleContext<'_> {
    /// The value at `pointer` in the document, if there is one.
    #[must_use]
    pub fn get(&self, pointer: &str) -> Option<&Value> {
        get_at(self.root, pointer)
    }
}

type Rule = Arc<dyn Fn(&Value, &RuleContext<'_>) -> Vec<RuleError> + Send + Sync>;
type Predicate = Arc<dyn Fn(&Value) -> bool + Send + Sync>;
type DatesFn = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// The named functions a schema may call ([module docs](self)).
#[derive(Clone, Default)]
pub struct UiRegistry {
    rules: HashMap<String, Rule>,
    predicates: HashMap<String, Predicate>,
    dates: HashMap<String, DatesFn>,
}

impl UiRegistry {
    /// No functions.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// `x-ui-validate: "<name>"`: called with the value (present and of the schema's
    /// type) and its context; returns the errors, empty when valid.
    #[must_use]
    pub fn rule(mut self, name: &str, rule: impl Fn(&Value, &RuleContext<'_>) -> Vec<RuleError> + Send + Sync + 'static) -> Self {
        self.rules.insert(name.to_string(), Arc::new(rule));
        self
    }

    /// `{ "fn": "<name>" }` conditions: called with the whole document.
    #[must_use]
    pub fn predicate(mut self, name: &str, predicate: impl Fn(&Value) -> bool + Send + Sync + 'static) -> Self {
        self.predicates.insert(name.to_string(), Arc::new(predicate));
        self
    }

    /// `x-ui-disabledDates: "<name>"`: whether a day (`YYYY-MM-DD`) cannot be chosen.
    #[must_use]
    pub fn dates(mut self, name: &str, blocked: impl Fn(&str) -> bool + Send + Sync + 'static) -> Self {
        self.dates.insert(name.to_string(), Arc::new(blocked));
        self
    }
}

/// A schema ready to validate documents: patterns compiled and every named
/// function, format and `$ref` checked once. `Send + Sync`; build it at startup.
pub struct UiValidator {
    schema: Value,
    registry: UiRegistry,
    patterns: HashMap<String, Regex>,
}

const FORMATS: [&str; 6] = ["email", "date", "time", "date-time", "uri", "uuid"];

impl UiValidator {
    /// Check `schema` against `registry` and compile it.
    pub fn new(schema: Value, registry: UiRegistry) -> Result<Self, SchemaError> {
        let mut patterns = HashMap::new();
        prepare(&schema, &schema, "", &registry, &mut patterns, 0)?;
        Ok(Self { schema, registry, patterns })
    }

    /// The schema this validator runs.
    #[must_use]
    pub fn schema(&self) -> &Value {
        &self.schema
    }

    /// Every error in `data`, in schema order; empty when it is valid.
    #[must_use]
    pub fn validate(&self, data: &Value) -> Vec<UiError> {
        let mut run = Run { v: self, root: data, errors: Vec::new() };
        run.node(&self.schema, Some(data), "", 0);
        run.errors
    }

    /// Whether `data` is valid.
    #[must_use]
    pub fn is_valid(&self, data: &Value) -> bool {
        self.validate(data).is_empty()
    }
}

/// Validate once without keeping a validator (compiles the schema each call).
pub fn validate(schema: &Value, data: &Value, registry: &UiRegistry) -> Result<Vec<UiError>, SchemaError> {
    Ok(UiValidator::new(schema.clone(), registry.clone())?.validate(data))
}

// --- schema preparation --------------------------------------------------------

fn schema_err(at: &str, message: impl Into<String>) -> SchemaError {
    SchemaError { at: at.to_string(), message: message.into() }
}

/// Walk the schema once: compile patterns, resolve `$ref`s, check formats and names.
fn prepare(
    root: &Value,
    s: &Value,
    at: &str,
    registry: &UiRegistry,
    patterns: &mut HashMap<String, Regex>,
    depth: usize,
) -> Result<(), SchemaError> {
    let Some(s) = s.as_object() else { return Ok(()) };
    if depth > 64 {
        return Err(schema_err(at, "nests deeper than 64 levels"));
    }
    if let Some(r) = s.get("$ref").and_then(Value::as_str) {
        resolve(root, r).ok_or_else(|| schema_err(at, format!("$ref {r} points at nothing (only local #/… refs)")))?;
    }
    if let Some(p) = s.get("pattern").and_then(Value::as_str) {
        if !patterns.contains_key(p) {
            patterns.insert(p.to_string(), ecma_regex(p).map_err(|m| schema_err(&format!("{at}/pattern"), m))?);
        }
    }
    if let Some(f) = s.get("format").and_then(Value::as_str) {
        if !FORMATS.contains(&f) {
            return Err(schema_err(&format!("{at}/format"), format!("unknown format {f:?}")));
        }
    }
    if let Some(spec) = s.get("x-ui-validate") {
        let name = spec.as_str().or_else(|| spec.get("fn").and_then(Value::as_str)).unwrap_or("");
        if !registry.rules.contains_key(name) {
            return Err(schema_err(&format!("{at}/x-ui-validate"), format!("no rule named {name:?} is registered")));
        }
    }
    if let Some(name) = s.get("x-ui-disabledDates").and_then(Value::as_str) {
        if !registry.dates.contains_key(name) {
            return Err(schema_err(&format!("{at}/x-ui-disabledDates"), format!("no dates function named {name:?} is registered")));
        }
    }
    for key in ["x-ui-visibleWhen", "x-ui-requiredWhen", "x-ui-readonlyWhen"] {
        if let Some(c) = s.get(key) {
            check_condition(c, &format!("{at}/{key}"), registry)?;
        }
    }
    if let Some(steps) = s.get("x-ui-steps").and_then(Value::as_array) {
        for (i, step) in steps.iter().enumerate() {
            if let Some(c) = step.get("visibleWhen") {
                check_condition(c, &format!("{at}/x-ui-steps/{i}/visibleWhen"), registry)?;
            }
        }
    }
    for key in ["properties", "$defs"] {
        if let Some(props) = s.get(key).and_then(Value::as_object) {
            for (name, sub) in props {
                prepare(root, sub, &format!("{at}/{key}/{}", escape_token(name)), registry, patterns, depth + 1)?;
            }
        }
    }
    for key in ["items", "additionalProperties"] {
        if let Some(sub) = s.get(key) {
            prepare(root, sub, &format!("{at}/{key}"), registry, patterns, depth + 1)?;
        }
    }
    Ok(())
}

fn check_condition(c: &Value, at: &str, registry: &UiRegistry) -> Result<(), SchemaError> {
    if let Some(name) = c.get("fn").and_then(Value::as_str) {
        if !registry.predicates.contains_key(name) {
            return Err(schema_err(at, format!("no predicate named {name:?} is registered")));
        }
    } else if !CONDITION_OPS.iter().any(|op| c.get(op).is_some()) {
        return Err(schema_err(at, format!("condition has no comparison ({})", CONDITION_OPS.join(", "))));
    }
    Ok(())
}

/// An ECMAScript (`u` flag) pattern as a Rust regex with the same meaning.
///
/// Under the `u` flag `\d`, `\w` (and `\D`, `\W`) are ASCII in ECMAScript but
/// Unicode in Rust, so they are spelled out as ASCII classes. Constructs Rust's
/// engine does not have — lookaround, backreferences — are refused rather than
/// approximated.
fn ecma_regex(p: &str) -> Result<Regex, String> {
    let mut out = String::with_capacity(p.len() + 16);
    let mut chars = p.chars().peekable();
    let mut in_class = false;
    while let Some(c) = chars.next() {
        match c {
            '\\' => {
                let Some(n) = chars.next() else { return Err("pattern ends with a lone backslash".into()) };
                let class = match n {
                    'd' => Some("0-9"),
                    'w' => Some("A-Za-z0-9_"),
                    'D' => Some("^0-9"),
                    'W' => Some("^A-Za-z0-9_"),
                    _ => None,
                };
                match (class, in_class) {
                    (Some(c), false) => out.push_str(&format!("[{c}]")),
                    // Rust allows a nested class inside a class: `[[0-9]a]`.
                    (Some(c), true) => out.push_str(&format!("[{c}]")),
                    (None, _) if n.is_ascii_digit() && n != '0' => {
                        return Err(format!("backreference \\{n} is not supported"));
                    }
                    (None, _) if n == 'k' && chars.peek() == Some(&'<') => {
                        return Err("named backreference is not supported".into());
                    }
                    (None, _) => {
                        out.push('\\');
                        out.push(n);
                    }
                }
            }
            '[' if !in_class => {
                in_class = true;
                out.push('[');
                // A literal `]` or `^]` right after the opening bracket.
                if chars.peek() == Some(&'^') {
                    out.push(chars.next().unwrap_or('^'));
                }
                if chars.peek() == Some(&']') {
                    chars.next();
                    out.push_str("\\]");
                }
            }
            '[' => out.push_str("\\["),
            ']' if in_class => {
                in_class = false;
                out.push(']');
            }
            '(' if !in_class && chars.peek() == Some(&'?') => {
                let mut ahead = chars.clone();
                ahead.next();
                match (ahead.next(), ahead.next()) {
                    (Some('=' | '!'), _) | (Some('<'), Some('=' | '!')) => return Err("lookaround is not supported".into()),
                    (Some('<'), _) => {
                        // `(?<name>…)` — Rust spells it `(?P<name>…)`.
                        chars.next();
                        out.push_str("(?P");
                    }
                    _ => out.push('('),
                }
            }
            c => out.push(c),
        }
    }
    Regex::new(&out).map_err(|e| format!("pattern does not compile: {e}"))
}

// --- running -------------------------------------------------------------------

struct Run<'a> {
    v: &'a UiValidator,
    root: &'a Value,
    errors: Vec<UiError>,
}

fn params(pairs: &[(&str, Value)]) -> Option<Map<String, Value>> {
    Some(pairs.iter().map(|(k, v)| ((*k).to_string(), v.clone())).collect())
}

impl Run<'_> {
    fn add(&mut self, path: &str, code: &str, params: Option<Map<String, Value>>) {
        self.errors.push(UiError { path: path.to_string(), code: code.to_string(), params });
    }

    fn ref_value(&self, v: Option<&Value>) -> Option<Value> {
        match v {
            Some(Value::Object(o)) if o.contains_key("$field") => {
                o.get("$field").and_then(Value::as_str).and_then(|p| get_at(self.root, p)).cloned()
            }
            other => other.cloned(),
        }
    }

    fn node(&mut self, schema: &Value, value: Option<&Value>, path: &str, depth: usize) {
        // Checked in `prepare`; a cycle of `$ref`s ends here rather than overflowing.
        if depth > 64 {
            return;
        }
        let Some(value) = value else { return };
        let Some(s) = schema.as_object() else { return };
        if let Some(target) = s.get("$ref").and_then(Value::as_str).and_then(|r| resolve(&self.v.schema, r)) {
            self.node(target, Some(value), path, depth + 1);
        }

        let have = json_type(value);
        if let Some(want) = s.get("type") {
            let wants: Vec<&str> = match want {
                Value::Array(a) => a.iter().filter_map(Value::as_str).collect(),
                Value::String(t) => vec![t.as_str()],
                _ => Vec::new(),
            };
            // A value of the wrong type reports only `type`: nothing else is checked on it.
            if !wants.iter().any(|w| *w == have || (*w == "number" && have == "integer")) {
                self.add(path, "type", params(&[("type", want.clone())]));
                return;
            }
        }
        if let Some(options) = s.get("enum").and_then(Value::as_array) {
            if !options.iter().any(|e| json_equal(e, value)) {
                self.add(path, "enum", params(&[("enum", Value::Array(options.clone()))]));
            }
        }
        if let Some(c) = s.get("const") {
            if !json_equal(c, value) {
                self.add(path, "const", params(&[("const", c.clone())]));
            }
        }
        match value {
            Value::String(v) => self.string(s, v, path),
            Value::Number(n) => {
                if let Some(v) = n.as_f64() {
                    self.number(s, v, path);
                }
            }
            Value::Object(o) => self.object(s, o, path, depth),
            Value::Array(a) => self.array(s, a, path, depth),
            _ => {}
        }
        if s.contains_key("x-ui-range") {
            self.range(s, value, path);
        }
        if s.contains_key("x-ui-disabledDates") {
            self.disabled_dates(s, value, path);
        }
        if s.contains_key("x-ui-validate") {
            self.rule(s, value, path);
        }
    }

    fn string(&mut self, s: &Map<String, Value>, v: &str, path: &str) {
        // Lengths count Unicode code points: one emoji is one character.
        let length = v.chars().count() as f64;
        if let Some(min) = s.get("minLength").filter(|m| m.as_f64().is_some_and(|m| length < m)) {
            self.add(path, "minLength", params(&[("minLength", min.clone())]));
        }
        if let Some(max) = s.get("maxLength").filter(|m| m.as_f64().is_some_and(|m| length > m)) {
            self.add(path, "maxLength", params(&[("maxLength", max.clone())]));
        }
        if let Some(p) = s.get("pattern").and_then(Value::as_str) {
            if self.v.patterns.get(p).is_some_and(|re| !re.is_match(v)) {
                self.add(path, "pattern", params(&[("pattern", Value::from(p))]));
            }
        }
        if let Some(f) = s.get("format").and_then(Value::as_str) {
            if !format_ok(f, v) {
                self.add(path, "format", params(&[("format", Value::from(f))]));
            }
        }
    }

    fn number(&mut self, s: &Map<String, Value>, v: f64, path: &str) {
        let num = |k: &str| s.get(k).and_then(|x| x.as_f64().map(|f| (f, x.clone())));
        if let Some((_, raw)) = num("minimum").filter(|(m, _)| v < *m) {
            self.add(path, "minimum", params(&[("minimum", raw)]));
        }
        if let Some((_, raw)) = num("maximum").filter(|(m, _)| v > *m) {
            self.add(path, "maximum", params(&[("maximum", raw)]));
        }
        if let Some((_, raw)) = num("exclusiveMinimum").filter(|(m, _)| v <= *m) {
            self.add(path, "exclusiveMinimum", params(&[("exclusiveMinimum", raw)]));
        }
        if let Some((_, raw)) = num("exclusiveMaximum").filter(|(m, _)| v >= *m) {
            self.add(path, "exclusiveMaximum", params(&[("exclusiveMaximum", raw)]));
        }
        if let Some((m, raw)) = num("multipleOf") {
            let q = v / m;
            // 0.3 / 0.1 is 2.9999999999999996: allow the rounding of binary fractions.
            if (q - q.round()).abs() > 1e-9 * q.abs().max(1.0) {
                self.add(path, "multipleOf", params(&[("multipleOf", raw)]));
            }
        }
    }

    fn object(&mut self, s: &Map<String, Value>, v: &Map<String, Value>, path: &str, depth: usize) {
        let empty = Map::new();
        let props = s.get("properties").and_then(Value::as_object).unwrap_or(&empty);
        let required: Vec<&str> = s.get("required").and_then(Value::as_array).map(|r| r.iter().filter_map(Value::as_str).collect()).unwrap_or_default();
        let skipped = self.skipped_fields(s);
        let mut hidden: Vec<&str> = Vec::new();
        for (name, sub) in props {
            let at = format!("{path}/{}", escape_token(name));
            // A field whose `x-ui-visibleWhen` is false (or in a skipped wizard step) is
            // not required, not validated, and not an extra key.
            let visible = sub.get("x-ui-visibleWhen").map_or(true, |c| self.evaluate(c));
            if skipped.iter().any(|f| f == name) || !visible {
                hidden.push(name);
                continue;
            }
            let needed = required.contains(&name.as_str()) || sub.get("x-ui-requiredWhen").is_some_and(|c| self.evaluate(c));
            if needed && missing(v.get(name)) {
                self.add(&at, "required", None);
                continue;
            }
            self.node(sub, v.get(name), &at, depth + 1);
        }
        for name in &required {
            if !props.contains_key(*name) && missing(v.get(*name)) {
                self.add(&format!("{path}/{}", escape_token(name)), "required", None);
            }
        }
        match s.get("additionalProperties") {
            None | Some(Value::Bool(true)) => {}
            Some(extra) => {
                for (name, item) in v {
                    if props.contains_key(name) || hidden.contains(&name.as_str()) {
                        continue;
                    }
                    let at = format!("{path}/{}", escape_token(name));
                    if extra == &Value::Bool(false) {
                        self.add(&at, "additionalProperties", params(&[("additionalProperties", Value::Bool(false))]));
                    } else {
                        self.node(extra, Some(item), &at, depth + 1);
                    }
                }
            }
        }
        let count = v.len() as f64;
        if let Some(min) = s.get("minProperties").filter(|m| m.as_f64().is_some_and(|m| count < m)) {
            self.add(path, "minProperties", params(&[("minProperties", min.clone())]));
        }
        if let Some(max) = s.get("maxProperties").filter(|m| m.as_f64().is_some_and(|m| count > m)) {
            self.add(path, "maxProperties", params(&[("maxProperties", max.clone())]));
        }
    }

    /// Fields in an `x-ui-steps` step whose `visibleWhen` is false.
    fn skipped_fields(&self, s: &Map<String, Value>) -> Vec<String> {
        let mut out = Vec::new();
        for step in s.get("x-ui-steps").and_then(Value::as_array).into_iter().flatten() {
            if step.get("visibleWhen").is_some_and(|c| !self.evaluate(c)) {
                let fields = step.get("fields").and_then(Value::as_array).into_iter().flatten();
                out.extend(fields.filter_map(Value::as_str).map(str::to_string));
            }
        }
        out
    }

    fn array(&mut self, s: &Map<String, Value>, v: &[Value], path: &str, depth: usize) {
        let len = v.len() as f64;
        if let Some(min) = s.get("minItems").filter(|m| m.as_f64().is_some_and(|m| len < m)) {
            self.add(path, "minItems", params(&[("minItems", min.clone())]));
        }
        if let Some(max) = s.get("maxItems").filter(|m| m.as_f64().is_some_and(|m| len > m)) {
            self.add(path, "maxItems", params(&[("maxItems", max.clone())]));
        }
        // Each repeat is reported at its own index; `1` and `1.0` are equal.
        if s.get("uniqueItems") == Some(&Value::Bool(true)) {
            for j in 1..v.len() {
                if v[..j].iter().any(|x| json_equal(x, &v[j])) {
                    self.add(&format!("{path}/{j}"), "uniqueItems", params(&[("uniqueItems", Value::Bool(true))]));
                }
            }
        }
        if let Some(items) = s.get("items") {
            for (i, item) in v.iter().enumerate() {
                self.node(items, Some(item), &format!("{path}/{i}"), depth + 1);
            }
        }
    }

    fn range(&mut self, s: &Map<String, Value>, v: &Value, path: &str) {
        let Value::Object(o) = v else {
            self.add(path, "type", params(&[("type", Value::from("object"))]));
            return;
        };
        let r = s.get("x-ui-range").and_then(Value::as_object).cloned().unwrap_or_default();
        let (from, to) = (o.get("from"), o.get("to"));
        if !truthy(r.get("openEnded")) {
            if missing(from) {
                self.add(&format!("{path}/from"), "required", None);
            }
            if missing(to) {
                self.add(&format!("{path}/to"), "required", None);
            }
        }
        if s.get("format").and_then(Value::as_str) == Some("time") {
            return self.time_range(&r, from, to, path);
        }
        let (f, t) = (instant(from), instant(to));
        if !missing(from) && f.is_nan() {
            self.add(&format!("{path}/from"), "format", params(&[("format", Value::from("date-time"))]));
        }
        if !missing(to) && t.is_nan() {
            self.add(&format!("{path}/to"), "format", params(&[("format", Value::from("date-time"))]));
        }
        if !f.is_nan() && !t.is_nan() {
            if f > t {
                self.add(path, "x-ui-range", params(&[("rule", Value::from("order"))]));
            } else if let Some(span) = r.get("maxSpanDays").filter(|m| m.as_f64().is_some_and(|m| (t - f) / DAY_MS > m)) {
                self.add(path, "x-ui-range", params(&[("rule", Value::from("maxSpanDays")), ("maxSpanDays", span.clone())]));
            }
        }
        let (min_v, max_v) = (self.ref_value(r.get("min")), self.ref_value(r.get("max")));
        let (min, max) = (instant(min_v.as_ref()), instant(max_v.as_ref()));
        if !min.is_nan() && !f.is_nan() && f < min {
            self.add(&format!("{path}/from"), "x-ui-range", params(&[("rule", Value::from("min")), ("min", min_v.unwrap_or(Value::Null))]));
        }
        if !max.is_nan() && !t.is_nan() && t > max {
            self.add(&format!("{path}/to"), "x-ui-range", params(&[("rule", Value::from("max")), ("max", max_v.unwrap_or(Value::Null))]));
        }
    }

    /// Times of one day; with `overnight`, `to` before `from` runs past midnight.
    fn time_range(&mut self, r: &Map<String, Value>, from: Option<&Value>, to: Option<&Value>, path: &str) {
        let (f, t) = (minutes(from), minutes(to));
        if !missing(from) && f.is_nan() {
            self.add(&format!("{path}/from"), "format", params(&[("format", Value::from("time"))]));
        }
        if !missing(to) && t.is_nan() {
            self.add(&format!("{path}/to"), "format", params(&[("format", Value::from("time"))]));
        }
        if !truthy(r.get("overnight")) && f > t {
            self.add(path, "x-ui-range", params(&[("rule", Value::from("order"))]));
        }
        let (min_v, max_v) = (self.ref_value(r.get("min")), self.ref_value(r.get("max")));
        if f < minutes(min_v.as_ref()) {
            self.add(&format!("{path}/from"), "x-ui-range", params(&[("rule", Value::from("min")), ("min", min_v.unwrap_or(Value::Null))]));
        }
        if t > minutes(max_v.as_ref()) {
            self.add(&format!("{path}/to"), "x-ui-range", params(&[("rule", Value::from("max")), ("max", max_v.unwrap_or(Value::Null))]));
        }
    }

    /// A date, or the days a date range touches at its ends (its `from`, and the day
    /// before its `to` — the range is half-open), must not be blocked.
    fn disabled_dates(&mut self, s: &Map<String, Value>, v: &Value, path: &str) {
        let name = s.get("x-ui-disabledDates").and_then(Value::as_str).unwrap_or("");
        let Some(blocked) = self.v.registry.dates.get(name).cloned() else { return };
        let check = |run: &mut Self, day: Option<&str>, at: &str| {
            if let Some(day) = day.filter(|d| is_day(d)) {
                if blocked(day) {
                    run.add(at, "x-ui-disabledDates", params(&[("date", Value::from(day))]));
                }
            }
        };
        if !s.contains_key("x-ui-range") {
            return check(self, v.as_str(), path);
        }
        let Value::Object(o) = v else { return };
        if s.get("format").and_then(Value::as_str) == Some("time") {
            return;
        }
        check(self, o.get("from").and_then(Value::as_str), &format!("{path}/from"));
        if let Some(to) = o.get("to").and_then(Value::as_str).filter(|d| is_day(d)) {
            let last = day_before(to);
            check(self, last.as_deref(), &format!("{path}/to"));
        }
    }

    fn rule(&mut self, s: &Map<String, Value>, v: &Value, path: &str) {
        let spec = &s["x-ui-validate"];
        let name = spec.as_str().or_else(|| spec.get("fn").and_then(Value::as_str)).unwrap_or("");
        let Some(rule) = self.v.registry.rules.get(name).cloned() else { return };
        let at = spec.get("fields").and_then(Value::as_array).and_then(|f| f.first()).and_then(Value::as_str).unwrap_or(path).to_string();
        let ctx = RuleContext { path, root: self.root };
        for e in rule(v, &ctx) {
            let mut p = Map::new();
            p.insert("rule".into(), Value::from(name));
            p.extend(e.params);
            let (path, code) = (e.path.unwrap_or_else(|| at.clone()), e.code.unwrap_or_else(|| "x-ui-validate".into()));
            self.add(&path, &code, Some(p));
        }
    }

    fn evaluate(&self, cond: &Value) -> bool {
        evaluate(cond, self.root, &self.v.registry)
    }
}

// --- conditions ------------------------------------------------------------------

const CONDITION_OPS: [&str; 10] = ["eq", "ne", "in", "notIn", "empty", "notEmpty", "gt", "gte", "lt", "lte"];

/// Evaluate a `*When` condition against the whole document. Comparisons with a value
/// of another type, or with a missing value (except `ne` / `notIn` / `empty`), are false.
fn evaluate(cond: &Value, root: &Value, registry: &UiRegistry) -> bool {
    if let Some(name) = cond.get("fn").and_then(Value::as_str) {
        return registry.predicates.get(name).is_some_and(|p| p(root));
    }
    let value = cond.get("$field").and_then(Value::as_str).and_then(|p| get_at(root, p));
    let Some(op) = CONDITION_OPS.iter().find(|op| cond.get(**op).is_some()) else { return false };
    let arg = &cond[*op];
    let eq = |a: &Value| value.is_some_and(|v| json_equal(v, a));
    match *op {
        "eq" => eq(arg),
        "ne" => !eq(arg),
        "in" => arg.as_array().is_some_and(|a| a.iter().any(eq)),
        "notIn" => arg.as_array().is_some_and(|a| !a.iter().any(eq)),
        "empty" => is_empty(value) == (arg != &Value::Bool(false)),
        "notEmpty" => !is_empty(value) == (arg != &Value::Bool(false)),
        _ => {
            let order = match (value, arg) {
                (Some(Value::Number(a)), Value::Number(b)) => a.as_f64().zip(b.as_f64()).and_then(|(a, b)| a.partial_cmp(&b)),
                // ISO dates and times compare as text.
                (Some(Value::String(a)), Value::String(b)) => Some(utf16_cmp(a, b)),
                _ => None,
            };
            order.is_some_and(|o| match *op {
                "gt" => o.is_gt(),
                "gte" => o.is_ge(),
                "lt" => o.is_lt(),
                _ => o.is_le(),
            })
        }
    }
}

/// JavaScript compares strings by UTF-16 code units.
fn utf16_cmp(a: &str, b: &str) -> std::cmp::Ordering {
    a.encode_utf16().cmp(b.encode_utf16())
}

/// Missing, `null`, `""`, `[]` or `{}`.
fn is_empty(v: Option<&Value>) -> bool {
    match v {
        None | Some(Value::Null) => true,
        Some(Value::String(s)) => s.is_empty(),
        Some(Value::Array(a)) => a.is_empty(),
        Some(Value::Object(o)) => o.is_empty(),
        _ => false,
    }
}

/// `required` fails for a missing key, `null` and `""` (`0`, `false`, `" "` are values).
fn missing(v: Option<&Value>) -> bool {
    matches!(v, None | Some(Value::Null)) || v.and_then(Value::as_str) == Some("")
}

/// JavaScript truthiness of a schema flag.
fn truthy(v: Option<&Value>) -> bool {
    match v {
        None | Some(Value::Null) | Some(Value::Bool(false)) => false,
        Some(Value::Number(n)) => n.as_f64().is_some_and(|f| f != 0.0),
        Some(Value::String(s)) => !s.is_empty(),
        _ => true,
    }
}

/// Deep JSON equality, key order ignored, numbers by value (`1 == 1.0`).
fn json_equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => x.as_f64() == y.as_f64(),
        (Value::Array(x), Value::Array(y)) => x.len() == y.len() && x.iter().zip(y).all(|(a, b)| json_equal(a, b)),
        (Value::Object(x), Value::Object(y)) => x.len() == y.len() && x.iter().all(|(k, v)| y.get(k).is_some_and(|w| json_equal(v, w))),
        _ => a == b,
    }
}

/// The JSON type, with whole numbers (`2`, `2.0`) reported as `integer`.
fn json_type(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
        Value::Number(n) => match n.as_f64() {
            Some(f) if f.fract() == 0.0 => "integer",
            _ => "number",
        },
    }
}

// --- pointers --------------------------------------------------------------------

fn escape_token(t: &str) -> String {
    t.replace('~', "~0").replace('/', "~1")
}

/// The value at JSON Pointer `pointer` in `doc`.
fn get_at<'v>(doc: &'v Value, pointer: &str) -> Option<&'v Value> {
    if pointer.is_empty() {
        return Some(doc);
    }
    let mut cur = doc;
    for token in pointer.strip_prefix('/')?.split('/') {
        let token = token.replace("~1", "/").replace("~0", "~");
        cur = match cur {
            Value::Array(a) => {
                let canonical = token == "0" || (!token.starts_with('0') && !token.is_empty() && token.bytes().all(|b| b.is_ascii_digit()));
                if !canonical {
                    return None;
                }
                a.get(token.parse::<usize>().ok()?)?
            }
            Value::Object(o) => o.get(&token)?,
            _ => return None,
        };
    }
    Some(cur)
}

/// A local `$ref` (`#/$defs/x`) in `root`.
fn resolve<'v>(root: &'v Value, r: &str) -> Option<&'v Value> {
    get_at(root, r.strip_prefix('#')?).filter(|t| t.is_object())
}

// --- formats and times -------------------------------------------------------------

const DAY_MS: f64 = 86_400_000.0;

fn digits(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

/// `YYYY-MM-DD` shape.
fn is_day(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() == 10 && b[4] == b'-' && b[7] == b'-' && digits(&s[..4]) && digits(&s[5..7]) && digits(&s[8..])
}

fn ymd(s: &str) -> (i64, i64, i64) {
    (s[..4].parse().unwrap_or(0), s[5..7].parse().unwrap_or(0), s[8..10].parse().unwrap_or(0))
}

fn days_in_month(y: i64, m: i64) -> i64 {
    match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if (y % 4 == 0 && y % 100 != 0) || y % 400 == 0 => 29,
        2 => 28,
        _ => 0,
    }
}

/// A real calendar day.
fn valid_date(s: &str) -> bool {
    let (y, m, d) = ymd(s);
    (1..=12).contains(&m) && d >= 1 && d <= days_in_month(y, m)
}

/// Days since 1970-01-01 of a civil date (proleptic Gregorian).
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

fn day_before(day: &str) -> Option<String> {
    let (y, m, d) = ymd(day);
    let (y, m, d) = civil_from_days(days_from_civil(y, m, d) - 1);
    Some(format!("{y:04}-{m:02}-{d:02}"))
}

fn is_time(s: &str) -> bool {
    let b = s.as_bytes();
    let hm = |b: &[u8]| b.len() == 5 && b[2] == b':' && digits(&s[..2]) && digits(&s[3..5]) && &s[..2] <= "23" && &s[3..5] <= "59";
    match b.len() {
        5 => hm(b),
        8 => hm(&b[..5]) && b[5] == b':' && digits(&s[6..8]) && &s[6..8] <= "59",
        _ => false,
    }
}

fn is_date_time(s: &str) -> bool {
    // YYYY-MM-DDTHH:MM:SS(.fraction up to 9)Z
    if s.len() < 20 || !s.ends_with('Z') || s.as_bytes()[10] != b'T' {
        return false;
    }
    let (day, rest) = (&s[..10], &s[11..s.len() - 1]);
    let (clock, fraction) = rest.split_once('.').map_or((rest, None), |(c, f)| (c, Some(f)));
    is_day(day) && valid_date(day) && clock.len() == 8 && is_time(clock) && fraction.map_or(true, |f| f.len() <= 9 && digits(f))
}

fn format_ok(format: &str, s: &str) -> bool {
    match format {
        // ^[^\s@]+@[^\s@]+\.[^\s@]+$
        "email" => {
            let part = |p: &str| !p.is_empty() && !p.chars().any(|c| c == '@' || is_js_space(c));
            s.split_once('@').is_some_and(|(local, domain)| {
                part(local)
                    && domain.char_indices().any(|(i, c)| c == '.' && part(&domain[..i]) && part(&domain[i + 1..]))
                    && !domain.contains('@')
            })
        }
        "date" => is_day(s) && valid_date(s),
        "time" => is_time(s),
        "date-time" => is_date_time(s),
        // ^[A-Za-z][A-Za-z0-9+.-]*:\S+$
        "uri" => s.split_once(':').is_some_and(|(scheme, rest)| {
            let mut c = scheme.chars();
            c.next().is_some_and(|f| f.is_ascii_alphabetic())
                && c.all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '+' | '.' | '-'))
                && !rest.is_empty()
                && !rest.chars().any(is_js_space)
        }),
        "uuid" => {
            let b = s.as_bytes();
            b.len() == 36
                && b.iter().enumerate().all(|(i, c)| if matches!(i, 8 | 13 | 18 | 23) { *c == b'-' } else { c.is_ascii_hexdigit() })
        }
        _ => true,
    }
}

/// ECMAScript `\s`: Unicode white space plus the line terminators and BOM.
fn is_js_space(c: char) -> bool {
    c.is_whitespace() || c == '\u{feff}'
}

/// `"14:30"` / `"14:30:15"` as minutes after midnight; NaN when it is not a time.
fn minutes(v: Option<&Value>) -> f64 {
    match v.and_then(Value::as_str).filter(|s| is_time(s)) {
        Some(s) => {
            let n = |r: std::ops::Range<usize>| s[r].parse::<f64>().unwrap_or(0.0);
            n(0..2) * 60.0 + n(3..5) + if s.len() == 8 { n(6..8) / 60.0 } else { 0.0 }
        }
        None => f64::NAN,
    }
}

/// Milliseconds of a date (`YYYY-MM-DD`, UTC midnight) or an ISO date-time with `Z`
/// or an offset; NaN when it is neither.
fn instant(v: Option<&Value>) -> f64 {
    let Some(s) = v.and_then(Value::as_str) else { return f64::NAN };
    if is_day(s) {
        return if valid_date(s) { day_ms(s) } else { f64::NAN };
    }
    if s.len() < 16 || s.as_bytes()[10] != b'T' || !is_day(&s[..10]) || !valid_date(&s[..10]) {
        return f64::NAN;
    }
    let rest = &s[11..];
    let (clock, offset_ms) = if let Some(c) = rest.strip_suffix('Z') {
        (c, 0.0)
    } else if rest.len() > 6 && matches!(rest.as_bytes()[rest.len() - 6], b'+' | b'-') {
        let (c, off) = rest.split_at(rest.len() - 6);
        if !(off.as_bytes()[3] == b':' && digits(&off[1..3]) && digits(&off[4..])) {
            return f64::NAN;
        }
        let mins = off[1..3].parse::<f64>().unwrap_or(0.0) * 60.0 + off[4..].parse::<f64>().unwrap_or(0.0);
        (c, if off.starts_with('+') { mins } else { -mins } * 60_000.0)
    } else {
        return f64::NAN;
    };
    let (hms, fraction) = clock.split_once('.').map_or((clock, ""), |(c, f)| (c, f));
    if !is_time(hms) || !(fraction.is_empty() || digits(fraction)) {
        return f64::NAN;
    }
    let n = |r: std::ops::Range<usize>| hms.get(r).and_then(|x| x.parse::<f64>().ok()).unwrap_or(0.0);
    let ms = if fraction.is_empty() { 0.0 } else { format!("0.{fraction}").parse::<f64>().unwrap_or(0.0) * 1000.0 };
    day_ms(&s[..10]) + (n(0..2) * 3600.0 + n(3..5) * 60.0 + n(6..8)) * 1000.0 + ms.floor() - offset_ms
}

fn day_ms(s: &str) -> f64 {
    let (y, m, d) = ymd(s);
    days_from_civil(y, m, d) as f64 * DAY_MS
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ecmascript_classes_are_ascii_and_unsupported_constructs_are_refused() {
        let re = ecma_regex(r"^\d+$").unwrap();
        assert!(re.is_match("123") && !re.is_match("١٢٣"), "\\d is ASCII under the u flag");
        assert!(ecma_regex(r"^[\w-]+$").unwrap().is_match("a_b-9"));
        assert!(!ecma_regex(r"^\w$").unwrap().is_match("é"));
        assert!(ecma_regex(r"^\p{L}+$").unwrap().is_match("Đà"));
        assert!(ecma_regex(r"(?<year>\d{4})").unwrap().is_match("2026"));
        assert!(ecma_regex(r"a(?=b)").is_err());
        assert!(ecma_regex(r"(a)\1").is_err());
    }

    #[test]
    fn civil_dates_round_trip_and_step_back_over_month_and_year_ends() {
        assert_eq!(day_before("2026-03-01").as_deref(), Some("2026-02-28"));
        assert_eq!(day_before("2024-03-01").as_deref(), Some("2024-02-29"));
        assert_eq!(day_before("2027-01-01").as_deref(), Some("2026-12-31"));
        assert_eq!(civil_from_days(days_from_civil(1970, 1, 1)), (1970, 1, 1));
    }

    #[test]
    fn instants_match_javascript_date_parse() {
        let at = |s: &str| instant(Some(&Value::from(s)));
        assert_eq!(at("1970-01-02"), DAY_MS);
        assert_eq!(at("1970-01-01T00:00:01.5Z"), 1500.0);
        assert_eq!(at("1970-01-01T07:00:00+07:00"), 0.0);
        assert!(at("2026-02-30").is_nan() && at("soon").is_nan());
    }
}
