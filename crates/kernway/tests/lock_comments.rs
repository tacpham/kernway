//! KEP-0010's rule, checked: a `Mutex` or `RwLock` declared in a framework
//! crate's non-test code says, in a comment next to it, why it is off the
//! request path (or why its contention is harmless). Shared state on the
//! request path uses `PerShard` / `SharedMap` instead.
//!
//! A declaration is a field, a `static` or a `type` naming the lock; function
//! signatures and locals are not. The comment is on the line or within the
//! three lines above it.

use std::path::{Path, PathBuf};

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else { return };
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if path.is_dir() {
            // Tests, benches and examples are not framework code; the SQLite
            // amalgamation is C.
            if !matches!(name.as_ref(), "tests" | "benches" | "examples" | "sqlite" | "target") {
                rust_files(&path, out);
            }
        } else if name.ends_with(".rs") {
            out.push(path);
        }
    }
}

/// Whether `line` declares a lock (rather than taking or returning one).
fn declares_lock(line: &str) -> bool {
    let code = line.split("//").next().unwrap_or("").trim();
    if !(code.contains("Mutex<") || code.contains("RwLock<")) {
        return false;
    }
    if code.starts_with("fn ") || code.contains(" fn ") || code.starts_with("pub fn") || code.contains("->") || code.contains('|') {
        return false;
    }
    if code.starts_with("let ") || code.starts_with("use ") {
        return false;
    }
    let code = ["pub(crate) ", "pub(super) ", "pub "].iter().fold(code, |c, v| c.strip_prefix(v).unwrap_or(c));
    code.starts_with("static ")
        || code.starts_with("type ")
        || code.contains("struct ")
        || code.split_once(':').is_some_and(|(name, _)| {
            let name = name.trim_start_matches("pub(crate) ").trim_start_matches("pub ");
            !name.is_empty() && name.chars().all(|c| c.is_alphanumeric() || c == '_')
        })
}

#[test]
fn every_lock_in_framework_code_says_why_it_is_off_the_request_path() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut files = Vec::new();
    rust_files(crates, &mut files);
    assert!(files.len() > 100, "found only {} files under {}", files.len(), crates.display());
    let mut missing = Vec::new();
    for file in &files {
        let text = std::fs::read_to_string(file).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        // Unit tests sit at the end of a file, after `#[cfg(test)]`.
        let end = lines.iter().position(|l| l.starts_with("#[cfg(test)]")).unwrap_or(lines.len());
        for (i, line) in lines[..end].iter().enumerate() {
            if line.trim_start().starts_with("//") || !declares_lock(line) {
                continue;
            }
            let commented = lines[i.saturating_sub(3)..=i].iter().any(|l| l.contains("//"));
            if !commented {
                missing.push(format!("{}:{}: {}", file.strip_prefix(crates).unwrap().display(), i + 1, line.trim()));
            }
        }
    }
    assert!(
        missing.is_empty(),
        "locks without a comment saying why they are off the request path (KEP-0010):\n{}",
        missing.join("\n")
    );
}
