//! `kernway build`: one release directory, then its tarball.
//!
//! ```text
//! target/kernway/joypos-1.4.2+3f9c2ab/
//!   bin/joypos
//!   static/ db/ config/      (app.include, copied as they are)
//!   manifest.toml            name, release, version, git, built
//!   SHA256SUMS               every file, `sha256sum -c` format
//! target/kernway/joypos-1.4.2+3f9c2ab.tar.gz
//! ```

use std::path::{Path, PathBuf};
use std::process::Command;

use crate::config::Project;

/// Build and package; returns the tarball.
pub fn run(project: &Project) -> Result<PathBuf, String> {
    let version = package_version(project)?;
    let git = git_revision(&project.dir);
    let release = release_id(&version, git.as_deref());
    let binary = compile(project)?;

    let out = project.dir.join("target/kernway");
    let root = out.join(format!("{}-{release}", project.name));
    if root.exists() {
        std::fs::remove_dir_all(&root).map_err(|e| format!("{}: {e}", root.display()))?;
    }
    std::fs::create_dir_all(root.join("bin")).map_err(|e| e.to_string())?;
    let target = root.join("bin").join(&project.binary);
    std::fs::copy(&binary, &target).map_err(|e| format!("{}: {e}", binary.display()))?;
    for (from, to) in &project.include {
        let source = project.dir.join(from);
        if !source.exists() {
            return Err(format!("app.include: {} does not exist", source.display()));
        }
        copy_tree(&source, &root.join(to))?;
    }
    std::fs::write(
        root.join("manifest.toml"),
        format!(
            "name = \"{}\"\nrelease = \"{release}\"\nversion = \"{version}\"\ngit = \"{}\"\nbinary = \"bin/{}\"\nbuilt = \"{}\"\n",
            project.name,
            git.as_deref().unwrap_or(""),
            project.binary,
            now_utc()
        ),
    )
    .map_err(|e| e.to_string())?;
    let sums = checksums(&root)?;
    std::fs::write(root.join("SHA256SUMS"), sums).map_err(|e| e.to_string())?;

    let tarball = out.join(format!("{}-{release}.tar.gz", project.name));
    let status = Command::new("tar")
        .env("COPYFILE_DISABLE", "1") // macOS: no ._ resource-fork files in the archive
        .arg("--no-xattrs") // no macOS provenance attributes for a Linux tar to warn about
        .arg("-czf")
        .arg(&tarball)
        .arg("-C")
        .arg(&out)
        .arg(root.file_name().unwrap())
        .status()
        .map_err(|e| format!("tar: {e}"))?;
    if !status.success() {
        return Err(format!("tar exited with {status}"));
    }
    println!("built {} ({})", tarball.display(), human(std::fs::metadata(&tarball).map(|m| m.len()).unwrap_or(0)));
    Ok(tarball)
}

/// `<version>+<sha>`, `.dirty` when the tree has uncommitted changes:
/// the id says exactly what is running.
pub fn release_id(version: &str, git: Option<&str>) -> String {
    match git {
        Some(rev) => format!("{version}+{rev}"),
        None => version.to_string(),
    }
}

/// The version of the package that owns the bin target.
fn package_version(project: &Project) -> Result<String, String> {
    let out = Command::new("cargo")
        .args(["metadata", "--no-deps", "--format-version", "1"])
        .current_dir(&project.dir)
        .output()
        .map_err(|e| format!("cargo metadata: {e}"))?;
    if !out.status.success() {
        return Err(format!("cargo metadata: {}", String::from_utf8_lossy(&out.stderr)));
    }
    let meta: serde_json::Value = serde_json::from_slice(&out.stdout).map_err(|e| e.to_string())?;
    meta["packages"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|p| p["targets"].as_array().into_iter().flatten().any(|t| t["name"] == project.binary.as_str() && t["kind"].as_array().is_some_and(|k| k.iter().any(|k| k == "bin"))))
        .and_then(|p| p["version"].as_str().map(str::to_string))
        .ok_or_else(|| format!("no package has a bin target `{}`", project.binary))
}

fn git_revision(dir: &Path) -> Option<String> {
    let rev = Command::new("git").args(["rev-parse", "--short", "HEAD"]).current_dir(dir).output().ok()?;
    if !rev.status.success() {
        return None;
    }
    let mut rev = String::from_utf8_lossy(&rev.stdout).trim().to_string();
    let dirty = Command::new("git").args(["status", "--porcelain"]).current_dir(dir).output().ok()?;
    if !dirty.stdout.is_empty() {
        rev.push_str(".dirty");
    }
    Some(rev)
}

/// `cargo build --release` here, or in `build.docker-image` for a Linux host.
fn compile(project: &Project) -> Result<PathBuf, String> {
    let Some(image) = &project.docker_image else {
        run_ok(Command::new("cargo").args(["build", "--release", "--bin", &project.binary]).current_dir(&project.dir))?;
        return Ok(target_dir(project).join("release").join(&project.binary));
    };
    let root = std::fs::canonicalize(&project.build_root).map_err(|e| format!("build.root: {e}"))?;
    let here = std::fs::canonicalize(&project.dir).map_err(|e| e.to_string())?;
    let rel = here.strip_prefix(&root).map_err(|_| "build.root must contain the project directory".to_string())?;
    let workdir = Path::new("/src").join(rel);
    let out = project.dir.join("target/kernway");
    std::fs::create_dir_all(&out).map_err(|e| e.to_string())?;
    let script = format!(
        "cargo build --release --bin {bin} && cp /cache/target/release/{bin} /out/{bin}.linux",
        bin = project.binary
    );
    run_ok(Command::new("docker").args(["run", "--rm"]).arg("-v").arg(format!("{}:/src", root.display())).args([
        "-v",
        &format!("{}:/usr/local/cargo/registry", project.registry_volume),
        "-v",
        &format!("{}:/cache", project.cache_volume),
        "-e",
        "CARGO_TARGET_DIR=/cache/target",
        "-e",
        "CARGO_INCREMENTAL=0",
    ])
    .arg("-v")
    .arg(format!("{}:/out", out.display()))
    .arg("-w")
    .arg(&workdir)
    .args([image.as_str(), "bash", "-c", &script]))?;
    Ok(out.join(format!("{}.linux", project.binary)))
}

fn target_dir(project: &Project) -> PathBuf {
    std::env::var_os("CARGO_TARGET_DIR").map_or_else(|| project.dir.join("target"), PathBuf::from)
}

fn run_ok(command: &mut Command) -> Result<(), String> {
    let status = command.status().map_err(|e| format!("{:?}: {e}", command.get_program()))?;
    status.success().then_some(()).ok_or_else(|| format!("{:?} exited with {status}", command.get_program()))
}

fn copy_tree(from: &Path, to: &Path) -> Result<(), String> {
    let meta = std::fs::metadata(from).map_err(|e| format!("{}: {e}", from.display()))?;
    if meta.is_file() {
        if let Some(parent) = to.parent() {
            std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        }
        std::fs::copy(from, to).map_err(|e| format!("{}: {e}", from.display()))?;
        return Ok(());
    }
    std::fs::create_dir_all(to).map_err(|e| e.to_string())?;
    for entry in std::fs::read_dir(from).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        let name = entry.file_name();
        if name.to_string_lossy().starts_with(".DS_Store") {
            continue;
        }
        copy_tree(&entry.path(), &to.join(name))?;
    }
    Ok(())
}

/// `<sha256>  <path>` for every file under `root`, sorted.
pub fn checksums(root: &Path) -> Result<String, String> {
    let mut files = Vec::new();
    walk(root, root, &mut files)?;
    files.sort();
    let mut out = String::new();
    for rel in files {
        let data = std::fs::read(root.join(&rel)).map_err(|e| e.to_string())?;
        let hash: String = kernway_codec::digest::sha256(&data).iter().map(|b| format!("{b:02x}")).collect();
        out.push_str(&format!("{hash}  {rel}\n"));
    }
    Ok(out)
}

fn walk(root: &Path, dir: &Path, out: &mut Vec<String>) -> Result<(), String> {
    for entry in std::fs::read_dir(dir).map_err(|e| e.to_string())? {
        let path = entry.map_err(|e| e.to_string())?.path();
        if path.is_dir() {
            walk(root, &path, out)?;
        } else if path.file_name().is_some_and(|n| n != "SHA256SUMS") {
            out.push(path.strip_prefix(root).unwrap().to_string_lossy().replace('\\', "/"));
        }
    }
    Ok(())
}

fn now_utc() -> String {
    let secs = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs());
    let (days, rest) = (secs / 86_400, secs % 86_400);
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days as i64 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z", rest / 3600, rest % 3600 / 60, rest % 60)
}

fn human(bytes: u64) -> String {
    format!("{:.1} MiB", bytes as f64 / 1_048_576.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_release_id_is_version_plus_revision() {
        assert_eq!(release_id("1.4.2", Some("3f9c2ab")), "1.4.2+3f9c2ab");
        assert_eq!(release_id("1.4.2", Some("3f9c2ab.dirty")), "1.4.2+3f9c2ab.dirty");
        assert_eq!(release_id("1.4.2", None), "1.4.2");
    }

    #[test]
    fn checksums_cover_every_file_in_sha256sum_format() {
        let root = std::env::temp_dir().join(format!("kw-sums-{}", std::process::id()));
        std::fs::create_dir_all(root.join("static/js")).unwrap();
        std::fs::write(root.join("static/js/app.js"), b"abc").unwrap();
        std::fs::write(root.join("manifest.toml"), b"").unwrap();
        std::fs::write(root.join("SHA256SUMS"), b"stale").unwrap();
        let sums = checksums(&root).unwrap();
        std::fs::remove_dir_all(&root).unwrap();
        assert_eq!(
            sums,
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855  manifest.toml\n\
             ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad  static/js/app.js\n"
        );
    }

    #[test]
    fn dates_are_utc_iso() {
        let now = now_utc();
        assert_eq!(now.len(), 20, "{now}");
        assert!(now.ends_with('Z') && now.as_bytes()[10] == b'T', "{now}");
    }
}
