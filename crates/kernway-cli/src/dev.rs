//! `kernway dev`: run the app, rebuild on change, hand over (KEP-0016).
//!
//! ```text
//! kernway dev [--bin <name>] [-- <app args>]
//! ```
//!
//! 1. `cargo build --bin <app>`; the binary is copied to
//!    `target/kernway/dev/<app>` and started from there, in the project
//!    directory, with `KW_DEV=1` and `KW_RELEASE=dev`.
//! 2. Every local package (the project and its path dependencies) is watched.
//!    On a change, `cargo build` again: a build error is printed and the
//!    running server keeps serving. A new binary — or a changed `.sql`,
//!    `.properties`, `.yaml` or `.env`, which the app reads at start — is
//!    handed over to with `SIGUSR2` (KEP-0015): no connection is refused, SSE
//!    streams reconnect, and the page reloads itself.
//! 3. A static file needs neither: the dev server sees it change and reloads
//!    the page (`/__kernway/reload`).
//!
//! The server says when it is ready on `NOTIFY_SOCKET`, as under systemd; that
//! is how `kernway dev` learns the pid of each new build.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::time::{Duration, Instant, SystemTime};

use crate::config::Project;

/// How often the sources are scanned.
const SCAN_EVERY: Duration = Duration::from_millis(300);
/// How long a new build has to say it is ready.
#[cfg(unix)]
const READY_WITHIN: Duration = Duration::from_secs(120);
/// Changed files of these kinds restart the app even when the binary is the
/// same: it reads them at start.
const READ_AT_START: &[&str] = &["sql", "properties", "yaml", "yml", "env"];

pub struct Options {
    pub bin: Option<String>,
    pub args: Vec<String>,
}

pub fn run(project: Option<Project>, options: Options) -> Result<(), String> {
    let dir = match &project {
        Some(p) => p.dir.clone(),
        None => std::env::current_dir().map_err(|e| e.to_string())?,
    };
    let meta = Metadata::read(&dir)?;
    let bin = match (options.bin, &project) {
        (Some(bin), _) => bin,
        (None, Some(p)) => p.binary.clone(),
        (None, None) => meta.only_bin(&dir)?,
    };
    let built = meta.target.join("debug").join(exe(&bin));
    let running = meta.target.join("kernway").join("dev").join(exe(&bin));

    println!("kernway dev: building {bin}");
    if !cargo_build(&dir, &bin) {
        return Err("the first build failed; fix it and run `kernway dev` again".into());
    }
    install(&built, &running)?;
    let mut server = Server::start(&running, &dir, &options.args)?;

    let roots = meta.local_roots();
    println!("kernway dev: watching {} package(s); Ctrl-C stops", roots.len());
    let mut files = scan(&roots);
    for tick in 0u64.. {
        std::thread::sleep(SCAN_EVERY);
        let now = scan(&roots);
        let changed = diff(&files, &now);
        if changed.is_empty() {
            // Every few seconds: did the server stop by itself?
            if tick % 10 == 0 {
                server.check();
            }
            continue;
        }
        // Let a save that writes several files finish.
        std::thread::sleep(SCAN_EVERY);
        files = scan(&roots);
        let changed: Vec<PathBuf> = diff_into(changed, &now, &files);
        if !needs_cargo(&changed) {
            continue; // static files: the dev server reloads the page itself
        }
        let started = Instant::now();
        if !cargo_build(&dir, &bin) {
            println!("kernway dev: build failed; still serving the last build");
            continue;
        }
        let new_binary = differs(&built, &running);
        let read_at_start = changed.iter().any(|p| reread(p));
        if !new_binary && !read_at_start {
            continue;
        }
        if new_binary {
            install(&built, &running)?;
        }
        println!("kernway dev: built in {:.1}s, handing over", started.elapsed().as_secs_f64());
        server.hand_over(&running, &dir, &options.args, started)?;
    }
    Ok(())
}

/// `cargo metadata`: where builds go and which packages are local.
struct Metadata {
    target: PathBuf,
    json: serde_json::Value,
}

impl Metadata {
    fn read(dir: &Path) -> Result<Self, String> {
        let out = Command::new("cargo")
            .args(["metadata", "--format-version", "1"])
            .current_dir(dir)
            .output()
            .map_err(|e| format!("cargo metadata: {e}"))?;
        if !out.status.success() {
            return Err(format!("cargo metadata: {}", String::from_utf8_lossy(&out.stderr)));
        }
        let json: serde_json::Value = serde_json::from_slice(&out.stdout).map_err(|e| e.to_string())?;
        let target = json["target_directory"].as_str().map(PathBuf::from).ok_or("cargo metadata: no target_directory")?;
        Ok(Self { target, json })
    }

    fn packages(&self) -> impl Iterator<Item = &serde_json::Value> {
        self.json["packages"].as_array().into_iter().flatten()
    }

    /// The one bin target of the package in `dir`.
    fn only_bin(&self, dir: &Path) -> Result<String, String> {
        let manifest = std::fs::canonicalize(dir.join("Cargo.toml")).map_err(|e| format!("{}: {e}", dir.display()))?;
        let package = self
            .packages()
            .find(|p| p["manifest_path"].as_str().and_then(|m| std::fs::canonicalize(m).ok()).as_deref() == Some(manifest.as_path()))
            .ok_or("no package here: run it in the app's directory, or pass --bin")?;
        let bins: Vec<&str> = package["targets"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|t| t["kind"].as_array().is_some_and(|k| k.iter().any(|k| k == "bin")))
            .filter_map(|t| t["name"].as_str())
            .collect();
        match bins.as_slice() {
            [one] => Ok((*one).to_string()),
            [] => Err("this package has no binary: pass --bin".into()),
            many => Err(format!("several binaries ({}): pass --bin", many.join(", "))),
        }
    }

    /// The directories of every package built from source here — the
    /// workspace and its path dependencies, not the registry's.
    fn local_roots(&self) -> Vec<PathBuf> {
        let mut roots: Vec<PathBuf> = self
            .packages()
            .filter(|p| p["source"].is_null())
            .filter_map(|p| p["manifest_path"].as_str().and_then(|m| Path::new(m).parent()).map(Path::to_path_buf))
            .collect();
        roots.sort();
        // A package inside another one's directory is scanned with it.
        let mut kept: Vec<PathBuf> = Vec::new();
        for root in roots {
            if !kept.iter().any(|k| root.starts_with(k)) {
                kept.push(root);
            }
        }
        kept
    }
}

fn exe(bin: &str) -> String {
    format!("{bin}{}", std::env::consts::EXE_SUFFIX)
}

fn cargo_build(dir: &Path, bin: &str) -> bool {
    Command::new("cargo").args(["build", "--bin", bin]).current_dir(dir).status().is_ok_and(|s| s.success())
}

/// Copy `built` to `running` through a rename: the running process keeps its
/// file, the next one gets the new build.
fn install(built: &Path, running: &Path) -> Result<(), String> {
    let parent = running.parent().ok_or("no directory for the dev binary")?;
    std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    let tmp = running.with_extension("next");
    std::fs::copy(built, &tmp).map_err(|e| format!("{}: {e}", built.display()))?;
    std::fs::rename(&tmp, running).map_err(|e| e.to_string())
}

fn differs(a: &Path, b: &Path) -> bool {
    match (std::fs::read(a), std::fs::read(b)) {
        (Ok(a), Ok(b)) => a != b,
        _ => true,
    }
}

/// Size and mtime of every file under `roots`, skipping build output,
/// dependencies and hidden directories.
fn scan(roots: &[PathBuf]) -> HashMap<PathBuf, (u64, SystemTime)> {
    fn walk(dir: &Path, out: &mut HashMap<PathBuf, (u64, SystemTime)>) {
        let Ok(entries) = std::fs::read_dir(dir) else { return };
        for entry in entries.flatten() {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.starts_with('.') || name == "target" || name == "node_modules" {
                continue;
            }
            let Ok(meta) = entry.metadata() else { continue };
            if meta.is_dir() {
                walk(&entry.path(), out);
            } else {
                out.insert(entry.path(), (meta.len(), meta.modified().unwrap_or(SystemTime::UNIX_EPOCH)));
            }
        }
    }
    let mut out = HashMap::new();
    for root in roots {
        walk(root, &mut out);
    }
    out
}

/// Files added, removed or changed between two scans.
fn diff(before: &HashMap<PathBuf, (u64, SystemTime)>, after: &HashMap<PathBuf, (u64, SystemTime)>) -> Vec<PathBuf> {
    let mut changed: Vec<PathBuf> = after.iter().filter(|(p, v)| before.get(*p) != Some(v)).map(|(p, _)| p.clone()).collect();
    changed.extend(before.keys().filter(|p| !after.contains_key(*p)).cloned());
    changed
}

fn diff_into(mut changed: Vec<PathBuf>, before: &HashMap<PathBuf, (u64, SystemTime)>, after: &HashMap<PathBuf, (u64, SystemTime)>) -> Vec<PathBuf> {
    changed.extend(diff(before, after));
    changed.sort();
    changed.dedup();
    changed
}

fn extension(path: &Path) -> &str {
    path.extension().and_then(|e| e.to_str()).unwrap_or("")
}

/// Whether a change may alter the build or what the app reads at start —
/// anything but a file the browser loads.
fn needs_cargo(changed: &[PathBuf]) -> bool {
    const BROWSER: &[&str] = &["js", "mjs", "css", "map", "png", "jpg", "jpeg", "gif", "svg", "ico", "webp", "woff", "woff2", "json"];
    changed.iter().any(|p| !BROWSER.contains(&extension(p)) || in_src(p))
}

/// A file under a `src/` directory: compiled in (`include_str!`), whatever its kind.
fn in_src(path: &Path) -> bool {
    path.components().any(|c| c.as_os_str() == "src")
}

/// Read by the app at start, so a change needs a new process.
fn reread(path: &Path) -> bool {
    let ext = extension(path);
    READ_AT_START.contains(&ext) || (ext == "toml" && path.file_name().is_some_and(|n| n != "Cargo.toml"))
}

/// The app as it runs: the pid serving now, learnt from its readiness notes.
struct Server {
    first: Option<Child>,
    pid: u32,
    #[cfg(unix)]
    notes: Notes,
}

impl Server {
    fn start(binary: &Path, dir: &Path, args: &[String]) -> Result<Self, String> {
        let mut server = Self {
            first: None,
            pid: 0,
            #[cfg(unix)]
            notes: Notes::bind(dir)?,
        };
        server.launch(binary, dir, args)?;
        Ok(server)
    }

    /// Start the app afresh (the first time, or after it stopped).
    fn launch(&mut self, binary: &Path, dir: &Path, args: &[String]) -> Result<(), String> {
        let mut command = Command::new(binary);
        command.args(args).current_dir(dir).env("KW_DEV", "1").env("KW_RELEASE", "dev");
        #[cfg(unix)]
        {
            command.env("NOTIFY_SOCKET", &self.notes.path);
            self.notes.drain();
        }
        let started = Instant::now();
        let child = command.spawn().map_err(|e| format!("{}: {e}", binary.display()))?;
        self.pid = child.id();
        self.first = Some(child);
        #[cfg(unix)]
        {
            let first = self.first.as_mut();
            let mut running = first.map(|c| move || matches!(c.try_wait(), Ok(None)));
            match self.notes.ready(READY_WITHIN, || running.as_mut().is_some_and(|r| r())) {
                Some(_) => println!("kernway dev: serving (pid {}, ready in {:.1}s)", self.pid, started.elapsed().as_secs_f64()),
                None => println!("kernway dev: the app did not say it is ready (did it stop? is it a KernwayApp?)"),
            }
        }
        #[cfg(not(unix))]
        println!("kernway dev: started pid {} in {:.1}s", self.pid, started.elapsed().as_secs_f64());
        Ok(())
    }

    fn alive(&mut self) -> bool {
        if self.pid == 0 {
            return false;
        }
        if let Some(child) = &mut self.first {
            if child.id() == self.pid {
                return matches!(child.try_wait(), Ok(None));
            }
            // The first process handed over and exited: reap it.
            let _ = child.try_wait();
        }
        signal(self.pid, "0")
    }

    /// Report a server that stopped by itself (a panic at start, a crash).
    fn check(&mut self) {
        if self.pid != 0 && !self.alive() {
            println!("kernway dev: the server (pid {}) has stopped; save a file to start it again", self.pid);
            self.pid = 0;
        }
    }

    #[cfg(unix)]
    fn hand_over(&mut self, binary: &Path, dir: &Path, args: &[String], started: Instant) -> Result<(), String> {
        if !self.alive() {
            return self.launch(binary, dir, args);
        }
        let old = self.pid;
        self.notes.drain();
        if !signal(old, "USR2") {
            return Err(format!("could not signal pid {old}"));
        }
        // The old process serves until the new one is ready, or gives up on it.
        match self.notes.ready(READY_WITHIN, || signal(old, "0")) {
            Some(Some(pid)) => {
                self.pid = pid;
                println!("kernway dev: handed over to pid {pid} in {:.1}s", started.elapsed().as_secs_f64());
            }
            _ => println!("kernway dev: the new build did not start (see above); pid {old} still serves"),
        }
        Ok(())
    }

    /// No handover here: stop the old process, start the new build.
    #[cfg(not(unix))]
    fn hand_over(&mut self, binary: &Path, dir: &Path, args: &[String], _started: Instant) -> Result<(), String> {
        if let Some(mut child) = self.first.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        self.launch(binary, dir, args)
    }
}

/// `kill -<sig> <pid>`; `0` only asks whether it is alive.
fn signal(pid: u32, sig: &str) -> bool {
    if cfg!(unix) {
        Command::new("kill")
            .arg(format!("-{sig}"))
            .arg(pid.to_string())
            .stderr(std::process::Stdio::null())
            .status()
            .is_ok_and(|s| s.success())
    } else {
        false
    }
}

/// The datagram socket the server reports readiness on (`NOTIFY_SOCKET`).
#[cfg(unix)]
struct Notes {
    path: PathBuf,
    socket: std::os::unix::net::UnixDatagram,
}

#[cfg(unix)]
impl Notes {
    /// One socket per project: Ctrl-C ends `kernway dev` before it can remove
    /// the file, and the next run in the same project replaces it.
    fn bind(dir: &Path) -> Result<Self, String> {
        let hash = dir.as_os_str().as_encoded_bytes().iter().fold(0xcbf2_9ce4_8422_2325u64, |h, &b| (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3));
        // Short: a socket path is limited to ~100 bytes.
        let path = std::env::temp_dir().join(format!("kw-dev-{:08x}.sock", hash as u32));
        let _ = std::fs::remove_file(&path);
        let socket = std::os::unix::net::UnixDatagram::bind(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        Ok(Self { path, socket })
    }

    /// Forget notes from before (a late duplicate).
    fn drain(&self) {
        let _ = self.socket.set_nonblocking(true);
        let mut buf = [0u8; 512];
        while self.socket.recv(&mut buf).is_ok() {}
        let _ = self.socket.set_nonblocking(false);
    }

    /// Wait for `READY=1`: `Some(Some(pid))` with the new main pid after an
    /// upgrade, `Some(None)` from a first start, `None` if nothing came
    /// in time or `waiting` says there is no point any more.
    fn ready(&self, within: Duration, mut waiting: impl FnMut() -> bool) -> Option<Option<u32>> {
        let deadline = Instant::now() + within;
        let mut buf = [0u8; 512];
        let _ = self.socket.set_read_timeout(Some(Duration::from_millis(250)));
        loop {
            deadline.checked_duration_since(Instant::now()).filter(|d| !d.is_zero())?;
            let n = match self.socket.recv(&mut buf) {
                Ok(n) => n,
                Err(e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => {
                    if !waiting() {
                        return None;
                    }
                    continue;
                }
                Err(_) => return None,
            };
            let text = String::from_utf8_lossy(&buf[..n]);
            // The running server gave up on its successor (rt-net says why in its log).
            if text.lines().any(|l| l.starts_with("STATUS=upgrade abandoned")) {
                return None;
            }
            if text.lines().any(|l| l == "READY=1") {
                let pid = text.lines().find_map(|l| l.strip_prefix("MAINPID=")).and_then(|p| p.trim().parse().ok());
                return Some(pid);
            }
        }
    }
}

#[cfg(unix)]
impl Drop for Notes {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn browser_files_need_no_build_unless_compiled_in() {
        let p = |s: &str| vec![PathBuf::from(s)];
        assert!(!needs_cargo(&p("/app/static/js/app.js")));
        assert!(!needs_cargo(&p("/app/static/app.css")));
        assert!(needs_cargo(&p("/app/src/main.rs")));
        assert!(needs_cargo(&p("/app/static/index.html")), "a page may be a template the binary reads");
        assert!(needs_cargo(&p("/app/src/ui/app.js")), "under src/: include_str!");
        assert!(needs_cargo(&p("/app/db/schema.sql")));
    }

    #[test]
    fn what_the_app_reads_at_start_restarts_it() {
        assert!(reread(Path::new("/app/db/schema.sql")));
        assert!(reread(Path::new("/app/application.properties")));
        assert!(reread(Path::new("/app/config/app.toml")));
        assert!(!reread(Path::new("/app/Cargo.toml")), "a Cargo.toml change shows in the binary");
        assert!(!reread(Path::new("/app/src/main.rs")));
    }

    #[test]
    fn a_scan_sees_edits_additions_and_removals_but_not_build_output() {
        let root = std::env::temp_dir().join(format!("kw-dev-scan-{}", std::process::id()));
        std::fs::create_dir_all(root.join("src")).unwrap();
        std::fs::create_dir_all(root.join("target/debug")).unwrap();
        std::fs::write(root.join("src/main.rs"), "fn main() {}").unwrap();
        let roots = vec![root.clone()];
        let before = scan(&roots);
        std::fs::write(root.join("target/debug/app"), "x").unwrap();
        assert!(diff(&before, &scan(&roots)).is_empty(), "build output is not a change");
        std::fs::write(root.join("src/main.rs"), "fn main() { }").unwrap();
        std::fs::write(root.join("src/lib.rs"), "").unwrap();
        let after = scan(&roots);
        let mut changed = diff(&before, &after);
        changed.sort();
        assert_eq!(changed, [root.join("src/lib.rs"), root.join("src/main.rs")]);
        std::fs::remove_file(root.join("src/lib.rs")).unwrap();
        assert_eq!(diff(&after, &scan(&roots)), [root.join("src/lib.rs")]);
        std::fs::remove_dir_all(&root).unwrap();
    }
}
