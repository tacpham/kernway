//! Zero-downtime upgrade (KEP-0015): a running server starts its successor,
//! hands it the listening sockets, and steps down once the successor accepts.
//!
//! The sockets themselves move, not just the port: the kernel's queue of
//! connections not yet accepted belongs to the socket, so a client that
//! connects at any moment during the swap is accepted by one process or the
//! other — never refused, never reset. The old process finishes the requests
//! it holds (its ordinary drain) and exits.
//!
//! ```text
//!  old: serving ──SIGUSR2──► spawn successor(fds) ──ready──► stop accepting, drain, exit
//!  new:                        adopt fds, start shards ──► accept ──► "ready" ──► serving
//! ```
//!
//! A successor that exits, or is not accepting within
//! [`Upgrader::ready_timeout`], is stopped and the old process carries on as
//! if nothing happened.
//!
//! The same inheritance path takes sockets from systemd (`LISTEN_FDS`,
//! socket activation), and a server started under `Type=notify` reports
//! `READY=1` — and, after an upgrade, the successor's `MAINPID=`.

use std::ffi::{OsStr, OsString};
use std::io::{self, Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use crate::sys;

/// The listening descriptors a predecessor passed, comma-separated.
pub const LISTEN_FDS_VAR: &str = "KW_LISTEN_FDS";
/// The pipe the successor writes one byte to once it accepts.
pub const READY_FD_VAR: &str = "KW_READY_FD";
/// The predecessor's pid: the variables above count only in its direct child,
/// so a process the successor starts later does not take them for its own.
pub const UPGRADE_FROM_VAR: &str = "KW_UPGRADE_FROM";

/// Default for [`Upgrader::ready_timeout`]: room for a successor to build its
/// application context, open pools and warm caches before it accepts.
pub const DEFAULT_READY_TIMEOUT: Duration = Duration::from_secs(60);

/// Where inherited listeners came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Source {
    /// A predecessor's [`Upgrader`].
    Upgrade,
    /// systemd socket activation.
    Systemd,
}

/// What the environment says this process was handed.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Plan {
    pub(crate) fds: Vec<i32>,
    pub(crate) ready: Option<i32>,
    pub(crate) source: Source,
}

/// The variables [`plan`] reads, gathered so the rules can be tested
/// without touching the process environment.
#[derive(Debug, Default)]
pub(crate) struct Vars {
    pub(crate) listen_fds: Option<String>,
    pub(crate) ready_fd: Option<String>,
    pub(crate) upgrade_from: Option<String>,
    pub(crate) systemd_fds: Option<String>,
    pub(crate) systemd_pid: Option<String>,
    pub(crate) pid: u32,
    pub(crate) parent: u32,
}

impl Vars {
    fn from_env() -> Self {
        let var = |name: &str| std::env::var(name).ok();
        Self {
            listen_fds: var(LISTEN_FDS_VAR),
            ready_fd: var(READY_FD_VAR),
            upgrade_from: var(UPGRADE_FROM_VAR),
            systemd_fds: var("LISTEN_FDS"),
            systemd_pid: var("LISTEN_PID"),
            pid: std::process::id(),
            parent: sys::parent_pid(),
        }
    }
}

/// systemd passes its sockets from this descriptor up (`SD_LISTEN_FDS_START`).
const SYSTEMD_FIRST_FD: i32 = 3;

/// Decide what was handed to this process. `Ok(None)`: nothing (the common
/// case, or variables meant for another process). `Err`: variables that are
/// meant for this process but do not parse — refusing to start beats binding
/// fresh sockets beside the inherited ones.
pub(crate) fn plan(vars: &Vars) -> Result<Option<Plan>, String> {
    let number = |name: &str, text: &str| text.trim().parse::<i32>().ok().filter(|n| *n >= 0).ok_or_else(|| format!("{name}: {text:?} is not a descriptor"));
    if let Some(list) = &vars.listen_fds {
        let from = vars.upgrade_from.as_deref().and_then(|p| p.trim().parse::<u32>().ok());
        if from == Some(vars.parent) {
            let fds = list.split(',').filter(|s| !s.trim().is_empty()).map(|fd| number(LISTEN_FDS_VAR, fd)).collect::<Result<Vec<_>, _>>()?;
            if fds.is_empty() {
                return Err(format!("{LISTEN_FDS_VAR} names no descriptor"));
            }
            let ready = vars.ready_fd.as_deref().map(|fd| number(READY_FD_VAR, fd)).transpose()?;
            return Ok(Some(Plan { fds, ready, source: Source::Upgrade }));
        }
        // Inherited from an ancestor further up: not ours.
    }
    if let (Some(count), Some(pid)) = (&vars.systemd_fds, &vars.systemd_pid) {
        if pid.trim().parse::<u32>().ok() == Some(vars.pid) {
            let count = count.trim().parse::<i32>().ok().filter(|n| *n > 0).ok_or_else(|| format!("LISTEN_FDS: {count:?} is not a count"))?;
            return Ok(Some(Plan { fds: (SYSTEMD_FIRST_FD..SYSTEMD_FIRST_FD + count).collect(), ready: None, source: Source::Systemd }));
        }
    }
    Ok(None)
}

/// Listeners this process was handed, adopted.
pub(crate) struct Inherited {
    pub(crate) listeners: Vec<TcpListener>,
    pub(crate) source: Source,
    ready: Option<std::fs::File>,
}

/// Taken once: a second server in the same process binds its own.
static TAKEN: AtomicBool = AtomicBool::new(false);

/// Adopt what this process was handed, the first time it is asked.
pub(crate) fn take_inherited() -> io::Result<Option<Inherited>> {
    if TAKEN.swap(true, Ordering::AcqRel) {
        return Ok(None);
    }
    let plan = plan(&Vars::from_env()).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    let Some(plan) = plan else { return Ok(None) };
    let listeners = plan.fds.iter().map(|&fd| sys::adopt_listener(fd)).collect::<io::Result<Vec<_>>>()?;
    let ready = plan.ready.map(sys::adopt_pipe).transpose()?;
    kernway_log::info!(
        target: "rt_net",
        "took over {} listening socket(s) from {}",
        listeners.len(),
        match plan.source {
            Source::Upgrade => "the previous process",
            Source::Systemd => "systemd",
        }
    );
    Ok(Some(Inherited { listeners, source: plan.source, ready }))
}

/// Counts shards up to accepting, then says so — to the predecessor waiting
/// on its pipe, and to systemd if it is listening.
pub(crate) struct Readiness {
    waiting: AtomicUsize,
    pipe: Mutex<Option<std::fs::File>>,
    upgraded: bool,
}

impl Readiness {
    pub(crate) fn new(shards: usize, inherited: Option<&mut Inherited>) -> Arc<Self> {
        let (pipe, upgraded) = match inherited {
            Some(inherited) => (inherited.ready.take(), inherited.source == Source::Upgrade),
            None => (None, false),
        };
        Arc::new(Self { waiting: AtomicUsize::new(shards), pipe: Mutex::new(pipe), upgraded })
    }

    /// One more shard is accepting. The last one announces.
    pub(crate) fn shard_accepting(&self) {
        if self.waiting.fetch_sub(1, Ordering::AcqRel) != 1 {
            return;
        }
        if let Some(mut pipe) = self.pipe.lock().unwrap_or_else(PoisonError::into_inner).take() {
            // The predecessor stops accepting on this byte; if it is gone
            // already, there is nobody left to tell.
            let _ = pipe.write_all(b"R");
        }
        if let Some(socket) = std::env::var_os("NOTIFY_SOCKET") {
            let message = if self.upgraded {
                // The service's main process is now this one: systemd must
                // not take the predecessor's exit for the service's.
                format!("MAINPID={}\nREADY=1\n", std::process::id())
            } else {
                "READY=1\n".to_string()
            };
            if let Err(e) = sys::sd_notify(&socket, &message) {
                kernway_log::warn!(target: "rt_net", "could not tell systemd the server is ready: {e}");
            }
        }
    }
}

/// Starts this server's successor and hands it the listening sockets.
///
/// Give it to [`ShardConfig::upgrades`](crate::ShardConfig::upgrades); then
/// [`upgrade`](Self::upgrade) — from a `SIGUSR2` handler
/// ([`rt_core::on_upgrade_request`]), an admin endpoint, a deploy hook — and
/// on `Ok` trigger the server's shutdown: the successor is already
/// accepting, so stopping costs no connection.
///
/// ```no_run
/// use rt_core::Shutdown;
/// use rt_net::{run_shards_with_shutdown, ShardConfig, Upgrader};
///
/// let upgrader = Upgrader::new();
/// let shutdown = Shutdown::new();
/// rt_core::on_upgrade_request({
///     let (upgrader, shutdown) = (upgrader.clone(), shutdown.clone());
///     move || match upgrader.upgrade() {
///         Ok(_pid) => shutdown.trigger(),
///         Err(e) => eprintln!("upgrade failed, still serving: {e}"),
///     }
/// })
/// .unwrap();
/// let config = ShardConfig::new("0.0.0.0:8080".parse().unwrap()).upgrades(upgrader);
/// run_shards_with_shutdown(config, shutdown, |_stream| async {}).unwrap();
/// ```
#[derive(Clone)]
pub struct Upgrader {
    inner: Arc<Inner>,
}

struct Inner {
    /// Copies of the serving listeners (same sockets), present while the
    /// server accepts and dropped the moment it stops — so an ordinary
    /// shutdown still closes the port.
    listeners: Mutex<Option<Vec<TcpListener>>>,
    /// The binary to start, as this process was started — not resolved
    /// through symlinks: in a `current -> releases/<ver>` layout the
    /// successor must run whatever `current` names by upgrade time.
    program: io::Result<PathBuf>,
    args: Vec<OsString>,
    /// The working directory to start it in, likewise unresolved.
    dir: Option<PathBuf>,
    ready_timeout_ms: AtomicU64,
    /// One upgrade at a time.
    busy: AtomicBool,
    /// The successor being waited for, if any: stopped with the server, so a
    /// shutdown during an upgrade leaves no orphan holding the sockets.
    pending: Mutex<Option<u32>>,
}

impl std::fmt::Debug for Upgrader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Upgrader")
            .field("program", &self.inner.program.as_ref().ok())
            .field("args", &self.inner.args)
            .field("ready_timeout", &self.ready_wait())
            .finish_non_exhaustive()
    }
}

impl Default for Upgrader {
    fn default() -> Self {
        Self::new()
    }
}

impl Upgrader {
    /// Start the successor as this process was started: the same path (now
    /// holding the new build) and arguments, the same environment.
    ///
    /// Paths are kept as they were written, through any symlink: started as
    /// `/opt/app/current/bin/app` in `/opt/app/current`, the successor is
    /// `/opt/app/current/bin/app` in `/opt/app/current` again — the release
    /// `current` points to *now*, not the one this process was loaded from.
    pub fn new() -> Self {
        let dir = logical_dir();
        let program = std::env::args_os().next().map(PathBuf::from).filter(|p| p.components().count() > 1);
        let program = match (program, &dir) {
            (Some(p), _) if p.is_absolute() => Ok(p),
            (Some(p), Some(dir)) => Ok(dir.join(p)),
            // A bare name found on PATH, or no argv[0]: the loaded image.
            _ => std::env::current_exe(),
        };
        let mut upgrader = Self::build(program, std::env::args_os().skip(1).collect(), DEFAULT_READY_TIMEOUT);
        if let Some(inner) = Arc::get_mut(&mut upgrader.inner) {
            inner.dir = dir;
        }
        upgrader
    }

    /// Start `program` with `args` instead.
    pub fn command(program: impl Into<PathBuf>, args: impl IntoIterator<Item = impl AsRef<OsStr>>) -> Self {
        Self::build(Ok(program.into()), args.into_iter().map(|a| a.as_ref().to_owned()).collect(), DEFAULT_READY_TIMEOUT)
    }

    /// How long the successor may take to accept before it is stopped and the
    /// upgrade abandoned (default [`DEFAULT_READY_TIMEOUT`]).
    pub fn ready_timeout(self, timeout: Duration) -> Self {
        let millis = u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX);
        self.inner.ready_timeout_ms.store(millis, Ordering::Relaxed);
        self
    }

    fn ready_wait(&self) -> Duration {
        Duration::from_millis(self.inner.ready_timeout_ms.load(Ordering::Relaxed))
    }

    fn build(program: io::Result<PathBuf>, args: Vec<OsString>, ready_timeout: Duration) -> Self {
        Self {
            inner: Arc::new(Inner {
                listeners: Mutex::new(None),
                program,
                args,
                dir: None,
                ready_timeout_ms: AtomicU64::new(u64::try_from(ready_timeout.as_millis()).unwrap_or(u64::MAX)),
                busy: AtomicBool::new(false),
                pending: Mutex::new(None),
            }),
        }
    }

    /// Start the successor with this server's listening sockets and wait until
    /// it accepts on all of them. Returns its pid; the caller then stops this
    /// server ([`Shutdown::trigger`](rt_core::Shutdown::trigger)).
    ///
    /// Blocks for up to [`ready_timeout`](Self::ready_timeout) — call it from
    /// a thread of its own, not a shard. On error nothing has changed: the
    /// successor, if one started, has been stopped, and this server is still
    /// the one accepting.
    pub fn upgrade(&self) -> io::Result<u32> {
        if !sys::supports_upgrade() {
            return Err(io::Error::new(io::ErrorKind::Unsupported, "zero-downtime upgrade is not implemented on this platform"));
        }
        if self.inner.busy.swap(true, Ordering::AcqRel) {
            return Err(io::Error::new(io::ErrorKind::WouldBlock, "an upgrade is already in progress"));
        }
        let result = self.start_successor();
        self.inner.busy.store(false, Ordering::Release);
        result
    }

    fn start_successor(&self) -> io::Result<u32> {
        let program = self.inner.program.as_ref().map_err(|e| io::Error::new(e.kind(), format!("cannot locate this program: {e}")))?;
        let (mut ready, child_end) = sys::pipe()?;
        let mut child = {
            // Held through the spawn: the sockets must still be open when the
            // child is forked, and a shutdown racing the upgrade must find them
            // either all here or all gone.
            let listeners = self.inner.listeners.lock().unwrap_or_else(PoisonError::into_inner);
            let Some(listeners) = listeners.as_ref() else {
                return Err(io::Error::new(io::ErrorKind::NotConnected, "the server is not accepting (stopping, or not started)"));
            };
            let fds: Vec<i32> = listeners.iter().map(sys::raw).collect();
            let ready_fd = sys::raw(&child_end);
            let list = fds.iter().map(i32::to_string).collect::<Vec<_>>().join(",");
            let mut command = std::process::Command::new(program);
            if let Some(dir) = &self.inner.dir {
                command.current_dir(dir);
            }
            command
                .args(&self.inner.args)
                .env(LISTEN_FDS_VAR, list)
                .env(READY_FD_VAR, ready_fd.to_string())
                .env(UPGRADE_FROM_VAR, std::process::id().to_string())
                // systemd's variables named this process; the successor gets ours.
                .env_remove("LISTEN_FDS")
                .env_remove("LISTEN_PID")
                .env_remove("LISTEN_FDNAMES");
            let mut keep = fds;
            keep.push(ready_fd);
            let child = sys::spawn_keeping(&mut command, keep)?;
            // Recorded before the lock is released: a shutdown taking the
            // sockets from here on finds the child to stop.
            *self.inner.pending.lock().unwrap_or_else(PoisonError::into_inner) = Some(child.id());
            child
        };
        // Only the child may hold the write end now: if it exits, the read
        // below sees end-of-file at once instead of waiting out the timeout.
        drop(child_end);
        let pid = child.id();
        kernway_log::info!(target: "rt_net", "upgrade: started {} (pid {pid}); waiting for it to accept", program.display());

        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::Builder::new().name("kernway-upgrade".into()).spawn(move || {
            let mut byte = [0u8; 1];
            let _ = tx.send(matches!(ready.read(&mut byte), Ok(1)));
        })?;
        let outcome = rx.recv_timeout(self.ready_wait());
        self.inner.pending.lock().unwrap_or_else(PoisonError::into_inner).take();
        let why = match outcome {
            Ok(true) => {
                kernway_log::info!(target: "rt_net", "upgrade: pid {pid} is accepting; this process stops accepting and drains");
                return Ok(pid);
            }
            Ok(false) => match child.try_wait() {
                Ok(Some(status)) => format!("the new process exited ({status}) before accepting"),
                _ => "the new process closed its readiness pipe without accepting".to_string(),
            },
            Err(_) => format!("the new process was not accepting after {:?}", self.ready_wait()),
        };
        // Stop it gently (its shards drain nothing: they never accepted), then
        // surely; reaping it keeps no zombie behind.
        sys::terminate(pid);
        if !wait_for_exit(&mut child, Duration::from_secs(5)) {
            let _ = child.kill();
            let _ = child.wait();
        }
        kernway_log::warn!(target: "rt_net", "upgrade abandoned, still serving: {why}");
        // Under systemd, `systemctl status` shows why; `kernway dev` stops
        // waiting for a successor that is not coming.
        if let Some(socket) = std::env::var_os("NOTIFY_SOCKET") {
            let _ = sys::sd_notify(&socket, &format!("STATUS=upgrade abandoned, still serving: {why}\n"));
        }
        Err(io::Error::other(why))
    }

    /// The server is accepting on these sockets (copies of them).
    pub(crate) fn serving(&self, listeners: Vec<TcpListener>) {
        *self.inner.listeners.lock().unwrap_or_else(PoisonError::into_inner) = Some(listeners);
    }

    /// The server stopped accepting: let the sockets close with it, and stop
    /// a successor still on its way up — it would otherwise outlive the
    /// server it was meant to replace, holding the port.
    pub(crate) fn stopped(&self) {
        let listeners = self.inner.listeners.lock().unwrap_or_else(PoisonError::into_inner).take();
        if listeners.is_some() {
            if let Some(pid) = *self.inner.pending.lock().unwrap_or_else(PoisonError::into_inner) {
                kernway_log::warn!(target: "rt_net", "the server is stopping during an upgrade: stopping its successor (pid {pid}) too");
                sys::terminate(pid);
            }
        }
    }
}

/// This process's working directory as the shell or service manager named
/// it (`$PWD`, which keeps symlinks), when that still is the working
/// directory; else the resolved one.
fn logical_dir() -> Option<PathBuf> {
    let real = std::env::current_dir().ok()?;
    let named = std::env::var_os("PWD").map(PathBuf::from).filter(|p| p.is_absolute());
    match named {
        Some(named) if std::fs::canonicalize(&named).ok() == std::fs::canonicalize(&real).ok() => Some(named),
        _ => Some(real),
    }
}

fn wait_for_exit(child: &mut std::process::Child, within: Duration) -> bool {
    let deadline = std::time::Instant::now() + within;
    while std::time::Instant::now() < deadline {
        if let Ok(Some(_)) = child.try_wait() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vars() -> Vars {
        Vars { pid: 200, parent: 100, ..Vars::default() }
    }

    #[test]
    fn nothing_inherited_is_the_ordinary_start() {
        assert_eq!(plan(&vars()), Ok(None));
    }

    #[test]
    fn the_predecessors_sockets_count_in_its_direct_child() {
        let v = Vars {
            listen_fds: Some("7,8, 9".into()),
            ready_fd: Some("10".into()),
            upgrade_from: Some("100".into()),
            ..vars()
        };
        assert_eq!(plan(&v), Ok(Some(Plan { fds: vec![7, 8, 9], ready: Some(10), source: Source::Upgrade })));
    }

    #[test]
    fn variables_left_from_an_older_handover_are_not_ours() {
        // The successor's own children (a worker it spawns) see the variables
        // too; their parent is not the process that set them.
        let v = Vars { listen_fds: Some("7".into()), upgrade_from: Some("99".into()), ..vars() };
        assert_eq!(plan(&v), Ok(None));
        let v = Vars { listen_fds: Some("7".into()), ..vars() };
        assert_eq!(plan(&v), Ok(None), "no predecessor named: not ours either");
    }

    #[test]
    fn a_handover_that_does_not_parse_refuses_to_start() {
        for list in ["", "x", "-1", "7,,y"] {
            let v = Vars { listen_fds: Some(list.into()), upgrade_from: Some("100".into()), ..vars() };
            assert!(plan(&v).is_err(), "{list:?}");
        }
        let v = Vars { listen_fds: Some("7".into()), ready_fd: Some("r".into()), upgrade_from: Some("100".into()), ..vars() };
        assert!(plan(&v).is_err());
    }

    #[test]
    fn systemd_sockets_start_at_three_and_count_only_in_the_named_pid() {
        let v = Vars { systemd_fds: Some("2".into()), systemd_pid: Some("200".into()), ..vars() };
        assert_eq!(plan(&v), Ok(Some(Plan { fds: vec![3, 4], ready: None, source: Source::Systemd })));
        let v = Vars { systemd_fds: Some("2".into()), systemd_pid: Some("201".into()), ..vars() };
        assert_eq!(plan(&v), Ok(None));
        let v = Vars { systemd_fds: Some("0".into()), systemd_pid: Some("200".into()), ..vars() };
        assert!(plan(&v).is_err());
    }

    #[test]
    fn a_predecessors_handover_wins_over_systemds() {
        let v = Vars {
            listen_fds: Some("9".into()),
            upgrade_from: Some("100".into()),
            systemd_fds: Some("1".into()),
            systemd_pid: Some("200".into()),
            ..vars()
        };
        assert_eq!(plan(&v).unwrap().unwrap().source, Source::Upgrade);
    }

    #[test]
    fn an_upgrade_before_the_server_accepts_is_refused() {
        if !sys::supports_upgrade() {
            return;
        }
        let err = Upgrader::command("/bin/true", [""; 0]).upgrade().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotConnected, "{err}");
    }

    #[test]
    #[cfg(unix)]
    fn readiness_is_announced_once_every_shard_accepts() {
        let (mut read, write) = sys::pipe().unwrap();
        let mut inherited = Inherited { listeners: Vec::new(), source: Source::Upgrade, ready: Some(std::fs::File::from(write)) };
        let ready = Readiness::new(2, Some(&mut inherited));
        ready.shard_accepting();
        ready.shard_accepting();
        let mut got = Vec::new();
        read.read_to_end(&mut got).unwrap();
        assert_eq!(got, b"R", "one byte, then the pipe closes");
    }
}
