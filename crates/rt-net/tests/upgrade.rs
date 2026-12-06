//! Zero-downtime upgrade end to end (KEP-0015): a real server process, a
//! client connecting nonstop, `SIGUSR2`, and not one connection lost.
//!
//! The server is this test binary itself, started again with `ROLE` set and
//! only `server_role` selected — so the successor an upgrade starts is the
//! same program, as in a deploy that changes nothing.
#![cfg(unix)]

use std::io::Read;
use std::net::{SocketAddr, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rt_core::Shutdown;
use rt_net::{run_shards_with_shutdown, ShardConfig, Upgrader};

const ROLE: &str = "KW_TEST_UPGRADE_ROLE";
const ADDR: &str = "KW_TEST_UPGRADE_ADDR";
/// In the successor only: how it misbehaves (`exit`, `hang`).
const SUCCESSOR_FAILS: &str = "KW_TEST_SUCCESSOR_FAILS";
/// A file each failing successor appends its pid to, so the test can check
/// none is left running.
const PID_FILE: &str = "KW_TEST_SUCCESSOR_PIDS";
/// Use `Upgrader::new()`: restart as started, through the `current` symlink.
const AS_STARTED: &str = "KW_TEST_AS_STARTED";

fn harness_args() -> Vec<&'static str> {
    vec!["server_role", "--exact", "--nocapture", "--test-threads=1"]
}

/// Not a test of its own: the server the other tests start.
#[test]
fn server_role() {
    if std::env::var_os(ROLE).is_none() {
        return;
    }
    if std::env::var_os(rt_net::upgrade::UPGRADE_FROM_VAR).is_some() {
        if let Some(path) = std::env::var_os(PID_FILE) {
            let mut file = std::fs::OpenOptions::new().create(true).append(true).open(path).unwrap();
            std::io::Write::write_all(&mut file, format!("{}\n", std::process::id()).as_bytes()).unwrap();
        }
        match std::env::var(SUCCESSOR_FAILS).as_deref() {
            Ok("exit") => std::process::exit(3),
            Ok("hang") => loop {
                std::thread::sleep(Duration::from_secs(60));
            },
            _ => {}
        }
    }
    let addr: SocketAddr = std::env::var(ADDR).unwrap().parse().unwrap();
    let upgrader = if std::env::var_os(AS_STARTED).is_some() {
        Upgrader::new()
    } else {
        Upgrader::command(std::env::current_exe().unwrap(), harness_args())
    }
    .ready_timeout(Duration::from_secs(3));
    // Which release this is: read from the working directory, as an app
    // reads its config and assets.
    let release = std::fs::read_to_string("RELEASE").unwrap_or_default().trim().to_string();
    let shutdown = Shutdown::new();
    rt_core::on_interrupt({
        let shutdown = shutdown.clone();
        move || shutdown.trigger()
    })
    .unwrap();
    rt_core::on_upgrade_request({
        let (upgrader, shutdown) = (upgrader.clone(), shutdown.clone());
        move || match upgrader.upgrade() {
            Ok(_) => shutdown.trigger(),
            Err(e) => eprintln!("upgrade failed: {e}"),
        }
    })
    .unwrap();
    let config = ShardConfig::new(addr).shards(2).drain_timeout(Duration::from_secs(5)).upgrades(upgrader);
    run_shards_with_shutdown(config, shutdown, move |mut stream| {
        let answer = format!("{} {release}\n", std::process::id());
        async move {
            // Answer with who served: the test watches the pid change hands.
            let _ = stream.write_all(answer.as_bytes()).await;
        }
    })
    .unwrap();
    std::process::exit(0);
}

fn free_addr() -> SocketAddr {
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    probe.local_addr().unwrap()
}

fn start_server(addr: SocketAddr, successor_fails: Option<(&str, &std::path::Path)>) -> Child {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command.args(harness_args()).env(ROLE, "1").env(ADDR, addr.to_string()).stdout(Stdio::null());
    if let Some((how, pids)) = successor_fails {
        command.env(SUCCESSOR_FAILS, how).env(PID_FILE, pids);
    }
    command.spawn().unwrap()
}

/// One request: connect, read the serving pid. `None` on any failure.
fn ask(addr: SocketAddr) -> Option<u32> {
    answer(addr)?.split_whitespace().next()?.parse().ok()
}

/// One request: the whole answer, `"<pid> <release>"`.
fn answer(addr: SocketAddr) -> Option<String> {
    try_answer(addr).ok()
}

/// One request, or what went wrong with it (for the failure message).
fn try_answer(addr: SocketAddr) -> Result<String, String> {
    let started = Instant::now();
    let at = |what: &str, e: &dyn std::fmt::Display| format!("{what} after {:?}: {e}", started.elapsed());
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(2)).map_err(|e| at("connect", &e))?;
    stream.set_read_timeout(Some(Duration::from_secs(5))).map_err(|e| at("set timeout", &e))?;
    let mut text = String::new();
    stream.read_to_string(&mut text).map_err(|e| at("read", &e))?;
    if text.trim().is_empty() {
        return Err(at("read", &"closed with no answer"));
    }
    Ok(text.trim().to_string())
}

fn wait_serving(addr: SocketAddr) -> u32 {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(pid) = ask(addr) {
            return pid;
        }
        assert!(Instant::now() < deadline, "the server never came up");
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn signal(pid: u32, signal: libc::c_int) {
    // SAFETY: a signal to a process this test started.
    unsafe { libc::kill(pid as libc::pid_t, signal) };
}

fn wait_exit(child: &mut Child, within: Duration) -> Option<std::process::ExitStatus> {
    let deadline = Instant::now() + within;
    while Instant::now() < deadline {
        if let Some(status) = child.try_wait().unwrap() {
            return Some(status);
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    None
}

fn alive(pid: u32) -> bool {
    // SAFETY: signal 0 only checks that the process exists.
    unsafe { libc::kill(pid as libc::pid_t, 0) == 0 }
}

/// Stop a server that is not our child (the successor), and wait it out.
fn stop_pid(pid: u32) {
    signal(pid, libc::SIGTERM);
    let deadline = Instant::now() + Duration::from_secs(10);
    while alive(pid) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Connect nonstop from a few threads until told to stop: every answer's
/// pid, and how many attempts failed.
struct Load {
    stop: Arc<AtomicBool>,
    threads: Vec<std::thread::JoinHandle<(Vec<u32>, Vec<String>)>>,
}

impl Load {
    fn start(addr: SocketAddr) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let threads = (0..4)
            .map(|_| {
                let stop = Arc::clone(&stop);
                std::thread::spawn(move || {
                    let (mut pids, mut failed) = (Vec::new(), Vec::new());
                    while !stop.load(Ordering::Relaxed) {
                        match try_answer(addr) {
                            Ok(text) => match text.split_whitespace().next().and_then(|p| p.parse().ok()) {
                                Some(pid) => pids.push(pid),
                                None => failed.push(format!("unreadable answer {text:?}")),
                            },
                            Err(why) => failed.push(why),
                        }
                    }
                    (pids, failed)
                })
            })
            .collect();
        Self { stop, threads }
    }

    /// Every answer's pid, and what went wrong with each failed attempt.
    fn finish(self) -> (Vec<u32>, Vec<String>) {
        self.stop.store(true, Ordering::Relaxed);
        let (mut pids, mut failed) = (Vec::new(), Vec::new());
        for thread in self.threads {
            let (p, f) = thread.join().unwrap();
            pids.extend(p);
            failed.extend(f);
        }
        (pids, failed)
    }
}

#[test]
fn an_upgrade_hands_the_port_over_without_losing_a_connection() {
    let addr = free_addr();
    let mut old = start_server(addr, None);
    assert_eq!(wait_serving(addr), old.id());

    let load = Load::start(addr);
    std::thread::sleep(Duration::from_millis(300));
    signal(old.id(), libc::SIGUSR2);
    let status = wait_exit(&mut old, Duration::from_secs(20)).expect("the old server never stepped down");
    // Keep connecting a while after the old process is gone.
    std::thread::sleep(Duration::from_millis(300));
    let (pids, failed) = load.finish();

    let new = *pids.last().expect("no answers at all");
    stop_pid(new);
    assert!(status.success(), "the old server exits cleanly: {status}");
    assert_ne!(new, old.id(), "the successor serves at the end");
    assert!(pids.contains(&old.id()), "the old server served before the upgrade");
    assert!(failed.is_empty(), "{} of {} connections failed during the upgrade: {failed:?}", failed.len(), pids.len() + failed.len());
    let first_new = pids.iter().position(|&p| p == new).unwrap();
    assert!(pids.len() - first_new > 10, "the successor served a real share: {} answers", pids.len() - first_new);
}

#[test]
fn a_successor_that_dies_leaves_the_old_server_serving() {
    a_failed_upgrade_changes_nothing("exit");
}

#[test]
fn a_successor_that_never_accepts_is_stopped_after_the_timeout() {
    a_failed_upgrade_changes_nothing("hang");
}

fn a_failed_upgrade_changes_nothing(how: &str) {
    let addr = free_addr();
    let pids_file = std::env::temp_dir().join(format!("kw-upgrade-{how}-{}", std::process::id()));
    let _ = std::fs::remove_file(&pids_file);
    let mut old = start_server(addr, Some((how, &pids_file)));
    assert_eq!(wait_serving(addr), old.id());

    let load = Load::start(addr);
    signal(old.id(), libc::SIGUSR2);
    // Past the server's 3s readiness timeout, so the hanging one is given up on.
    std::thread::sleep(Duration::from_secs(4));
    let (pids, failed) = load.finish();

    assert!(old.try_wait().unwrap().is_none(), "the old server must keep running");
    assert!(failed.is_empty(), "{} connections failed: {failed:?}", failed.len());
    assert!(pids.iter().all(|&p| p == old.id()), "only the old server answered");
    assert_eq!(ask(addr), Some(old.id()));

    // A later upgrade is not blocked by the failed one: a second successor
    // starts. The server is stopped while it is on its way up.
    signal(old.id(), libc::SIGUSR2);
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(ask(addr), Some(old.id()));

    signal(old.id(), libc::SIGTERM);
    let status = wait_exit(&mut old, Duration::from_secs(20)).expect("the server never stopped");
    assert!(status.success(), "{status}");
    assert!(ask(addr).is_none(), "an ordinary stop still closes the port");

    // Every successor started is gone: the failed one stopped, and the one
    // pending at shutdown stopped with the server, not left holding the port.
    let started: Vec<u32> = std::fs::read_to_string(&pids_file).unwrap().lines().map(|l| l.parse().unwrap()).collect();
    let _ = std::fs::remove_file(&pids_file);
    assert_eq!(started.len(), 2, "two upgrade attempts, two successors: {started:?}");
    let deadline = Instant::now() + Duration::from_secs(5);
    while started.iter().any(|&p| alive(p)) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    for pid in started {
        assert!(!alive(pid), "successor {pid} outlived the server");
    }
}

/// The deploy layout: `releases/<ver>/` each holding the binary and its
/// files, `current` pointing at one. An upgrade after `current` moves must run
/// the release it points to now — binary *and* working directory — not the
/// one the old process was loaded from.
#[test]
fn an_upgrade_follows_the_current_symlink_to_the_new_release() {
    let root = std::env::temp_dir().join(format!("kw-releases-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    for version in ["v1", "v2"] {
        let bin = root.join("releases").join(version).join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        std::fs::copy(std::env::current_exe().unwrap(), bin.join("app")).unwrap();
        std::fs::write(root.join("releases").join(version).join("RELEASE"), version).unwrap();
    }
    let current = root.join("current");
    std::os::unix::fs::symlink(root.join("releases/v1"), &current).unwrap();

    let addr = free_addr();
    let mut old = Command::new(current.join("bin/app"))
        .args(harness_args())
        .current_dir(&current)
        .env("PWD", &current)
        .env(ROLE, "1")
        .env(ADDR, addr.to_string())
        .env(AS_STARTED, "1")
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    wait_serving(addr);
    assert_eq!(answer(addr), Some(format!("{} v1", old.id())));

    // Deploy: point `current` at v2 (atomically, as a deploy tool does), then signal.
    let next = root.join("current.next");
    std::os::unix::fs::symlink(root.join("releases/v2"), &next).unwrap();
    std::fs::rename(&next, &current).unwrap();
    signal(old.id(), libc::SIGUSR2);
    let status = wait_exit(&mut old, Duration::from_secs(20)).expect("the old server never stepped down");

    let got = answer(addr).expect("nobody serving after the upgrade");
    let new: u32 = got.split_whitespace().next().unwrap().parse().unwrap();
    stop_pid(new);
    let _ = std::fs::remove_dir_all(&root);
    assert!(status.success(), "{status}");
    assert_eq!(got, format!("{new} v2"), "the successor runs the release `current` names now");
}
