//! Platform layer — socket options that must be set *before* `bind`.
//!
//! Same rule as `rt-core`: `#[cfg(target_os = …)]` lives here and nowhere else.

use std::io;
use std::net::{SocketAddr, TcpListener};

#[cfg(unix)]
mod unix;
#[cfg(unix)]
use unix as imp;

#[cfg(not(unix))]
mod fallback;
#[cfg(not(unix))]
use fallback as imp;

/// Can this platform give each shard its own listener on one port?
pub fn supports_reuseport() -> bool {
    imp::SUPPORTS_REUSEPORT
}

/// Does the kernel *distribute* incoming connections across those listeners?
///
/// Linux (3.9+) hashes each connection to one `SO_REUSEPORT` socket, which is
/// what makes shard-local accept queues work. The BSD/macOS option of the same
/// name only relaxes the bind conflict — it does not load-balance, so on macOS
/// the shards bind successfully but the accept distribution is lopsided.
/// Fine for development; the benchmark numbers in ROADMAP only mean something
/// on Linux.
pub fn balances_reuseport() -> bool {
    imp::BALANCES_REUSEPORT
}

/// Create a listening socket, optionally with `SO_REUSEPORT` set before bind.
pub fn bind_listener(addr: SocketAddr, backlog: i32, reuseport: bool) -> io::Result<TcpListener> {
    imp::bind_listener(addr, backlog, reuseport)
}

/// Whether this platform can hand its listeners to a new process
/// ([`Upgrader`](crate::Upgrader), KEP-0015).
pub fn supports_upgrade() -> bool {
    imp::SUPPORTS_UPGRADE
}

/// Own `fd`, which must be a listening TCP socket left open in this process.
pub(crate) fn adopt_listener(fd: i32) -> io::Result<TcpListener> {
    imp::adopt_listener(fd)
}

/// Own `fd`, the readiness pipe a predecessor passed.
pub(crate) fn adopt_pipe(fd: i32) -> io::Result<std::fs::File> {
    imp::adopt_pipe(fd)
}

/// A pipe for readiness: the read end here, the write end for a child.
pub(crate) fn pipe() -> io::Result<(std::fs::File, Descriptor)> {
    imp::pipe()
}

/// What [`pipe`] hands a child: a descriptor this process owns.
#[cfg(unix)]
pub(crate) type Descriptor = std::os::fd::OwnedFd;
#[cfg(not(unix))]
pub(crate) type Descriptor = std::fs::File;

/// The number a child sees for `fd` (the same one: `fork` keeps numbers).
#[cfg(unix)]
pub(crate) fn raw(fd: &impl std::os::fd::AsRawFd) -> i32 {
    fd.as_raw_fd()
}
#[cfg(not(unix))]
pub(crate) fn raw<T>(_fd: &T) -> i32 {
    -1
}

/// Start `command` with the descriptors in `keep` open in the child alone.
pub(crate) fn spawn_keeping(command: &mut std::process::Command, keep: Vec<i32>) -> io::Result<std::process::Child> {
    imp::spawn_keeping(command, keep)
}

/// This process's parent.
pub(crate) fn parent_pid() -> u32 {
    imp::parent_pid()
}

/// Ask `pid` to stop (`SIGTERM`).
pub(crate) fn terminate(pid: u32) {
    imp::terminate(pid)
}

/// Tell systemd something (`sd_notify(3)`), on the socket it named.
pub(crate) fn sd_notify(socket: &std::ffi::OsStr, message: &str) -> io::Result<()> {
    imp::sd_notify(socket, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_bind_produces_a_usable_listener() {
        let listener = bind_listener("127.0.0.1:0".parse().unwrap(), 128, false).unwrap();
        let addr = listener.local_addr().unwrap();
        assert_ne!(addr.port(), 0, "the kernel must have assigned a port");
        std::net::TcpStream::connect(addr).unwrap();
        assert!(listener.accept().is_ok());
    }

    #[test]
    fn ipv6_bind_works() {
        // Skipped rather than failed on hosts without IPv6 configured.
        if let Ok(listener) = bind_listener("[::1]:0".parse().unwrap(), 128, false) {
            assert!(listener.local_addr().unwrap().is_ipv6());
        }
    }

    #[test]
    fn two_reuseport_listeners_can_share_one_port() {
        if !supports_reuseport() {
            return;
        }
        let first = bind_listener("127.0.0.1:0".parse().unwrap(), 128, true).unwrap();
        let addr = first.local_addr().unwrap();
        let second =
            bind_listener(addr, 128, true).expect("SO_REUSEPORT must allow the second bind");
        assert_eq!(second.local_addr().unwrap(), addr);
    }

    #[test]
    fn second_bind_without_reuseport_is_rejected() {
        let first = bind_listener("127.0.0.1:0".parse().unwrap(), 128, false).unwrap();
        let addr = first.local_addr().unwrap();
        assert!(
            bind_listener(addr, 128, false).is_err(),
            "without SO_REUSEPORT the port is exclusive"
        );
    }

    #[test]
    #[cfg(unix)]
    fn only_a_listening_tcp_socket_is_adopted_and_a_refused_one_stays_open() {
        use std::os::fd::{AsRawFd, IntoRawFd};
        let listener = bind_listener("127.0.0.1:0".parse().unwrap(), 128, false).unwrap();
        let addr = listener.local_addr().unwrap();
        let adopted = adopt_listener(listener.try_clone().unwrap().into_raw_fd()).unwrap();
        assert_eq!(adopted.local_addr().unwrap(), addr);

        let client = std::net::TcpStream::connect(addr).unwrap();
        let (server_side, _) = listener.accept().unwrap();
        let file = std::fs::File::open(std::env::current_exe().unwrap()).unwrap();
        for fd in [client.as_raw_fd(), server_side.as_raw_fd(), file.as_raw_fd()] {
            let err = adopt_listener(fd).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "{err}");
            // SAFETY: only reads the flags of a descriptor still owned above.
            assert!(unsafe { libc::fcntl(fd, libc::F_GETFD) } >= 0, "a refused descriptor is left open");
        }
        assert!(adopt_listener(-1).is_err());
    }

    #[test]
    fn listener_is_close_on_exec() {
        // A leaked listener fd in a child process would hold the port open long
        // after the server exits.
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            let listener = bind_listener("127.0.0.1:0".parse().unwrap(), 128, false).unwrap();
            // SAFETY: `fcntl(F_GETFD)` only reads flags for a live fd we own.
            let flags = unsafe { libc::fcntl(listener.as_raw_fd(), libc::F_GETFD) };
            assert!(flags >= 0);
            assert_ne!(flags & libc::FD_CLOEXEC, 0, "FD_CLOEXEC must be set");
        }
    }

    /// A successor gets the descriptors it is handed and nothing else, even
    /// one not marked close-on-exec — on macOS an accepted connection is
    /// that, for a moment, and one that lived on in the successor kept its
    /// client waiting for an end that never came.
    #[cfg(unix)]
    #[test]
    fn a_successor_inherits_only_what_it_is_handed() {
        use std::io::Read;
        use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
        let pipe = || {
            let mut fds = [0; 2];
            // SAFETY: `fds` is a valid out-parameter; plain `pipe` leaves both
            // ends without close-on-exec, as a just-accepted socket is.
            assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
            // SAFETY: both were just created and are owned here alone.
            unsafe { (std::fs::File::from(OwnedFd::from_raw_fd(fds[0])), OwnedFd::from_raw_fd(fds[1])) }
        };
        let (mut stray_read, stray_write) = pipe();
        let (mut kept_read, kept_write) = pipe();
        let mut child = spawn_keeping(std::process::Command::new("sleep").arg("2"), vec![kept_write.as_raw_fd()]).unwrap();
        drop((stray_write, kept_write));
        // The stray write end was ours alone: closing it ends the pipe now.
        let started = std::time::Instant::now();
        let mut buf = Vec::new();
        stray_read.read_to_end(&mut buf).unwrap();
        let ended_in = started.elapsed();
        // The kept one lives on in the child, as a handed-over socket must.
        // SAFETY: only sets a flag on a descriptor owned above.
        unsafe { libc::fcntl(kept_read.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK) };
        let kept_still_open = kept_read.read(&mut [0; 1]).is_err();
        let _ = child.kill();
        let _ = child.wait();
        assert!(ended_in < std::time::Duration::from_secs(1), "a descriptor not handed over lived on in the child ({ended_in:?})");
        assert!(kept_still_open, "a handed-over descriptor did not reach the child");
    }
}
