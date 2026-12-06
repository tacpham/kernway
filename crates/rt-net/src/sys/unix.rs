//! Unix socket setup — `SO_REUSEADDR` / `SO_REUSEPORT` before `bind(2)`.
//!
//! `std::net::TcpListener::bind` binds immediately, so it cannot be used here:
//! `SO_REUSEPORT` is only meaningful when set on the socket *before* it binds.
//! Hence the raw `socket`/`setsockopt`/`bind`/`listen` sequence.

use std::io;
use std::mem;
use std::net::{SocketAddr, TcpListener};
use std::os::fd::{FromRawFd, OwnedFd};

pub(super) const SUPPORTS_REUSEPORT: bool = true;

/// Only Linux hashes connections across `SO_REUSEPORT` sockets; the BSD option
/// merely permits the shared bind. See `super::balances_reuseport`.
pub(super) const BALANCES_REUSEPORT: bool = cfg!(target_os = "linux");

pub(super) fn bind_listener(
    addr: SocketAddr,
    backlog: i32,
    reuseport: bool,
) -> io::Result<TcpListener> {
    let domain = match addr {
        SocketAddr::V4(_) => libc::AF_INET,
        SocketAddr::V6(_) => libc::AF_INET6,
    };

    // SAFETY: a plain `socket(2)` call with constant, valid arguments.
    let fd = unsafe { libc::socket(domain, libc::SOCK_STREAM, 0) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // Take ownership immediately so every `?` below closes the fd.
    // SAFETY: `fd` is a fresh, valid, exclusively-owned descriptor.
    let owned = unsafe { OwnedFd::from_raw_fd(fd) };

    set_cloexec(fd)?;
    // Lets a restarted server rebind while old connections sit in TIME_WAIT.
    setsockopt_bool(fd, libc::SOL_SOCKET, libc::SO_REUSEADDR, true)?;
    if reuseport {
        setsockopt_bool(fd, libc::SOL_SOCKET, libc::SO_REUSEPORT, true)?;
    }

    bind_addr(fd, addr)?;

    // SAFETY: `fd` is a valid bound socket; `backlog` is an ordinary int.
    if unsafe { libc::listen(fd, backlog) } < 0 {
        return Err(io::Error::last_os_error());
    }

    Ok(TcpListener::from(owned))
}

/// Without `FD_CLOEXEC` the listener leaks into every child process, which keeps
/// the port occupied after the server exits.
fn set_cloexec(fd: i32) -> io::Result<()> {
    // SAFETY: `F_GETFD` only reads the flags of a descriptor we own.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
    if flags < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: sets exactly one additional flag on the same owned descriptor.
    if unsafe { libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn setsockopt_bool(fd: i32, level: i32, name: i32, value: bool) -> io::Result<()> {
    let value: libc::c_int = value.into();
    // SAFETY: `value` is a live `c_int` for the duration of the call and its
    // size is passed exactly — the layout every SOL_SOCKET boolean option wants.
    let rc = unsafe {
        libc::setsockopt(
            fd,
            level,
            name,
            std::ptr::addr_of!(value).cast(),
            mem::size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    if rc < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn bind_addr(fd: i32, addr: SocketAddr) -> io::Result<()> {
    let rc = match addr {
        SocketAddr::V4(v4) => {
            // SAFETY: `sockaddr_in` is a POD struct; all-zero is a valid value
            // and every field that matters is written below.
            let mut raw: libc::sockaddr_in = unsafe { mem::zeroed() };
            raw.sin_family = libc::AF_INET as libc::sa_family_t;
            raw.sin_port = v4.port().to_be();
            // `octets()` is already network byte order, so reading them as a
            // native u32 yields the correct `in_addr` on either endianness.
            raw.sin_addr.s_addr = u32::from_ne_bytes(v4.ip().octets());
            set_sin_len(&mut raw);
            // SAFETY: `raw` is a fully initialised `sockaddr_in` and the length
            // passed matches its type exactly.
            unsafe {
                libc::bind(
                    fd,
                    std::ptr::addr_of!(raw).cast(),
                    mem::size_of::<libc::sockaddr_in>() as libc::socklen_t,
                )
            }
        }
        SocketAddr::V6(v6) => {
            // SAFETY: as above, for `sockaddr_in6`.
            let mut raw: libc::sockaddr_in6 = unsafe { mem::zeroed() };
            raw.sin6_family = libc::AF_INET6 as libc::sa_family_t;
            raw.sin6_port = v6.port().to_be();
            raw.sin6_addr.s6_addr = v6.ip().octets();
            raw.sin6_flowinfo = v6.flowinfo();
            raw.sin6_scope_id = v6.scope_id();
            set_sin6_len(&mut raw);
            // SAFETY: as above.
            unsafe {
                libc::bind(
                    fd,
                    std::ptr::addr_of!(raw).cast(),
                    mem::size_of::<libc::sockaddr_in6>() as libc::socklen_t,
                )
            }
        }
    };
    if rc < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

// BSD-derived kernels (macOS included) carry a length byte in the sockaddr.
// Linux has no such field, so these are no-ops there.

#[cfg(any(
    target_vendor = "apple",
    target_os = "freebsd",
    target_os = "netbsd",
    target_os = "openbsd"
))]
fn set_sin_len(raw: &mut libc::sockaddr_in) {
    raw.sin_len = mem::size_of::<libc::sockaddr_in>() as u8;
}

#[cfg(not(any(
    target_vendor = "apple",
    target_os = "freebsd",
    target_os = "netbsd",
    target_os = "openbsd"
)))]
fn set_sin_len(_raw: &mut libc::sockaddr_in) {}

#[cfg(any(
    target_vendor = "apple",
    target_os = "freebsd",
    target_os = "netbsd",
    target_os = "openbsd"
))]
fn set_sin6_len(raw: &mut libc::sockaddr_in6) {
    raw.sin6_len = mem::size_of::<libc::sockaddr_in6>() as u8;
}

#[cfg(not(any(
    target_vendor = "apple",
    target_os = "freebsd",
    target_os = "netbsd",
    target_os = "openbsd"
)))]
fn set_sin6_len(_raw: &mut libc::sockaddr_in6) {}

// --- Zero-downtime upgrade (KEP-0015) ---------------------------------------

pub(super) const SUPPORTS_UPGRADE: bool = true;

/// Take ownership of `fd`, a listening TCP socket a predecessor or systemd
/// left open in this process. Refused, and left alone, unless it is one: a
/// number pointing at a file or a connected socket must not be turned into a
/// listener and closed under whoever owns it.
pub(super) fn adopt_listener(fd: i32) -> io::Result<TcpListener> {
    let not_listener = |why: &str| io::Error::new(io::ErrorKind::InvalidInput, format!("inherited descriptor {fd}: {why}"));
    // SAFETY: `F_GETFD` only reads a descriptor's flags; a bad number is EBADF.
    if fd < 0 || unsafe { libc::fcntl(fd, libc::F_GETFD) } < 0 {
        return Err(not_listener("not an open descriptor"));
    }
    if getsockopt_int(fd, libc::SOL_SOCKET, libc::SO_TYPE).ok() != Some(libc::SOCK_STREAM) {
        return Err(not_listener("not a stream socket"));
    }
    match getsockopt_int(fd, libc::SOL_SOCKET, libc::SO_ACCEPTCONN) {
        // Any non-zero value: Linux answers 1, some BSDs the option's bit.
        Ok(0) => return Err(not_listener("not listening")),
        Ok(_) => {}
        // macOS cannot answer the question: settle for bound and unconnected.
        Err(e) if e.raw_os_error() == Some(libc::ENOPROTOOPT) => {
            if !bound_unconnected(fd) {
                return Err(not_listener("not a bound, unconnected socket"));
            }
        }
        Err(_) => return Err(not_listener("not listening")),
    }
    set_cloexec(fd)?;
    // SAFETY: checked above to be an open, listening stream socket, which
    // nothing else in this process owns: it was passed to us to take.
    let listener = TcpListener::from(unsafe { OwnedFd::from_raw_fd(fd) });
    match listener.local_addr() {
        Ok(_) => Ok(listener),
        // A Unix-domain listener: give the number back untouched.
        Err(_) => {
            use std::os::fd::IntoRawFd;
            let _ = listener.into_raw_fd();
            Err(not_listener("not a TCP socket"))
        }
    }
}

/// Take ownership of the write end of the readiness pipe a predecessor passed.
pub(super) fn adopt_pipe(fd: i32) -> io::Result<std::fs::File> {
    // SAFETY: as in `adopt_listener`, the descriptor is checked to be open first.
    if fd < 0 || unsafe { libc::fcntl(fd, libc::F_GETFD) } < 0 {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, format!("inherited descriptor {fd}: not open")));
    }
    set_cloexec(fd)?;
    // SAFETY: open, and passed to this process for it alone to write and close.
    Ok(std::fs::File::from(unsafe { OwnedFd::from_raw_fd(fd) }))
}

/// Bound to a port, connected to nobody: what a listener looks like where
/// `SO_ACCEPTCONN` cannot be read.
fn bound_unconnected(fd: i32) -> bool {
    // SAFETY: `sockaddr_storage` is plain data, large enough for any address;
    // `len` tells the kernel its size.
    let mut addr: libc::sockaddr_storage = unsafe { mem::zeroed() };
    let mut len = mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t;
    // SAFETY: as above; the kernel writes at most `len` bytes.
    let peer = unsafe { libc::getpeername(fd, std::ptr::addr_of_mut!(addr).cast(), &mut len) };
    if peer == 0 || io::Error::last_os_error().raw_os_error() != Some(libc::ENOTCONN) {
        return false;
    }
    let mut len = mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t;
    // SAFETY: as above.
    unsafe { libc::getsockname(fd, std::ptr::addr_of_mut!(addr).cast(), &mut len) == 0 }
}

fn getsockopt_int(fd: i32, level: i32, name: i32) -> io::Result<libc::c_int> {
    let mut value: libc::c_int = 0;
    let mut len = mem::size_of::<libc::c_int>() as libc::socklen_t;
    // SAFETY: `value` and `len` are live for the call and `len` is its size.
    let rc = unsafe { libc::getsockopt(fd, level, name, std::ptr::addr_of_mut!(value).cast(), &mut len) };
    if rc < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(value)
}

/// A pipe whose ends both close on exec (the one the child needs is opened
/// up for it alone, in [`spawn_keeping`]).
pub(super) fn pipe() -> io::Result<(std::fs::File, OwnedFd)> {
    let mut fds = [0 as libc::c_int; 2];
    // SAFETY: `fds` has room for the two descriptors `pipe` writes.
    if unsafe { libc::pipe(fds.as_mut_ptr()) } < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: both were just created and belong to nobody else.
    let (read, write) = unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) };
    set_cloexec(fds[0])?;
    set_cloexec(fds[1])?;
    Ok((std::fs::File::from(read), write))
}

/// Start `command` with `keep` still open in the child — and only in the
/// child: they stay close-on-exec here, so no other process this one starts
/// inherits them.
///
/// Nothing else reaches the child, even a descriptor this process has not yet
/// marked close-on-exec: on macOS `accept` cannot set the flag atomically, so
/// a connection another shard accepts while this forks would otherwise live
/// on in the successor, and its client would wait for an end that never
/// comes (seen: one connection in thousands, during an upgrade). So the child
/// marks every descriptor above stderr close-on-exec before clearing the flag
/// on `keep`.
pub(super) fn spawn_keeping(command: &mut std::process::Command, keep: Vec<i32>) -> io::Result<std::process::Child> {
    use std::os::unix::process::CommandExt;
    let limit = descriptor_limit();
    // SAFETY: runs in the forked child before exec, where only async-signal-
    // safe calls are allowed; `fcntl` and `syscall(close_range)` are, and
    // `keep` is only read.
    unsafe {
        command.pre_exec(move || {
            cloexec_from(3, limit);
            for &fd in &keep {
                let flags = libc::fcntl(fd, libc::F_GETFD);
                if flags < 0 || libc::fcntl(fd, libc::F_SETFD, flags & !libc::FD_CLOEXEC) < 0 {
                    return Err(io::Error::last_os_error());
                }
            }
            Ok(())
        });
    }
    command.spawn()
}

/// One past the highest descriptor this process can hold (its soft
/// `RLIMIT_NOFILE`, at most 1 << 20).
fn descriptor_limit() -> i32 {
    let mut lim = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
    // SAFETY: `lim` is a valid out-parameter.
    let cur = if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) } == 0 { lim.rlim_cur } else { 1 << 16 };
    i32::try_from(cur.min(1 << 20)).unwrap_or(1 << 20)
}

/// Mark every descriptor from `first` up close-on-exec. Async-signal-safe.
///
/// # Safety
/// Only for a forked child before exec, or a process that means every
/// descriptor from `first` up to close at its next exec.
unsafe fn cloexec_from(first: i32, limit: i32) {
    #[cfg(target_os = "linux")]
    {
        // One call where the kernel has it (5.11+).
        // SAFETY: flags only change; no descriptor is closed.
        #[allow(clippy::cast_sign_loss)] // `first` is a small positive number
        let r = unsafe { libc::syscall(libc::SYS_close_range, first as libc::c_uint, libc::c_uint::MAX, libc::CLOSE_RANGE_CLOEXEC) };
        if r == 0 {
            return;
        }
    }
    for fd in first..limit {
        // SAFETY: on a closed descriptor these fail with EBADF and change nothing.
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
        if flags >= 0 && flags & libc::FD_CLOEXEC == 0 {
            // SAFETY: as above.
            unsafe { libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC) };
        }
    }
}

pub(super) fn parent_pid() -> u32 {
    // SAFETY: `getppid` cannot fail.
    unsafe { libc::getppid() as u32 }
}

pub(super) fn terminate(pid: u32) {
    // SAFETY: a signal to a child this process started and has not reaped.
    unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) };
}

/// Send `message` to systemd's notification socket (`sd_notify(3)`): a path,
/// or on Linux an abstract name written `@name`.
pub(super) fn sd_notify(socket: &std::ffi::OsStr, message: &str) -> io::Result<()> {
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::net::UnixDatagram;
    let sock = UnixDatagram::unbound()?;
    let bytes = socket.as_bytes();
    if let Some(name) = bytes.strip_prefix(b"@") {
        return send_abstract(&sock, name, message);
    }
    sock.send_to(message.as_bytes(), std::path::Path::new(socket)).map(drop)
}

#[cfg(target_os = "linux")]
fn send_abstract(sock: &std::os::unix::net::UnixDatagram, name: &[u8], message: &str) -> io::Result<()> {
    use std::os::linux::net::SocketAddrExt;
    let addr = std::os::unix::net::SocketAddr::from_abstract_name(name)?;
    sock.send_to_addr(message.as_bytes(), &addr).map(drop)
}

#[cfg(not(target_os = "linux"))]
fn send_abstract(_sock: &std::os::unix::net::UnixDatagram, _name: &[u8], _message: &str) -> io::Result<()> {
    Err(io::Error::new(io::ErrorKind::Unsupported, "abstract socket names exist only on Linux"))
}
