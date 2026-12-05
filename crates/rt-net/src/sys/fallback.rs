//! Non-Unix platforms — currently Windows.
//!
//! Windows has no `SO_REUSEPORT`. The plan in
//! `docs/design/modules/rt-net.md` is a single shared listener whose accepts
//! are dispatched by IOCP; until that is written, binding falls back to one
//! ordinary listener and [`bootstrap_shards`](crate::bootstrap_shards) drops to
//! a single shard rather than pretending to scale.

use std::io;
use std::net::{SocketAddr, TcpListener};

pub(super) const SUPPORTS_REUSEPORT: bool = false;
pub(super) const BALANCES_REUSEPORT: bool = false;

pub(super) fn bind_listener(
    addr: SocketAddr,
    _backlog: i32,
    _reuseport: bool,
) -> io::Result<TcpListener> {
    // `backlog` is not configurable through the std API; it uses the system
    // default, which is adequate until the IOCP path lands.
    TcpListener::bind(addr)
}

// Zero-downtime upgrade (KEP-0015) needs descriptor inheritance, which this
// platform does not have in the Unix form; Windows' WSADuplicateSocket is the
// way, not written yet.
pub(super) const SUPPORTS_UPGRADE: bool = false;

fn unsupported() -> io::Error {
    io::Error::new(io::ErrorKind::Unsupported, "zero-downtime upgrade is not implemented on this platform")
}

pub(super) fn adopt_listener(_fd: i32) -> io::Result<TcpListener> {
    Err(unsupported())
}

pub(super) fn adopt_pipe(_fd: i32) -> io::Result<std::fs::File> {
    Err(unsupported())
}

pub(super) fn parent_pid() -> u32 {
    0
}

pub(super) fn pipe() -> io::Result<(std::fs::File, std::fs::File)> {
    Err(unsupported())
}

pub(super) fn spawn_keeping(_command: &mut std::process::Command, _keep: Vec<i32>) -> io::Result<std::process::Child> {
    Err(unsupported())
}

pub(super) fn terminate(_pid: u32) {}

pub(super) fn sd_notify(_socket: &std::ffi::OsStr, _message: &str) -> io::Result<()> {
    Err(unsupported())
}
