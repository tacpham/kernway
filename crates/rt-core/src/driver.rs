//! Which I/O driver a shard's reactor runs (KEP-0014).
//!
//! Each reactor picks its driver when it is created, from the process-wide
//! choice set with [`set_io_backend`]. With no choice set, the
//! `KW_SERVER_IO_BACKEND` environment variable is used: the server's
//! `server.io_backend` key, read here too so that tests below the server can
//! run under either driver. A driver the platform or kernel cannot run is never
//! fatal. The shard falls back to the readiness driver, and [`io_driver`]
//! reports why.
//!
//! [`io_driver`]: crate::io_driver

use std::fmt;
use std::str::FromStr;
use std::sync::atomic::{AtomicU8, Ordering};

/// An I/O driver choice.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IoBackend {
    /// Each platform's preferred driver, but only once it has passed the
    /// measured gate in KEP-0014. None has yet, so this is the readiness driver.
    Auto,
    /// The readiness driver: `epoll` on Linux, `kqueue` on macOS and BSD, AFD
    /// polling on Windows (all through `mio`). Spelled `epoll` or `readiness`.
    Readiness,
    /// io_uring (Linux 6.1+, where seccomp and `kernel.io_uring_disabled`
    /// allow it). Spelled `uring` or `io_uring`.
    Uring,
    /// Native IOCP on Windows: not built yet (KEP-0014 phase 3). Asking for it
    /// falls back to the readiness driver.
    Iocp,
}

impl IoBackend {
    /// The name the configuration uses for it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Readiness => "readiness",
            Self::Uring => "uring",
            Self::Iocp => "iocp",
        }
    }
}

impl fmt::Display for IoBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// An `io_backend` value that names no driver.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnknownIoBackend(pub String);

impl fmt::Display for UnknownIoBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "unknown I/O backend {:?} (expected auto, epoll, readiness, uring or iocp)",
            self.0
        )
    }
}

impl std::error::Error for UnknownIoBackend {}

impl FromStr for IoBackend {
    type Err = UnknownIoBackend;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "auto" | "" => Ok(Self::Auto),
            "epoll" | "readiness" | "kqueue" => Ok(Self::Readiness),
            "uring" | "io_uring" | "io-uring" => Ok(Self::Uring),
            "iocp" => Ok(Self::Iocp),
            _ => Err(UnknownIoBackend(s.to_owned())),
        }
    }
}

/// The environment variable read when nothing called [`set_io_backend`].
pub const IO_BACKEND_ENV: &str = "KW_SERVER_IO_BACKEND";

/// 0 = not chosen yet; otherwise `1 + IoBackend as index`.
static CHOSEN: AtomicU8 = AtomicU8::new(0);

const ORDER: [IoBackend; 4] = [IoBackend::Auto, IoBackend::Readiness, IoBackend::Uring, IoBackend::Iocp];

/// Choose the driver for reactors created from now on. Reactors that already
/// exist keep theirs, so call this before the shards start.
pub fn set_io_backend(backend: IoBackend) {
    let index = ORDER.iter().position(|b| *b == backend).unwrap_or(0);
    CHOSEN.store(index as u8 + 1, Ordering::Relaxed);
}

/// The driver new reactors will ask for: the last [`set_io_backend`], else
/// `KW_SERVER_IO_BACKEND`, else [`IoBackend::Auto`]. An unreadable
/// environment value counts as `auto`. The server validates its own config
/// and refuses to start on a bad value; this path only serves tests and tools.
pub fn requested_io_backend() -> IoBackend {
    match CHOSEN.load(Ordering::Relaxed) {
        0 => std::env::var(IO_BACKEND_ENV)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(IoBackend::Auto),
        n => ORDER[usize::from(n - 1).min(ORDER.len() - 1)],
    }
}

/// What a reactor is running, as reported by [`io_driver`](crate::io_driver).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IoDriver {
    /// What was asked for.
    pub requested: IoBackend,
    /// What runs: [`IoBackend::Readiness`] or [`IoBackend::Uring`].
    pub running: IoBackend,
    /// Whether TCP streams do completion I/O (io_uring with a provided-buffer
    /// ring): reads from completion receives, writes as batched completion
    /// sends, rather than readiness with `recv` and `writev`.
    pub completion_io: bool,
    /// Why the request could not be met, when `running` is not what was asked
    /// (`auto` resolving to the readiness driver is not a fallback).
    pub fallback: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_spelling_in_the_kep_parses() {
        for (text, want) in [
            ("auto", IoBackend::Auto),
            ("epoll", IoBackend::Readiness),
            ("readiness", IoBackend::Readiness),
            (" Uring ", IoBackend::Uring),
            ("io_uring", IoBackend::Uring),
            ("iocp", IoBackend::Iocp),
        ] {
            assert_eq!(text.parse::<IoBackend>().unwrap(), want, "{text}");
        }
        let bad = "epol".parse::<IoBackend>().unwrap_err();
        assert!(bad.to_string().contains("epol"));
    }

    #[test]
    fn display_round_trips() {
        for b in ORDER {
            assert_eq!(b.to_string().parse::<IoBackend>().unwrap(), b);
        }
    }
}
