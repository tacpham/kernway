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
use std::sync::Mutex;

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
    /// The io_uring tuning the shard's ring was built with, when io_uring runs.
    pub uring: Option<UringConfig>,
    /// Why the request could not be met, when `running` is not what was asked
    /// (`auto` resolving to the readiness driver is not a fallback).
    pub fallback: Option<String>,
}

/// Tuning for the io_uring driver: the server's `server.uring.*` keys.
///
/// Each shard holds `recv_buffers × recv_buffer_size` bytes of receive
/// buffers (8 MiB by default). A connection holds at most one of them, and
/// only between an arrival and the read it wakes. So the ring bounds how many
/// connections can have data waiting at the same moment, not how many are
/// open. Past it, receives wait for buffers to come back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UringConfig {
    /// Receive buffers per shard: a power of two, at most 32768.
    pub recv_buffers: u16,
    /// Bytes per receive buffer: 1 KiB to 1 MiB.
    pub recv_buffer_size: u32,
    /// Bytes one connection may have queued to send before its writers wait:
    /// at least 16 KiB.
    pub send_budget: usize,
}

impl Default for UringConfig {
    fn default() -> Self {
        Self { recv_buffers: 512, recv_buffer_size: 16 * 1024, send_budget: 256 * 1024 }
    }
}

impl UringConfig {
    /// Why this cannot be used, if it cannot.
    ///
    /// # Errors
    /// The first field out of range, named as its configuration key.
    pub fn check(&self) -> Result<(), InvalidUringConfig> {
        let bad = |key: &str, why: &str| Err(InvalidUringConfig(format!("server.uring.{key}: {why}")));
        if !self.recv_buffers.is_power_of_two() || self.recv_buffers > 32768 {
            return bad("recv_buffers", "must be a power of two from 1 to 32768");
        }
        if !(1024..=1024 * 1024).contains(&self.recv_buffer_size) {
            return bad("recv_buffer_size", "must be from 1024 to 1048576 bytes");
        }
        if self.send_budget < 16 * 1024 {
            return bad("send_budget", "must be at least 16384 bytes");
        }
        Ok(())
    }
}

/// A [`UringConfig`] with a field out of range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidUringConfig(pub String);

impl fmt::Display for InvalidUringConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for InvalidUringConfig {}

// Lock: set by configuration and read when a shard builds its driver.
static URING: Mutex<Option<UringConfig>> = Mutex::new(None);

/// Set the io_uring tuning for reactors created from now on (call before the
/// shards start).
///
/// # Errors
/// A field out of range ([`UringConfig::check`]); nothing changes then.
pub fn set_uring_config(config: UringConfig) -> Result<(), InvalidUringConfig> {
    config.check()?;
    *URING.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(config);
    Ok(())
}

/// The io_uring tuning new reactors use: the last [`set_uring_config`], else
/// the defaults.
pub fn uring_config() -> UringConfig {
    URING.lock().unwrap_or_else(std::sync::PoisonError::into_inner).unwrap_or_default()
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
    fn uring_limits_are_checked() {
        assert!(UringConfig::default().check().is_ok());
        let with = |f: fn(&mut UringConfig)| {
            let mut c = UringConfig::default();
            f(&mut c);
            c.check().unwrap_err().to_string()
        };
        assert!(with(|c| c.recv_buffers = 500).contains("recv_buffers"));
        assert!(with(|c| c.recv_buffers = 0).contains("recv_buffers"));
        assert!(with(|c| c.recv_buffer_size = 512).contains("recv_buffer_size"));
        assert!(with(|c| c.send_budget = 1000).contains("send_budget"));
        assert!(set_uring_config(UringConfig { recv_buffers: 3, ..UringConfig::default() }).is_err());
    }

    #[test]
    fn display_round_trips() {
        for b in ORDER {
            assert_eq!(b.to_string().parse::<IoBackend>().unwrap(), b);
        }
    }
}
