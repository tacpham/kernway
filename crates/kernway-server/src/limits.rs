//! How long and how much the server gives one client before it stops waiting.
//!
//! Every bound here answers one way a single client can hold resources that
//! other clients need:
//!
//! | Bound | Stops | On breach |
//! |---|---|---|
//! | [`head_timeout`](ServerLimits::head_timeout) | a request head sent a byte at a time (slowloris) | `408`, close |
//! | [`body_min_rate`](ServerLimits::body_min_rate) | a body trickled slower than the floor | `408`, close |
//! | [`request_timeout`](ServerLimits::request_timeout) | a handler that never returns | `503`, close |
//! | [`write_timeout`](ServerLimits::write_timeout) | a client that stops reading its response | close |
//! | [`max_connections`](ServerLimits::max_connections) | a flood of idle sockets | new clients wait in the backlog |
//! | [`max_spool_bytes_total`](ServerLimits::max_spool_bytes_total) | many large uploads filling the disk together | `503`, close |
//!
//! Read from `server.limits.*` in the application config (keys use `_`, so a
//! `KW_SERVER__LIMITS__HEAD_TIMEOUT` environment variable can override them), or
//! set in code with [`AppBuilder::limits`](crate::AppBuilder::limits).
//!
//! ```properties
//! server.limits.head_timeout=10s
//! server.limits.body_min_rate=1024
//! # "off" disables
//! server.limits.request_timeout=60s
//! server.limits.write_timeout=30s
//! # per shard
//! server.limits.max_connections=10000
//! server.limits.max_spool_bytes_total=8589934592
//! ```

use std::time::{Duration, Instant};

use kernway_config::Config;

/// Per-client bounds on time and resources. See the [module docs](self).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerLimits {
    /// Longest a request head (request line and headers) may take to arrive,
    /// counted from its first byte. Default 10s.
    ///
    /// The keep-alive idle timeout bounds each *pause*; this bounds the whole
    /// head, so a client cannot hold the connection by sending one byte just
    /// inside every pause.
    pub head_timeout: Duration,
    /// Slowest average rate, in bytes per second, a request body may arrive at
    /// once [`body_rate_grace`](Self::body_rate_grace) has passed. Default 1024
    /// (1 KiB/s, far below any real client). `0` disables the floor.
    pub body_min_rate: u64,
    /// How long a body may arrive at any rate before the floor applies, so a
    /// slow start (TCP slow start, a phone waking its radio) is not cut off.
    /// Default 5s.
    pub body_rate_grace: Duration,
    /// Longest a handler (with its middleware) may run before the client gets
    /// `503` and the handler is dropped. Default 60s; `None` waits forever.
    ///
    /// Covers producing the response, not sending it: a streamed or chunked
    /// body, a file download, or a WebSocket runs as long as it needs.
    pub request_timeout: Option<Duration>,
    /// Longest the server waits for a client to take the next part of its
    /// response (up to 256 KiB) before closing. Default 30s.
    ///
    /// A progress deadline, not a total: a large download to a slow client
    /// runs as long as it keeps reading.
    pub write_timeout: Duration,
    /// Most open connections per shard. At the limit the shard stops accepting
    /// until one closes. Default 10 000.
    pub max_connections: usize,
    /// Most bytes all spooled request bodies may hold on disk together. An
    /// upload that would take the total past it is refused with `503`. Default
    /// 8 GiB.
    pub max_spool_bytes_total: u64,
}

impl Default for ServerLimits {
    fn default() -> Self {
        Self {
            head_timeout: Duration::from_secs(10),
            body_min_rate: 1024,
            body_rate_grace: Duration::from_secs(5),
            request_timeout: Some(Duration::from_secs(60)),
            write_timeout: Duration::from_secs(30),
            max_connections: rt_net::DEFAULT_MAX_CONNECTIONS,
            max_spool_bytes_total: 8 * 1024 * 1024 * 1024,
        }
    }
}

impl ServerLimits {
    /// The defaults, with any `server.limits.*` key in `config` applied over
    /// them. A key whose value does not parse is ignored with a warning rather
    /// than failing startup with a limit nobody chose.
    pub fn from_config(config: &Config) -> Self {
        let mut limits = Self::default();
        let duration = |key: &str| {
            let raw = config.get_str(key)?;
            match parse_duration(raw) {
                Some(d) => Some(d),
                None => {
                    kernway_log::warn!(target: "kernway_server", "ignoring {key}={raw}: not a duration (use 10s, 500ms, 2m)");
                    None
                }
            }
        };
        let number = |key: &str| {
            let raw = config.get_str(key)?;
            match raw.trim().parse::<u64>() {
                Ok(n) => Some(n),
                Err(_) => {
                    kernway_log::warn!(target: "kernway_server", "ignoring {key}={raw}: not a whole number");
                    None
                }
            }
        };
        if let Some(d) = duration("server.limits.head_timeout") {
            limits.head_timeout = d;
        }
        if let Some(n) = number("server.limits.body_min_rate") {
            limits.body_min_rate = n;
        }
        if let Some(d) = duration("server.limits.body_rate_grace") {
            limits.body_rate_grace = d;
        }
        if let Some(raw) = config.get_str("server.limits.request_timeout") {
            if is_off(raw) {
                limits.request_timeout = None;
            } else if let Some(d) = duration("server.limits.request_timeout") {
                limits.request_timeout = Some(d);
            }
        }
        if let Some(d) = duration("server.limits.write_timeout") {
            limits.write_timeout = d;
        }
        if let Some(n) = number("server.limits.max_connections") {
            limits.max_connections = usize::try_from(n).unwrap_or(usize::MAX).max(1);
        }
        if let Some(n) = number("server.limits.max_spool_bytes_total") {
            limits.max_spool_bytes_total = n;
        }
        limits
    }
}

fn is_off(raw: &str) -> bool {
    matches!(raw.trim().to_ascii_lowercase().as_str(), "off" | "none" | "0")
}

/// Parse `"10s"`, `"500ms"`, `"2m"`, `"1h"`, or a bare number of seconds.
pub(crate) fn parse_duration(raw: &str) -> Option<Duration> {
    let raw = raw.trim();
    let split = raw.find(|c: char| !c.is_ascii_digit()).unwrap_or(raw.len());
    let (digits, unit) = raw.split_at(split);
    let n: u64 = digits.parse().ok()?;
    match unit.trim() {
        "" | "s" => Some(Duration::from_secs(n)),
        "ms" => Some(Duration::from_millis(n)),
        "m" => Some(Duration::from_secs(n.checked_mul(60)?)),
        "h" => Some(Duration::from_secs(n.checked_mul(3600)?)),
        _ => None,
    }
}

/// Tracks one body upload against [`ServerLimits::body_min_rate`].
pub(crate) struct BodyClock {
    started: Instant,
    received: u64,
    min_rate: u64,
    grace: Duration,
}

impl BodyClock {
    pub(crate) fn start(limits: &ServerLimits) -> Self {
        Self {
            started: Instant::now(),
            received: 0,
            min_rate: limits.body_min_rate,
            grace: limits.body_rate_grace,
        }
    }

    /// Count `n` more bytes; `false` once the body has fallen below the floor.
    pub(crate) fn record(&mut self, n: usize) -> bool {
        self.received += n as u64;
        self.on_pace()
    }

    fn on_pace(&self) -> bool {
        if self.min_rate == 0 {
            return true;
        }
        let elapsed = self.started.elapsed();
        let Some(rated) = elapsed.checked_sub(self.grace) else {
            return true;
        };
        // received >= min_rate * rated_seconds, in integer milliseconds.
        let owed = u128::from(self.min_rate) * rated.as_millis() / 1000;
        u128::from(self.received) >= owed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations_parse_with_or_without_a_unit() {
        assert_eq!(parse_duration("10s"), Some(Duration::from_secs(10)));
        assert_eq!(parse_duration("250ms"), Some(Duration::from_millis(250)));
        assert_eq!(parse_duration("2m"), Some(Duration::from_secs(120)));
        assert_eq!(parse_duration("1h"), Some(Duration::from_secs(3600)));
        assert_eq!(parse_duration(" 7 "), Some(Duration::from_secs(7)));
        assert_eq!(parse_duration("ten"), None);
        assert_eq!(parse_duration("5d"), None);
    }

    #[test]
    fn config_keys_override_the_defaults() {
        let config = Config::builder()
            .set("server.limits.head_timeout", "3s")
            .set("server.limits.request_timeout", "off")
            .set("server.limits.max_connections", "42")
            .set("server.limits.write_timeout", "nonsense")
            .build();
        let limits = ServerLimits::from_config(&config);
        assert_eq!(limits.head_timeout, Duration::from_secs(3));
        assert_eq!(limits.request_timeout, None);
        assert_eq!(limits.max_connections, 42);
        assert_eq!(
            limits.write_timeout,
            ServerLimits::default().write_timeout,
            "a value that does not parse keeps the default"
        );
    }

    #[test]
    fn a_body_within_its_grace_is_never_too_slow() {
        let limits = ServerLimits {
            body_min_rate: 1_000_000,
            body_rate_grace: Duration::from_secs(60),
            ..ServerLimits::default()
        };
        let mut clock = BodyClock::start(&limits);
        assert!(clock.record(1));
    }

    #[test]
    fn a_trickled_body_falls_below_the_floor_after_its_grace() {
        let limits = ServerLimits {
            body_min_rate: 1_000_000,
            body_rate_grace: Duration::from_millis(10),
            ..ServerLimits::default()
        };
        let mut clock = BodyClock::start(&limits);
        std::thread::sleep(Duration::from_millis(60));
        assert!(!clock.record(1), "1 byte in 50ms is far under 1 MB/s");
    }

    #[test]
    fn a_zero_floor_disables_the_check() {
        let limits = ServerLimits {
            body_min_rate: 0,
            body_rate_grace: Duration::ZERO,
            ..ServerLimits::default()
        };
        let mut clock = BodyClock::start(&limits);
        std::thread::sleep(Duration::from_millis(5));
        assert!(clock.record(0));
    }
}
