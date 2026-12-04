//! Presence — *who is actually online right now*, distinct from *who has a valid
//! session*.
//!
//! A session lives for hours; it says a user *may* return, not that they are here.
//! Online is a liveness signal on a much shorter clock: "beat within the last N
//! seconds". So presence is its own concern, not a field on the session — the
//! client sends a periodic **heartbeat** (an htmx poll, an SSE keepalive, a
//! WebSocket ping), and a user counts as online while their last beat is inside the
//! window. Miss a couple of beats and they fall out automatically — no explicit
//! "went offline" event.
//!
//! Two backends, same shape as the session store: [`InMemoryPresence`] for one
//! instance, and [`RedisPresence`] (feature = `redis`) — a Redis sorted set scored
//! by last-beat timestamp — shared across instances. Errors reuse the session
//! [`StoreError`](crate::session::StoreError).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use kernway_core::layer::BoxFuture;
use rt_core::state::SharedMap;

use crate::session::StoreError;

/// Tracks liveness: a heartbeat marks a user present, and `online`/`is_online`/
/// `count` report who beat within the window. `now` is unix seconds, passed in so
/// the caller controls the clock (and tests can too).
pub trait Presence: Send + Sync {
    /// Record that `user` is alive as of `now`.
    fn heartbeat(&self, user: &str, now: u64) -> BoxFuture<'_, Result<(), StoreError>>;
    /// The users whose last beat is within the window of `now`, sorted.
    fn online(&self, now: u64) -> BoxFuture<'_, Result<Vec<String>, StoreError>>;
    /// Whether `user` has beaten within the window of `now`.
    fn is_online(&self, user: &str, now: u64) -> BoxFuture<'_, Result<bool, StoreError>>;
    /// How many users are online within the window of `now`.
    fn count(&self, now: u64) -> BoxFuture<'_, Result<usize, StoreError>>;
}

/// A retired beat: a sweep found it stale and is removing it. A heartbeat that meets
/// it retries on the map's locked path and lands in the fresh entry.
const RETIRED: u64 = u64::MAX;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Run a heartbeat's locked path until it lands on an entry that is not retired.
///
/// The map hands out the entry under its stripe lock but runs the beat after
/// releasing it. A sweep can retire that entry in between, and the beat then
/// finds it retired. That is how a fresh heartbeat was lost (1 in 20 000 on a
/// macOS runner). Each retry sees what replaced the entry, or makes one that
/// already holds the beat. A beat stale enough for a concurrent sweep could
/// in theory keep losing; that one may be dropped, so the retries are bounded.
fn retry_retired(mut attempt: impl FnMut() -> bool) {
    for _ in 0..16 {
        if attempt() {
            return;
        }
    }
}

/// In-memory presence: `user -> last-beat`. For a single instance. The map is a
/// [`SharedMap`] (KEP-0010) and each beat an atomic, so a heartbeat from a known user
/// takes no lock; reads prune anything past the window as they go.
pub struct InMemoryPresence {
    window_secs: u64,
    beats: SharedMap<String, AtomicU64>,
}

impl InMemoryPresence {
    /// A tracker whose window is `window` — a user is online for that long after
    /// their last beat.
    #[must_use]
    pub fn new(window: Duration) -> Self {
        Self {
            window_secs: window.as_secs(),
            beats: SharedMap::new(),
        }
    }

    /// Drop beats older than `since`, retiring each atomically so a concurrent
    /// heartbeat is never lost.
    fn prune(&self, since: u64) {
        self.beats.retain(|_, beat| {
            let mut seen = beat.load(Ordering::SeqCst);
            loop {
                if seen != RETIRED && seen >= since {
                    return true;
                }
                match beat.compare_exchange(seen, RETIRED, Ordering::SeqCst, Ordering::SeqCst) {
                    Ok(_) => return false,
                    Err(now) => seen = now,
                }
            }
        });
    }

    fn live(beat: &AtomicU64, since: u64) -> bool {
        let at = beat.load(Ordering::SeqCst);
        at != RETIRED && at >= since
    }

    /// The oldest beat that still counts as online at `now`.
    fn since(&self, now: u64) -> u64 {
        now.saturating_sub(self.window_secs)
    }
}

impl Presence for InMemoryPresence {
    fn heartbeat(&self, user: &str, now: u64) -> BoxFuture<'_, Result<(), StoreError>> {
        let user = user.to_string();
        Box::pin(async move {
            // Store `now` unless a sweep retired the beat meanwhile.
            let set = |beat: &AtomicU64| {
                let mut at = beat.load(Ordering::SeqCst);
                while at != RETIRED {
                    match beat.compare_exchange_weak(at, now, Ordering::SeqCst, Ordering::SeqCst) {
                        Ok(_) => return true,
                        Err(seen) => at = seen,
                    }
                }
                false
            };
            let fresh = || AtomicU64::new(now);
            if !self.beats.with_or_insert(user.clone(), fresh, set) {
                retry_retired(|| self.beats.with_or_insert_locked(user.clone(), fresh, set));
            }
            Ok(())
        })
    }

    fn online(&self, now: u64) -> BoxFuture<'_, Result<Vec<String>, StoreError>> {
        Box::pin(async move {
            let since = self.since(now);
            self.prune(since); // prune stale as we read
            let mut users = Vec::new();
            self.beats.for_each(|user, beat| {
                if Self::live(beat, since) {
                    users.push(user.clone());
                }
            });
            users.sort();
            Ok(users)
        })
    }

    fn is_online(&self, user: &str, now: u64) -> BoxFuture<'_, Result<bool, StoreError>> {
        let user = user.to_string();
        Box::pin(async move {
            let since = self.since(now);
            Ok(self.beats.with(user.as_str(), |beat| Self::live(beat, since)).unwrap_or(false))
        })
    }

    fn count(&self, now: u64) -> BoxFuture<'_, Result<usize, StoreError>> {
        Box::pin(async move {
            let since = self.since(now);
            let mut n = 0;
            self.beats.for_each(|_, beat| n += usize::from(Self::live(beat, since)));
            Ok(n)
        })
    }
}

/// One online user and how many devices they are on. Yielded by
/// [`UserPresence::online`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OnlineUser {
    /// The user identity (e.g. an email).
    pub user: String,
    /// How many of their devices have beaten within the window.
    pub devices: usize,
}

/// One live device — a single (user, device) that beat within the window, with the
/// caller-defined `meta` recorded at its last heartbeat. Yielded by
/// [`UserPresence::sessions`], the flat per-device view (e.g. for an admin device list).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeviceSession {
    /// The owning user (e.g. an email).
    pub user: String,
    /// The stable per-device id.
    pub device: String,
    /// Whatever the caller passed to [`heartbeat`](UserPresence::heartbeat) — opaque to
    /// the tracker (e.g. a JSON blob of the client IP and user-agent).
    pub meta: String,
    /// Unix seconds of this device's last beat.
    pub last_seen: u64,
}

/// Presence tracked **per user, across devices** — the two-level model that flat
/// [`Presence`] cannot express.
///
/// A person signed in on several devices is *one* online user. Each device is kept
/// alive by its own heartbeats (keyed by a stable per-device id), and the user counts
/// as online while *any* device has beaten within the window. Losing one device — its
/// beats age out, or an explicit [`forget`](UserPresence::forget) on logout — leaves
/// the user online until their last device is gone. So [`count`](UserPresence::count)
/// is a count of *people*, not connections.
///
/// Reach for this over [`Presence`] when "online" is about people but you also need to
/// know they are on N devices (multi-device login), or to sign one device out without
/// touching the others. `now` is unix seconds, passed in so the caller owns the clock.
pub trait UserPresence: Send + Sync {
    /// Record that `user` is alive on `device` as of `now`, stamping the device with
    /// caller-defined `meta` (opaque here — e.g. IP + user-agent for an admin view).
    fn heartbeat(&self, user: &str, device: &str, meta: &str, now: u64) -> BoxFuture<'_, Result<(), StoreError>>;
    /// Drop one `device` for `user` (an explicit logout), and the user too if it was
    /// their last — so a logout shows immediately, not after the window.
    fn forget(&self, user: &str, device: &str) -> BoxFuture<'_, Result<(), StoreError>>;
    /// How many distinct users are online within the window of `now`.
    fn count(&self, now: u64) -> BoxFuture<'_, Result<usize, StoreError>>;
    /// How many of `user`'s devices are live within the window of `now`.
    fn devices(&self, user: &str, now: u64) -> BoxFuture<'_, Result<usize, StoreError>>;
    /// Whether `user` has any device that beat within the window of `now`.
    fn is_online(&self, user: &str, now: u64) -> BoxFuture<'_, Result<bool, StoreError>>;
    /// Every online user with their live device count, sorted by user.
    fn online(&self, now: u64) -> BoxFuture<'_, Result<Vec<OnlineUser>, StoreError>>;
    /// Every live device as a flat list (with its `meta`), sorted by user then device —
    /// the per-device view an admin lists to act on individual sessions.
    fn sessions(&self, now: u64) -> BoxFuture<'_, Result<Vec<DeviceSession>, StoreError>>;
}

/// A user's devices: device id → (last heartbeat, payload).
type Devices = HashMap<String, (u64, String)>;

/// In-memory per-user/device presence: `user -> (device -> (last-beat, meta))`. For a
/// single instance; heartbeats are map writes, and reads prune anything past the window
/// (empty users included) as they go.
///
/// The map is a [`SharedMap`] (KEP-0010) with each user's devices behind their own
/// lock, so two users' heartbeats never wait on each other.
pub struct InMemoryUserPresence {
    window_secs: u64,
    users: SharedMap<String, Mutex<UserDevices>>,
}

/// One user's devices; `retired` once a sweep removed the user (a heartbeat that
/// meets it retries on the map's locked path).
#[derive(Default)]
struct UserDevices {
    retired: bool,
    devices: Devices,
}

impl InMemoryUserPresence {
    /// A tracker whose window is `window` — a device is online for that long after its
    /// last beat, and a user for as long as any of their devices is.
    #[must_use]
    pub fn new(window: Duration) -> Self {
        Self { window_secs: window.as_secs(), users: SharedMap::new() }
    }

    fn since(&self, now: u64) -> u64 {
        now.saturating_sub(self.window_secs)
    }

    /// Prune devices (then now-empty users) whose last beat fell outside the window.
    fn prune(&self, now: u64) {
        let since = self.since(now);
        self.users.retain(|_, user| {
            let mut user = lock(user);
            user.devices.retain(|_, (last, _)| *last >= since);
            user.retired = user.devices.is_empty();
            !user.retired
        });
    }
}

impl UserPresence for InMemoryUserPresence {
    fn heartbeat(&self, user: &str, device: &str, meta: &str, now: u64) -> BoxFuture<'_, Result<(), StoreError>> {
        let (user, device, meta) = (user.to_string(), device.to_string(), meta.to_string());
        Box::pin(async move {
            let beat = |user: &Mutex<UserDevices>| {
                let mut user = lock(user);
                if user.retired {
                    return false;
                }
                user.devices.insert(device.clone(), (now, meta.clone()));
                true
            };
            // A new entry already holds this beat. Made empty, a sweep could
            // retire it before the beat lands, for it looks like a user whose
            // devices all expired.
            let fresh = || {
                let devices = Devices::from([(device.clone(), (now, meta.clone()))]);
                Mutex::new(UserDevices { retired: false, devices })
            };
            if !self.users.with_or_insert(user.clone(), fresh, beat) {
                retry_retired(|| self.users.with_or_insert_locked(user.clone(), fresh, beat));
            }
            Ok(())
        })
    }

    fn forget(&self, user: &str, device: &str) -> BoxFuture<'_, Result<(), StoreError>> {
        let (user, device) = (user.to_string(), device.to_string());
        Box::pin(async move {
            // A user left with no devices is dropped by the next prune (every read prunes).
            self.users.with(user.as_str(), |u| lock(u).devices.remove(&device));
            Ok(())
        })
    }

    fn count(&self, now: u64) -> BoxFuture<'_, Result<usize, StoreError>> {
        Box::pin(async move {
            self.prune(now);
            Ok(self.users.len())
        })
    }

    fn devices(&self, user: &str, now: u64) -> BoxFuture<'_, Result<usize, StoreError>> {
        let user = user.to_string();
        Box::pin(async move {
            self.prune(now);
            Ok(self.users.with(user.as_str(), |u| lock(u).devices.len()).unwrap_or(0))
        })
    }

    fn is_online(&self, user: &str, now: u64) -> BoxFuture<'_, Result<bool, StoreError>> {
        let user = user.to_string();
        Box::pin(async move {
            self.prune(now);
            Ok(self.users.contains_key(user.as_str()))
        })
    }

    fn online(&self, now: u64) -> BoxFuture<'_, Result<Vec<OnlineUser>, StoreError>> {
        Box::pin(async move {
            self.prune(now);
            let mut list = Vec::new();
            self.users.for_each(|user, u| {
                let u = lock(u);
                if !u.devices.is_empty() {
                    list.push(OnlineUser { user: user.clone(), devices: u.devices.len() });
                }
            });
            list.sort_by(|a, b| a.user.cmp(&b.user));
            Ok(list)
        })
    }

    fn sessions(&self, now: u64) -> BoxFuture<'_, Result<Vec<DeviceSession>, StoreError>> {
        Box::pin(async move {
            self.prune(now);
            let mut list = Vec::new();
            self.users.for_each(|user, u| {
                for (device, (last, meta)) in &lock(u).devices {
                    list.push(DeviceSession {
                        user: user.clone(),
                        device: device.clone(),
                        meta: meta.clone(),
                        last_seen: *last,
                    });
                }
            });
            list.sort_by(|a, b| a.user.cmp(&b.user).then_with(|| a.device.cmp(&b.device)));
            Ok(list)
        })
    }
}

/// Redis-backed presence (feature = `redis`): a sorted set scored by last-beat
/// timestamp, shared across instances.
///
/// - heartbeat → `ZADD kw:presence now user`
/// - online → prune with `ZREMRANGEBYSCORE`, then `ZRANGEBYSCORE (now-window) +inf`
/// - is_online → `ZSCORE`, count → `ZCOUNT`
#[cfg(feature = "redis")]
pub use redis_impl::RedisPresence;

#[cfg(feature = "redis")]
mod redis_impl {
    use std::net::SocketAddr;
    use std::time::Duration;

    use kernway_core::layer::BoxFuture;
    use kernway_redis::{Pool, RedisError};

    use super::Presence;
    use crate::session::StoreError;

    /// The sorted set holding every user's last-beat timestamp.
    const PRESENCE_KEY: &str = "kw:presence";

    fn to_store(err: RedisError) -> StoreError {
        StoreError::Backend(err.to_string())
    }

    /// Presence over a Redis sorted set.
    pub struct RedisPresence {
        pool: Pool,
        window_secs: u64,
    }

    impl RedisPresence {
        /// Connect to `addr`, with a `window`-long online window.
        #[must_use]
        pub fn new(addr: SocketAddr, window: Duration) -> Self {
            Self {
                pool: Pool::new(addr),
                window_secs: window.as_secs(),
            }
        }

        /// Use a pre-configured [`Pool`] (e.g. one carrying `AUTH`).
        #[must_use]
        pub fn from_pool(pool: Pool, window: Duration) -> Self {
            Self {
                pool,
                window_secs: window.as_secs(),
            }
        }

        fn since(&self, now: u64) -> u64 {
            now.saturating_sub(self.window_secs)
        }
    }

    impl Presence for RedisPresence {
        fn heartbeat(&self, user: &str, now: u64) -> BoxFuture<'_, Result<(), StoreError>> {
            let user = user.to_string();
            Box::pin(async move {
                self.pool
                    .with(async |c| c.zadd(PRESENCE_KEY, now as i64, &user).await)
                    .await
                    .map_err(to_store)
            })
        }

        fn online(&self, now: u64) -> BoxFuture<'_, Result<Vec<String>, StoreError>> {
            let since = self.since(now);
            Box::pin(async move {
                self.pool
                    .with(async |c| {
                        // Drop everything strictly older than the window, then read
                        // what remains.
                        c.zremrangebyscore(PRESENCE_KEY, "-inf", &format!("({since}"))
                            .await?;
                        let mut users = c
                            .zrangebyscore(PRESENCE_KEY, &since.to_string(), "+inf")
                            .await?;
                        users.sort();
                        Ok(users)
                    })
                    .await
                    .map_err(to_store)
            })
        }

        fn is_online(&self, user: &str, now: u64) -> BoxFuture<'_, Result<bool, StoreError>> {
            let user = user.to_string();
            let since = self.since(now);
            Box::pin(async move {
                let score = self
                    .pool
                    .with(async |c| c.zscore(PRESENCE_KEY, &user).await)
                    .await
                    .map_err(to_store)?;
                Ok(score.is_some_and(|s| s >= since as i64))
            })
        }

        fn count(&self, now: u64) -> BoxFuture<'_, Result<usize, StoreError>> {
            let since = self.since(now);
            Box::pin(async move {
                let n = self
                    .pool
                    .with(async |c| c.zcount(PRESENCE_KEY, &since.to_string(), "+inf").await)
                    .await
                    .map_err(to_store)?;
                Ok(n.max(0) as usize)
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::Future;
    use std::task::{Context, Poll, Waker};

    /// The in-memory tracker resolves on the first poll — no runtime needed.
    fn block<T>(fut: impl Future<Output = T>) -> T {
        let mut fut = Box::pin(fut);
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(value) => value,
            Poll::Pending => panic!("in-memory presence must resolve synchronously"),
        }
    }

    fn tracker() -> InMemoryPresence {
        InMemoryPresence::new(Duration::from_secs(30))
    }

    #[test]
    fn a_recent_heartbeat_is_online() {
        let p = tracker();
        block(p.heartbeat("alice", 1000)).unwrap();
        assert!(
            block(p.is_online("alice", 1010)).unwrap(),
            "beat 10s ago, window 30s"
        );
        assert_eq!(block(p.online(1010)).unwrap(), vec!["alice".to_string()]);
        assert_eq!(block(p.count(1010)).unwrap(), 1);
    }

    #[test]
    fn a_stale_heartbeat_falls_offline() {
        let p = tracker();
        block(p.heartbeat("alice", 1000)).unwrap();
        // 31s later, past the 30s window.
        assert!(
            !block(p.is_online("alice", 1031)).unwrap(),
            "beat is now stale"
        );
        assert_eq!(block(p.online(1031)).unwrap(), Vec::<String>::new());
        assert_eq!(block(p.count(1031)).unwrap(), 0);
    }

    #[test]
    fn a_fresh_beat_keeps_a_user_online() {
        let p = tracker();
        block(p.heartbeat("alice", 1000)).unwrap();
        // Beat again before the window closes → still online well past the first.
        block(p.heartbeat("alice", 1025)).unwrap();
        assert!(
            block(p.is_online("alice", 1050)).unwrap(),
            "the newer beat keeps her online"
        );
    }

    #[test]
    fn online_lists_every_live_user_sorted() {
        let p = tracker();
        block(p.heartbeat("carol", 1000)).unwrap();
        block(p.heartbeat("alice", 1000)).unwrap();
        block(p.heartbeat("bob", 1000)).unwrap();
        assert_eq!(
            block(p.online(1005)).unwrap(),
            vec!["alice".to_string(), "bob".to_string(), "carol".to_string()]
        );
    }

    fn user_tracker() -> InMemoryUserPresence {
        InMemoryUserPresence::new(Duration::from_secs(30))
    }

    #[test]
    fn one_user_on_two_devices_counts_once_but_reports_two_devices() {
        let p = user_tracker();
        block(p.heartbeat("alice", "laptop", "", 1000)).unwrap();
        block(p.heartbeat("alice", "phone", "", 1000)).unwrap();
        // One *person* online, on two devices — not two people.
        assert_eq!(block(p.count(1005)).unwrap(), 1);
        assert_eq!(block(p.devices("alice", 1005)).unwrap(), 2);
        assert_eq!(
            block(p.online(1005)).unwrap(),
            vec![OnlineUser { user: "alice".to_string(), devices: 2 }]
        );
    }

    #[test]
    fn losing_one_device_leaves_the_user_online_until_the_last_goes() {
        let p = user_tracker();
        block(p.heartbeat("alice", "laptop", "", 1000)).unwrap();
        block(p.heartbeat("alice", "phone", "", 1000)).unwrap();
        // The phone keeps beating; the laptop goes quiet.
        block(p.heartbeat("alice", "phone", "", 1025)).unwrap();
        // 20s after the laptop's last beat (still in window) — both devices live.
        assert_eq!(block(p.devices("alice", 1020)).unwrap(), 2);
        // 31s after the laptop's last beat — it aged out, but the phone (beat at 1025)
        // keeps her online on one device.
        assert!(block(p.is_online("alice", 1031)).unwrap());
        assert_eq!(block(p.devices("alice", 1031)).unwrap(), 1);
        assert_eq!(block(p.count(1031)).unwrap(), 1);
    }

    #[test]
    fn forget_signs_out_one_device_only() {
        let p = user_tracker();
        block(p.heartbeat("alice", "laptop", "", 1000)).unwrap();
        block(p.heartbeat("alice", "phone", "", 1000)).unwrap();
        // Explicit logout on the laptop — immediate, not waiting for the window.
        block(p.forget("alice", "laptop")).unwrap();
        assert_eq!(block(p.devices("alice", 1005)).unwrap(), 1);
        assert!(block(p.is_online("alice", 1005)).unwrap(), "phone still online");
        // Log the phone out too → she is fully offline and the user is dropped.
        block(p.forget("alice", "phone")).unwrap();
        assert!(!block(p.is_online("alice", 1005)).unwrap());
        assert_eq!(block(p.count(1005)).unwrap(), 0);
    }

    #[test]
    fn sessions_lists_each_device_with_its_meta() {
        let p = user_tracker();
        block(p.heartbeat("alice", "laptop", "ip=1.1.1.1;ua=Firefox", 1000)).unwrap();
        block(p.heartbeat("alice", "phone", "ip=2.2.2.2;ua=Safari", 1000)).unwrap();
        block(p.heartbeat("bob", "d1", "ip=3.3.3.3;ua=Chrome", 1000)).unwrap();
        let s = block(p.sessions(1005)).unwrap();
        // Flat per-device, sorted by (user, device): alice/laptop, alice/phone, bob/d1.
        assert_eq!(s.len(), 3);
        assert_eq!(
            s[0],
            DeviceSession {
                user: "alice".to_string(),
                device: "laptop".to_string(),
                meta: "ip=1.1.1.1;ua=Firefox".to_string(),
                last_seen: 1000,
            }
        );
        assert_eq!(s[1].device, "phone");
        assert_eq!(s[1].meta, "ip=2.2.2.2;ua=Safari");
        assert_eq!(s[2].user, "bob");
        // A stale device drops out of the flat list too.
        assert_eq!(block(p.sessions(1040)).unwrap().len(), 0, "all beats aged out");
    }

    #[test]
    fn count_is_distinct_users_and_online_is_sorted() {
        let p = user_tracker();
        block(p.heartbeat("carol", "d1", "", 1000)).unwrap();
        block(p.heartbeat("alice", "d1", "", 1000)).unwrap();
        block(p.heartbeat("alice", "d2", "", 1000)).unwrap();
        block(p.heartbeat("bob", "d1", "", 1000)).unwrap();
        assert_eq!(block(p.count(1005)).unwrap(), 3, "three people, four devices");
        assert_eq!(
            block(p.online(1005)).unwrap(),
            vec![
                OnlineUser { user: "alice".to_string(), devices: 2 },
                OnlineUser { user: "bob".to_string(), devices: 1 },
                OnlineUser { user: "carol".to_string(), devices: 1 },
            ]
        );
    }

    // The same presence semantics over a real Redis sorted set. Ignored (needs a
    // server); run with:
    //   KW_REDIS_ADDR=127.0.0.1:6380 cargo test -p kernway-security --features redis \
    //     presence::tests::redis -- --ignored
    #[cfg(feature = "redis")]
    mod redis {
        use super::super::RedisPresence;
        use super::*;
        use std::time::Duration;

        fn run<T>(fut: impl Future<Output = T>) -> T {
            rt_core::Executor::new().unwrap().block_on(fut).unwrap()
        }

        fn redis_tracker() -> RedisPresence {
            let addr = std::env::var("KW_REDIS_ADDR")
                .unwrap_or_else(|_| "127.0.0.1:6379".to_string())
                .parse()
                .expect("KW_REDIS_ADDR must be host:port");
            RedisPresence::new(addr, Duration::from_secs(30))
        }

        #[test]
        #[ignore = "needs a Redis server (set KW_REDIS_ADDR or run one on 127.0.0.1:6379)"]
        fn heartbeat_online_and_expiry_over_redis() {
            let p = redis_tracker();
            run(async {
                // Base timestamp far in the future so it never collides with real data;
                // clean the two members first for an idempotent re-run.
                let base = 4_000_000_000u64;
                p.heartbeat("kw-presence-alice", base).await.unwrap();
                p.heartbeat("kw-presence-bob", base).await.unwrap();

                // Both within the 30s window.
                assert!(p.is_online("kw-presence-alice", base + 10).await.unwrap());
                let online = p.online(base + 10).await.unwrap();
                assert!(online.contains(&"kw-presence-alice".to_string()));
                assert!(online.contains(&"kw-presence-bob".to_string()));

                // Alice beats again; bob goes stale past the window.
                p.heartbeat("kw-presence-alice", base + 25).await.unwrap();
                assert!(
                    p.is_online("kw-presence-alice", base + 40).await.unwrap(),
                    "fresh beat"
                );
                assert!(
                    !p.is_online("kw-presence-bob", base + 40).await.unwrap(),
                    "stale → offline"
                );

                // A prune-and-read at base+40 drops bob and leaves alice.
                let online = p.online(base + 40).await.unwrap();
                assert_eq!(online, vec!["kw-presence-alice".to_string()]);

                // Clean up the test members regardless of window.
                p.heartbeat("kw-presence-alice", 0).await.unwrap();
                let _ = p.online(u64::MAX).await; // prunes the 0-scored member
            });
        }
    }

    /// Sweeps racing heartbeats never lose a beat: every device that beat at the
    /// current time is online afterwards, on every user, however the prunes
    /// interleaved (KEP-0010 retire-and-retry).
    #[test]
    fn concurrent_prunes_never_lose_a_fresh_heartbeat() {
        let presence = InMemoryUserPresence::new(Duration::from_secs(10));
        let beats = InMemoryPresence::new(Duration::from_secs(10));
        let stop = std::sync::atomic::AtomicBool::new(false);
        let lost = std::sync::atomic::AtomicUsize::new(0);
        std::thread::scope(|s| {
            // A sweeper pruning at a time that makes the round-0 beats stale.
            s.spawn(|| {
                while !stop.load(Ordering::Relaxed) {
                    let _ = block(presence.count(1_000));
                    let _ = block(beats.online(1_000));
                }
            });
            let writers: Vec<_> = (0..4)
                .map(|t| {
                    let (presence, beats, lost) = (&presence, &beats, &lost);
                    s.spawn(move || {
                        for round in 0..5_000u64 {
                            // Each thread owns its users, so a lost write is never
                            // papered over by another thread's later beat.
                            let user = format!("t{t}u{}", round % 4);
                            // Old beat (stale at 1000), then a fresh one.
                            block(presence.heartbeat(&user, "old", "", 1)).unwrap();
                            block(presence.heartbeat(&user, &format!("d{t}"), "", 1_000)).unwrap();
                            block(beats.heartbeat(&user, 1)).unwrap();
                            block(beats.heartbeat(&user, 1_000)).unwrap();
                            // Fresh at 1000 and nobody else writes this user: it
                            // must be online right now, whatever the sweeper did.
                            let lost_user = !block(presence.is_online(&user, 1_000)).unwrap();
                            let lost_beat = !block(beats.is_online(&user, 1_000)).unwrap();
                            if lost_user || lost_beat {
                                lost.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    })
                })
                .collect();
            for w in writers {
                w.join().unwrap();
            }
            stop.store(true, Ordering::Relaxed);
        });
        assert_eq!(lost.load(Ordering::Relaxed), 0, "fresh heartbeats lost to a concurrent prune");
        for u in 0..16 {
            let user = format!("t{}u{}", u / 4, u % 4);
            assert!(block(presence.is_online(&user, 1_000)).unwrap(), "{user} lost from user presence");
            assert!(block(beats.is_online(&user, 1_000)).unwrap(), "{user} lost from presence");
        }
    }
}
