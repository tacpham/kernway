//! KernwayApp — app builder + HTTP server.
//!
//! The transport is [`rt_net`]: one shard per core, each with its own
//! `SO_REUSEPORT` listener and executor, one task per connection. Handlers and
//! middleware are `async` and run inside the connection's task, on the shard
//! that accepted it; they must not block it (blocking work goes to
//! `rt_core::spawn_blocking`).
//!
//! Every wait on a client is bounded — idle pauses, the request head, the body
//! rate, the handler, and each part of the response — by
//! [`KeepAliveConfig`] and [`ServerLimits`].

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use di_core::{AppContext, RequestScope};
use kernway_config::{Config, FromConfig};
use kernway_core::{
    error::StatusCode,
    response::Response,
};
use kernway_static::StaticFiles;
use rt_core::Shutdown;
use rt_net::ShardConfig;

use crate::{
    limits::ServerLimits,
    middleware::Middleware,
    router::Router,
};

/// Read buffer growth step per connection.
pub(crate) const READ_CHUNK: usize = 8 * 1024;

/// Bounds on persistent connections.
#[derive(Debug, Clone, Copy)]
pub struct KeepAliveConfig {
    /// Serve more than one request per connection.
    pub enabled: bool,
    /// How long to wait for the next request before closing an idle connection.
    pub idle_timeout: Duration,
    /// Most requests to serve on one connection before closing it, so a
    /// long-lived client is eventually rebalanced across instances. Memory
    /// does not need it: a connection's read buffer shrinks back after a large
    /// request. Each recycle costs the client a reconnect — over HTTPS a full
    /// handshake — so the default is high (100 000) where nginx's
    /// `keepalive_requests` is 1000.
    pub max_requests: u32,
}

impl Default for KeepAliveConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            // Long enough for a browser to reuse the connection across a page
            // load, short enough that abandoned sockets do not accumulate.
            idle_timeout: Duration::from_secs(5),
            max_requests: 100_000,
        }
    }
}

/// Bounds on request bodies — where the line between buffering in memory and streaming
/// to disk falls, and the hard ceiling above which an upload is refused.
#[derive(Debug, Clone)]
pub struct UploadConfig {
    /// Bodies up to this size are read into memory (`Request.body`); larger ones stream
    /// to a temp file (`Request.body_spool`). Keeps the common small-body path allocation-
    /// light while large uploads stay O(chunk). Default: 1 MiB.
    pub max_inmemory_body: usize,
    /// Hard ceiling: a body larger than this is refused with `413`, never spooled — the
    /// backstop against a disk-filling upload. Default: 4 GiB.
    pub max_upload_size: u64,
    /// Directory for spooled upload temp files. Default: [`std::env::temp_dir`].
    pub temp_dir: std::path::PathBuf,
}

/// Which [`UploadConfig`] fields the builder set: those win over the config.
#[derive(Debug, Clone, Copy, Default)]
struct UploadSet {
    max_inmemory_body: bool,
    max_upload_size: bool,
    temp_dir: bool,
}

impl UploadConfig {
    /// Fill the fields the builder did not set from `server.upload.*`:
    ///
    /// ```properties
    /// # sizes: bytes, or with KB / MB / GB (1024-based, as Spring's DataSize)
    /// server.upload.max_inmemory_body=1MB
    /// server.upload.max_upload_size=4GB
    /// server.upload.temp_dir=/srv/uploads/tmp
    /// ```
    ///
    /// A value that is not a size is logged and ignored, as `server.limits.*` are.
    fn apply_config(&mut self, config: &Config, set: UploadSet) {
        let size = |key: &str| {
            let raw = config.get_str(key)?;
            let parsed = parse_size(raw);
            if parsed.is_none() {
                kernway_log::warn!(target: "kernway_server", "ignoring {key}={raw}: not a size (use 1048576, 512KB, 10MB, 4GB)");
            }
            parsed
        };
        if !set.max_inmemory_body {
            if let Some(n) = size("server.upload.max_inmemory_body") {
                self.max_inmemory_body = usize::try_from(n).unwrap_or(usize::MAX);
            }
        }
        if !set.max_upload_size {
            if let Some(n) = size("server.upload.max_upload_size") {
                self.max_upload_size = n;
            }
        }
        if !set.temp_dir {
            if let Some(dir) = config.get_str("server.upload.temp_dir").map(str::trim).filter(|d| !d.is_empty()) {
                self.temp_dir = dir.into();
            }
        }
    }
}

/// `"1048576"`, `"512KB"`, `"10MB"`, `"4GB"` (also `K`/`M`/`G`, `KiB`/`MiB`/`GiB`,
/// any case; 1024-based) as bytes. `None` for anything else, or on overflow.
fn parse_size(raw: &str) -> Option<u64> {
    let raw = raw.trim();
    let split = raw.find(|c: char| !c.is_ascii_digit()).unwrap_or(raw.len());
    let (digits, unit) = raw.split_at(split);
    let n: u64 = digits.parse().ok()?;
    let shift = match unit.trim().to_ascii_lowercase().as_str() {
        "" | "b" => 0,
        "k" | "kb" | "kib" => 10,
        "m" | "mb" | "mib" => 20,
        "g" | "gb" | "gib" => 30,
        "t" | "tb" | "tib" => 40,
        _ => return None,
    };
    n.checked_mul(1u64 << shift)
}

impl Default for UploadConfig {
    fn default() -> Self {
        Self {
            max_inmemory_body: 1024 * 1024, // 1 MiB — covers virtually all JSON/form posts
            max_upload_size: 4 * 1024 * 1024 * 1024, // 4 GiB — generous for media, bounded vs DoS
            temp_dir: std::env::temp_dir(),
        }
    }
}
use crate::conn::*;
use crate::conn::h1::*;
use crate::dispatch::*;

/// App builder — fluent API similar to Spring Boot.
pub struct AppBuilder {
    addr: String,
    /// Whether `bind` was called — if not, the address may come from config.
    addr_explicit: bool,
    router: Router,
    context: AppContext,
    middlewares: Vec<Arc<dyn Middleware>>,
    static_files: Option<Arc<StaticFiles>>,
    precompressed: bool,
    file_chunk: usize,
    upload: UploadConfig,
    /// Upload settings set on the builder; the rest come from `server.upload.*`.
    upload_set: UploadSet,
    shards: Option<usize>,
    pin_shards: Option<bool>,
    /// Set with `io_backend`; otherwise read from `server.io_backend` at `build`.
    io_backend: Option<rt_core::IoBackend>,
    /// Set with `uring`; otherwise read from `server.uring.*` at `build`.
    uring: Option<rt_core::UringConfig>,
    /// Set with `access_log`; otherwise read from `server.access-log` at `build`.
    access_log: Option<crate::access_log::AccessLog>,
    /// Set with `tls_files` / `tls_config`; otherwise read from `server.tls.*` at `build`.
    #[cfg(feature = "tls")]
    tls: Option<crate::tls::TlsSource>,
    keep_alive: KeepAliveConfig,
    /// Set with `drain_timeout`; otherwise `server.drain_timeout`, else the default.
    drain: Option<Duration>,
    /// Set with `upgrade_ready_timeout`; otherwise `server.upgrade.ready_timeout`.
    upgrade_ready: Option<Duration>,
    /// Readiness checks, their timeout, and where liveness/readiness are served.
    readiness: Vec<crate::health::Check>,
    readiness_timeout: Duration,
    health_paths: Option<(String, String)>,
    /// Pages of the development dashboard, mounted only when `KW_DEV` is on.
    dev_panels: Vec<crate::dev::Panel>,
    /// Set with `limits`; otherwise read from `server.limits.*` at `build`.
    limits: Option<ServerLimits>,
    /// Beans to swap in at `build`, after every other registration (`override_bean`).
    overrides: Vec<BeanOverride>,
    /// The application config; loaded from disk + env at `build` if not provided.
    config: Option<Config>,
    /// Deferred typed-config bean registrations, run once the config is resolved.
    config_beans: Vec<ConfigBean>,
    /// Custom response for a caught handler panic (`on_panic`); default 500 if unset.
    panic_handler: Option<PanicFn>,
    /// Run once on every shard as it starts (`on_shard_start`).
    shard_init: Option<ShardInit>,
    /// Scheduled jobs, run on shard 0 (KEP-0012).
    scheduler: kernway_scheduler::Scheduler,
    /// Long-running services started once per process, on shard 0 (`background`).
    background: Vec<Background>,
    /// Application event listeners (KEP-0013); the bus becomes a bean at `build`.
    events: Option<kernway_events::EventBusBuilder>,
    /// A bus supplied whole ([`event_bus`](Self::event_bus)).
    bus: Option<kernway_events::EventBus>,
}

/// A deferred typed-config bean registration, run once the config is resolved.
type ConfigBean = Box<dyn FnOnce(&Config, &mut AppContext)>;
/// A bean swap queued by `override_bean`, applied at the end of `build`.
type BeanOverride = Box<dyn FnOnce(&mut AppContext)>;
/// A caller-supplied response builder for a caught handler panic.
type PanicFn = Box<dyn Fn(&str) -> Response + Send + Sync>;
/// A per-shard start hook (`on_shard_start`), given the shard index.
type ShardInit = Arc<dyn Fn(usize) + Send + Sync>;
/// A service started once per process (`background`): its name, and what makes
/// its future from the app's shutdown signal.
type Background = (String, Arc<dyn Fn(Shutdown) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()>>> + Send + Sync>);

impl AppBuilder {
    /// Start a builder with the defaults: `0.0.0.0:8080`, one shard per
    /// available core, and the standard keep-alive and drain timeouts.
    pub fn new() -> Self {
        Self {
            addr: "0.0.0.0:8080".to_string(),
            addr_explicit: false,
            router: Router::new(),
            context: AppContext::new(),
            middlewares: Vec::new(),
            static_files: None,
            precompressed: false,
            file_chunk: FILE_CHUNK,
            upload: UploadConfig::default(),
            upload_set: UploadSet::default(),
            shards: None,
            pin_shards: None,
            io_backend: None,
            uring: None,
            access_log: None,
            #[cfg(feature = "tls")]
            tls: None,
            keep_alive: KeepAliveConfig::default(),
            drain: None,
            upgrade_ready: None,
            readiness: Vec::new(),
            readiness_timeout: crate::health::DEFAULT_CHECK_TIMEOUT,
            health_paths: None,
            dev_panels: Vec::new(),
            limits: None,
            overrides: Vec::new(),
            config: None,
            config_beans: Vec::new(),
            panic_handler: None,
            shard_init: None,
            scheduler: kernway_scheduler::Scheduler::new(),
            background: Vec::new(),
            events: Some(kernway_events::EventBus::builder()),
            bus: None,
        }
    }

    /// Listening address. Overrides any `server.address`/`server.port` from config.
    pub fn bind(mut self, addr: &str) -> Self {
        self.addr = addr.to_string();
        self.addr_explicit = true;
        self
    }

    /// Provide the application [`Config`]. If omitted, [`Config::load`] reads
    /// `application.properties` + the profile file + `KW_` env at `build` time.
    pub fn config(mut self, config: Config) -> Self {
        self.config = Some(config);
        self
    }

    /// Register a typed config bean (`#[configuration]`): it is built from the
    /// resolved config with [`FromConfig`] and made injectable like any bean.
    pub fn configure<T: FromConfig + Send + Sync + 'static>(mut self) -> Self {
        self.config_beans.push(Box::new(|config, context| {
            let _ = context.register_instance::<T>(Arc::new(T::from_config(config)));
        }));
        self
    }

    /// Run `init(shard_index)` once on **every shard** as it starts, inside that
    /// shard's executor and before its first connection — so it may
    /// `rt_core::spawn` per-core services (a mailbox loop of an
    /// `rt_net::CoreMesh`, a per-core cache, a timer wheel). Tasks it spawns do
    /// not hold the shutdown drain open; one that must finish a piece of work
    /// before the shard exits holds an `rt_net::track_background()` guard
    /// while it does.
    pub fn on_shard_start<F>(mut self, init: F) -> Self
    where
        F: Fn(usize) + Send + Sync + 'static,
    {
        self.shard_init = Some(Arc::new(init));
        self
    }

    /// Run `job` on a cron schedule in a time zone ([KEP-0012]): once per process — the
    /// scheduler runs on shard 0, never once per core.
    ///
    /// ```rust,ignore
    /// .schedule("close-day", Cron::parse("0 2 * * *")?.in_zone(Zone::named("America/Phoenix")?), || async { close_day().await })
    /// ```
    ///
    /// [KEP-0012]: https://github.com/tacpham/kernway/blob/main/docs/kep/0012-scheduled-jobs.md
    pub fn schedule<F, Fut>(mut self, name: &str, schedule: kernway_scheduler::CronSchedule, job: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<(), String>> + 'static,
    {
        self.scheduler = self.scheduler.cron(name, schedule, job);
        self
    }

    /// Run a long-lived service once per process — on shard 0, like the
    /// scheduler — for as long as the app runs: a durable-job worker
    /// (`kernway_orm_sql::Jobs::run`), a queue consumer. `service` gets the app's
    /// shutdown signal and should stop taking new work when it fires; work it must
    /// finish holds an `rt_net::track_background()` guard, which the drain waits for.
    ///
    /// ```rust,ignore
    /// .background("jobs", move |stop| jobs.clone().run(stop))
    /// ```
    pub fn background<F, Fut>(mut self, name: &str, service: F) -> Self
    where
        F: Fn(Shutdown) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = ()> + 'static,
    {
        self.background.push((name.to_string(), Arc::new(move |stop| Box::pin(service(stop)))));
        self
    }

    /// Run `job` every `period` (fixed rate, aligned to the Unix epoch), once per
    /// process.
    pub fn every<F, Fut>(mut self, name: &str, period: Duration, job: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<(), String>> + 'static,
    {
        self.scheduler = self.scheduler.every(name, period, job);
        self
    }

    /// Listen for application events of type `E` ([KEP-0013]). The bus is registered as
    /// a bean: a handler publishes with `scope.get::<EventBus>()?.publish(event).await`.
    ///
    /// [KEP-0013]: https://github.com/tacpham/kernway/blob/main/docs/kep/0013-application-events.md
    pub fn on<E, F, Fut>(mut self, name: &str, listener: F) -> Self
    where
        E: 'static,
        F: Fn(std::rc::Rc<E>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<(), String>> + 'static,
    {
        assert!(self.bus.is_none(), "on(..) after event_bus(..): add the listener to that bus's builder");
        self.events = self.events.take().map(|b| b.on(name, listener));
        self
    }

    /// Use a bus built elsewhere instead of the one [`on`](Self::on) collects — when
    /// something outside the app needs it too, such as an outbox relay job
    /// (`kernway_orm_sql::Outbox`). Listeners added with `on` after this call are
    /// an error; add them to the bus's own builder.
    ///
    /// # Panics
    /// If [`on`](Self::on) was called before.
    pub fn event_bus(mut self, bus: kernway_events::EventBus) -> Self {
        let collected = self.events.take().map(kernway_events::EventBusBuilder::build);
        assert!(collected.is_none_or(|b| b.is_empty()), "event_bus(..) replaces the listeners added with on(..): add them to the bus instead");
        self.bus = Some(bus);
        self
    }

    /// Share scheduled-job occurrences across instances through `lock`, so each runs on
    /// one instance only (ShedLock's role).
    pub fn job_lock(mut self, lock: Arc<dyn kernway_scheduler::JobLock>) -> Self {
        self.scheduler = self.scheduler.with_lock(lock);
        self
    }

    /// Customise the response when a handler panics (default: a 500 RFC 7807). The
    /// closure receives the panic message; return whatever response you want —
    /// central, customisable error handling for the unexpected-failure case.
    ///
    /// ```rust,ignore
    /// KernwayApp::builder().on_panic(|msg| {
    ///     eprintln!("panic: {msg}");
    ///     Response::new(StatusCode::INTERNAL_SERVER_ERROR).body(b"oops".to_vec())
    /// })
    /// ```
    pub fn on_panic<F>(mut self, handler: F) -> Self
    where
        F: Fn(&str) -> Response + Send + Sync + 'static,
    {
        self.panic_handler = Some(Box::new(handler));
        self
    }

    /// Mount a `#[controller]` — register all of its `#[route]` methods (Spring's
    /// component-scan of a `@Controller`, one call).
    pub fn controller<C: Controller>(self, controller: Arc<C>) -> Self {
        controller.register(self)
    }

    /// Number of shards (threads). Defaults to one per CPU.
    pub fn workers(mut self, workers: usize) -> Self {
        self.shards = Some(workers);
        self
    }

    /// Pin each shard's thread to one CPU (default: off; config key
    /// `server.pin_shards`).
    ///
    /// Off, the OS scheduler may move a shard to an idle core when something
    /// else — the blocking pool, another process — crowds its current one. On,
    /// it cannot: measured, a download benchmark halved and its p99 went from
    /// 70 ms to 0.7 s when the blocking pool's threads piled onto one shard's
    /// core. Turn it on only where the cores are Kernway's alone, and measure.
    pub fn pin_shards(mut self, pin: bool) -> Self {
        self.pin_shards = Some(pin);
        self
    }

    /// Choose the I/O driver every shard runs (config key `server.io_backend`:
    /// `auto`, `epoll` / `readiness`, `uring`, `iocp`; KEP-0014).
    ///
    /// `auto` (the default) runs the readiness driver (`epoll`, `kqueue`)
    /// until a completion driver has been measured to win. `uring` asks for
    /// io_uring on Linux 6.1+. Where the kernel, a seccomp profile or the
    /// platform refuses it, shards fall back to the readiness driver and log
    /// why at startup; the server still starts.
    pub fn io_backend(mut self, backend: rt_core::IoBackend) -> Self {
        self.io_backend = Some(backend);
        self
    }

    /// Tune the io_uring driver (config keys `server.uring.recv_buffers`,
    /// `server.uring.recv_buffer_size`, `server.uring.send_budget`; see
    /// [`rt_core::UringConfig`]). Code wins over config. A value out of range
    /// refuses to start. Ignored by the readiness driver.
    #[must_use]
    pub fn uring(mut self, config: rt_core::UringConfig) -> Self {
        self.uring = Some(config);
        self
    }

    /// Log every answered request — including the ones the connection refuses
    /// itself (400, 408, 413, 417, 431) — with the bytes the client got and the
    /// time it took. Off by default; config keys `server.access-log`
    /// (`stdout`, `stderr` or a file path) and `server.access-log.format`
    /// (`combined` or `json`). See [`AccessLog`](crate::AccessLog).
    pub fn access_log(mut self, log: crate::access_log::AccessLog) -> Self {
        self.access_log = Some(log);
        self
    }

    /// Tune persistent connections (idle timeout, request cap, on/off).
    pub fn keep_alive(mut self, keep_alive: KeepAliveConfig) -> Self {
        self.keep_alive = keep_alive;
        self
    }

    /// How long in-flight requests get to finish after shutdown is signalled.
    ///
    /// Keep it below the grace period your orchestrator allows (Kubernetes
    /// gives 30s before `SIGKILL`), or the drain is cut off by a kill anyway.
    ///
    /// Without this call `server.drain_timeout` applies (`30s`, `500ms`, `2m`),
    /// else [`rt_net::DEFAULT_DRAIN_TIMEOUT`].
    pub fn drain_timeout(mut self, timeout: Duration) -> Self {
        self.drain = Some(timeout);
        self
    }

    /// How long a new build started by an upgrade (KEP-0015: `SIGUSR2`,
    /// `systemctl reload`) has to report ready before it is stopped and this
    /// process carries on serving. An app that migrates a schema or warms
    /// caches at startup needs more than the default.
    ///
    /// Without this call `server.upgrade.ready_timeout` applies, else
    /// [`rt_net::DEFAULT_READY_TIMEOUT`].
    pub fn upgrade_ready_timeout(mut self, timeout: Duration) -> Self {
        self.upgrade_ready = Some(timeout);
        self
    }

    /// Bound how long and how much one client may take: head and body read
    /// time, handler time, write stalls, connections per shard, and total disk
    /// held by spooled uploads. See [`ServerLimits`].
    ///
    /// Replaces any `server.limits.*` values from config. Without this call
    /// those keys apply, over the defaults.
    pub fn limits(mut self, limits: ServerLimits) -> Self {
        self.limits = Some(limits);
        self
    }

    /// Make `instance` the only bean of type `T`, replacing whatever the
    /// context or config registered — for tests, to swap a real dependency
    /// (a mail sender, a payment gateway) for a fake.
    ///
    /// Applied last in [`build`](Self::build), whatever order the builder
    /// calls come in. Handlers that resolve `T` per request
    /// (`scope.get::<T>()`) see the replacement; a bean built before `build`
    /// that already holds a `T` keeps the original — to replace a dependency
    /// of such a bean, use `AppContext::replace_instance` before `refresh`.
    pub fn override_bean<T: std::any::Any + Send + Sync + 'static>(mut self, instance: Arc<T>) -> Self {
        self.overrides.push(Box::new(move |context| context.replace_instance(instance)));
        self
    }

    /// Add a readiness check: `/ready` answers `200` only while every check returns
    /// `Ok` within the timeout (see [`health`](crate::health)). `check` runs on the
    /// shard that received the probe, so it uses that shard's pools.
    pub fn readiness_check<F, Fut>(mut self, name: &str, check: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<(), String>> + 'static,
    {
        self.readiness.push(crate::health::Check::new(name, check));
        self
    }

    /// How long one readiness check may take before it counts as down (default
    /// [`DEFAULT_CHECK_TIMEOUT`](crate::health::DEFAULT_CHECK_TIMEOUT)).
    pub fn readiness_timeout(mut self, timeout: Duration) -> Self {
        self.readiness_timeout = timeout;
        self
    }

    /// Serve liveness at `live` and readiness at `ready` (e.g. `"/health"`,
    /// `"/ready"`) — see [`health`](crate::health). Readiness turns `503` the moment
    /// shutdown begins, so a load balancer drains this instance first.
    pub fn health_endpoints(mut self, live: &str, ready: &str) -> Self {
        self.health_paths = Some((live.to_string(), ready.to_string()));
        self
    }

    /// Inject an AppContext with existing beans.
    pub fn context(mut self, ctx: AppContext) -> Self {
        self.context = ctx;
        self
    }

    /// Register a middleware layer.
    pub fn layer(mut self, middleware: impl Middleware) -> Self {
        self.middlewares.push(Arc::new(middleware));
        self
    }

    /// Serve Prometheus metrics at `path` (feature `metrics`), and record
    /// every request: `http_requests_total{class}` and
    /// `http_request_duration_seconds`, plus the process metrics. Anything
    /// the app registers in [`kernway_metrics::global`] is exported with them.
    #[cfg(feature = "metrics")]
    pub fn metrics(mut self, path: &str) -> Self {
        // The scheduled jobs report on the same registry (runs, skips, last success).
        self.scheduler = std::mem::take(&mut self.scheduler).metrics(kernway_metrics::global());
        self.layer(crate::metrics::RequestMetrics::global())
            .get(path, |_req: kernway_core::request::Request, _scope: &RequestScope| async { crate::metrics::scrape() })
    }

    /// Serve static files from `root` for any GET the router does not handle.
    ///
    /// A request is tried against the router first, so a dynamic route always
    /// wins; only misses fall through to the filesystem. `/` and any path ending
    /// in `/` serve `index.html` from that directory. Path traversal, dotfiles,
    /// and malformed encodings are rejected before any file is opened — see
    /// [`kernway_static::StaticFiles::resolve`].
    ///
    /// ```no_run
    /// # use kernway_server::KernwayApp;
    /// KernwayApp::builder()
    ///     .static_files("public")   // drop index.html, css, js in ./public
    ///     .build()
    ///     .run()
    ///     .unwrap();
    /// ```
    pub fn static_files(mut self, root: impl Into<std::path::PathBuf>) -> Self {
        self.static_files = Some(Arc::new(StaticFiles::new(root)));
        self
    }

    /// Serve a precompressed `.br`/`.gz` sitting next to a compressible file when
    /// the client accepts it — no CPU spent compressing on the request path, just
    /// a file a build step produced ([KEP-0000 §4]).
    ///
    /// Off by default; order-independent with [`static_files`](Self::static_files).
    /// Only text-tier types are probed (see [`kernway_static::is_compressible`]),
    /// and negotiated responses carry `Vary: Accept-Encoding`.
    ///
    /// ```no_run
    /// # use kernway_server::KernwayApp;
    /// KernwayApp::builder()
    ///     .static_files("public")   // ship app.js.br beside app.js at build time
    ///     .precompressed()
    ///     .build()
    ///     .run()
    ///     .unwrap();
    /// ```
    ///
    /// [KEP-0000 §4]: https://github.com/tacpham/kernway/blob/main/docs/kep/0000-principles.md
    pub fn precompressed(mut self) -> Self {
        self.precompressed = true;
        self
    }

    /// Chunk size for streaming a file body, in bytes (default 256 KiB).
    ///
    /// Each chunk is one file read (in place when cached, else on the blocking
    /// pool) and one socket `write`, so
    /// this trades syscall count against per-connection memory. The default was
    /// measured against a large-file download — see
    /// [BENCHMARKS.md](https://github.com/tacpham/kernway/blob/main/docs/design/BENCHMARKS.md);
    /// override it only if a profile of your workload says to.
    pub fn file_chunk_size(mut self, bytes: usize) -> Self {
        self.file_chunk = bytes.max(1);
        self
    }

    /// Largest request body read into memory, in bytes (default 1 MiB). Bodies over this
    /// stream to a temp file instead (reached via `UploadFile`/`Multipart`), so memory
    /// stays O(chunk) for large uploads. Raise it if your handlers routinely take larger
    /// in-memory bodies (e.g. big JSON); lower it to push more uploads straight to disk.
    /// Config: `server.upload.max_inmemory_body` (`1MB`); this call wins over it.
    pub fn max_inmemory_body(mut self, bytes: usize) -> Self {
        self.upload.max_inmemory_body = bytes;
        self.upload_set.max_inmemory_body = true;
        self
    }

    /// Hard ceiling on a request body, in bytes (default 4 GiB). A larger body is refused
    /// with `413 Payload Too Large` before any of it is spooled — the backstop against a
    /// disk-filling upload. Size it to your largest legitimate upload.
    /// Config: `server.upload.max_upload_size` (`4GB`); this call wins over it.
    pub fn max_upload_size(mut self, bytes: u64) -> Self {
        self.upload.max_upload_size = bytes;
        self.upload_set.max_upload_size = true;
        self
    }

    /// Directory for spooled upload temp files (default [`std::env::temp_dir`]). Point it
    /// at the same filesystem as your final storage so `UploadFile::persist` can rename
    /// rather than copy across devices. Config: `server.upload.temp_dir`; this call
    /// wins over it.
    ///
    /// Files are created owner-only (0600) under names nothing else holds. On Linux
    /// the server keeps a few files of finished uploads here for the next ones to
    /// overwrite (`kernway-pool-*`, at most 16), which spares the kernel
    /// allocating and zeroing fresh pages per upload. A file is kept only when
    /// nothing can still reach it: it is moved off its path first, and kept only
    /// if no hard link, descriptor or mapping of it exists anywhere (the kernel's
    /// write-lease check). Kept files count against `max_spool_bytes_total` and
    /// are given back before an upload would be refused; they are removed when
    /// the server stops.
    pub fn upload_temp_dir(mut self, dir: impl Into<std::path::PathBuf>) -> Self {
        self.upload.temp_dir = dir.into();
        self.upload_set.temp_dir = true;
        self
    }

    /// Serve HTTPS with the certificate chain and key in these PEM files
    /// (read when the server starts; it does not start if they cannot be
    /// used). See [`crate::tls`]. Overrides `server.tls.*`.
    #[cfg(feature = "tls")]
    pub fn tls_files(mut self, cert: impl Into<std::path::PathBuf>, key: impl Into<std::path::PathBuf>) -> Self {
        self.tls = Some(crate::tls::TlsSource::Files { cert: cert.into(), key: key.into(), client_ca: None });
        self
    }

    /// Serve HTTPS with a TLS config you built — any rustls
    /// [`ServerConfig`](crate::tls::ServerConfig): several certificates by
    /// SNI, a resolver that reloads them, mutual TLS, chosen versions. Used as
    /// it is (set its `alpn_protocols` to `[b"http/1.1"]` to negotiate ALPN).
    #[cfg(feature = "tls")]
    pub fn tls_config(mut self, config: Arc<crate::tls::ServerConfig>) -> Self {
        self.tls = Some(crate::tls::TlsSource::Config(config));
        self
    }

    /// Add a page to the development dashboard at `/__kernway/{name}`, listed on
    /// `/__kernway/` as `title`. It is mounted only in development mode
    /// (`KW_DEV`, which `kernway dev` sets): in production this does nothing.
    ///
    /// `panel` answers both `GET` (the page) and `POST` (its buttons, such as
    /// retrying a dead job). A `POST` from another site is refused with `403`.
    /// Crates offer ready panels: `jobs.dev_panel()`, `sync.dev_panel()`.
    #[must_use]
    pub fn dev_panel<F, Fut>(mut self, name: &str, title: &str, panel: F) -> Self
    where
        F: Fn(kernway_core::request::Request) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = kernway_core::response::Response> + 'static,
    {
        let panel = Arc::new(panel);
        let handler: crate::router::Handler = Arc::new(move |req: kernway_core::request::Request, _scope: &RequestScope| {
            if req.method == "POST" && !crate::dev::same_origin(&req) {
                return Box::pin(async { kernway_core::response::Response::new(kernway_core::error::StatusCode::FORBIDDEN).body(b"cross-site request refused".to_vec()) })
                    as kernway_core::layer::BoxFuture<'static, kernway_core::response::Response>;
            }
            Box::pin(panel(req))
        });
        self.dev_panels.push(crate::dev::Panel { name: name.trim_matches('/').to_string(), title: title.to_string(), handler });
        self
    }

    /// Register a GET route.
    pub fn get<M>(mut self, pattern: &str, handler: impl crate::router::IntoHandler<M>) -> Self {
        self.router.add("GET", pattern, handler.into_handler());
        self
    }

    /// Register a POST route.
    pub fn post<M>(mut self, pattern: &str, handler: impl crate::router::IntoHandler<M>) -> Self {
        self.router.add("POST", pattern, handler.into_handler());
        self
    }

    /// Register a PUT route.
    pub fn put<M>(mut self, pattern: &str, handler: impl crate::router::IntoHandler<M>) -> Self {
        self.router.add("PUT", pattern, handler.into_handler());
        self
    }

    /// Register a DELETE route.
    pub fn delete<M>(mut self, pattern: &str, handler: impl crate::router::IntoHandler<M>) -> Self {
        self.router.add("DELETE", pattern, handler.into_handler());
        self
    }

    /// Register a PATCH route.
    pub fn patch<M>(mut self, pattern: &str, handler: impl crate::router::IntoHandler<M>) -> Self {
        self.router.add("PATCH", pattern, handler.into_handler());
        self
    }

    /// Register an OPTIONS route.
    ///
    /// Optional: a path with no OPTIONS route already answers `OPTIONS` with
    /// `204 No Content` and an `Allow` header listing the methods its routes serve
    /// (and `OPTIONS *` lists every method the app serves). Register one only to
    /// answer differently. A CORS preflight never reaches it: the [`crate::Cors`]
    /// middleware answers those first.
    pub fn options<M>(mut self, pattern: &str, handler: impl crate::router::IntoHandler<M>) -> Self {
        self.router.add("OPTIONS", pattern, handler.into_handler());
        self
    }

    /// Build and return KernwayApp.
    pub fn build(mut self) -> KernwayApp {
        // Resolve the config (explicit, else load from disk + env), and let it
        // drive logging and — unless `bind` was called — the listen address.
        let config = self.config.take().unwrap_or_else(Config::load);
        init_logging_from_config(&config);
        let limits = self
            .limits
            .take()
            .unwrap_or_else(|| ServerLimits::from_config(&config));
        self.upload.apply_config(&config, self.upload_set);
        let pin_shards = self
            .pin_shards
            // Pin each shard's thread to one CPU core (`true` / `false`, default false).
            .or_else(|| config.get_str("server.pin_shards").map(|v| v.trim() == "true"))
            .unwrap_or(false);
        // A value that names no driver is kept as an error and refused when the
        // server starts: `build` cannot fail, and a typo must not quietly mean
        // `auto`.
        let io_backend = match self.io_backend {
            Some(b) => Ok(Some(b)),
            // The I/O driver every shard runs: `auto` (default), `epoll`, `kqueue`,
            // `io_uring`, `iocp`; a value naming no driver is refused at start.
            None => config
                .get_str("server.io_backend")
                .map(|v| v.parse::<rt_core::IoBackend>())
                .transpose(),
        };
        let uring = match self.uring {
            Some(c) => Ok(Some(c)),
            None => uring_from_config(&config),
        };
        let access_log = self.access_log.take().or_else(|| access_log_from_config(&config));
        let drain = self
            .drain
            // How long a stopping server waits for in-flight requests and background
            // work before it exits (`30s`, `500ms`, `2m`; default 15s).
            .or_else(|| duration_from_config(&config, "server.drain_timeout"))
            .unwrap_or(rt_net::DEFAULT_DRAIN_TIMEOUT);
        let upgrade_ready = self
            .upgrade_ready
            // How long a new release has to report ready during a zero-downtime
            // handover (`90s`; default 60s).
            .or_else(|| duration_from_config(&config, "server.upgrade.ready_timeout"))
            .unwrap_or(rt_net::DEFAULT_READY_TIMEOUT);
        #[cfg(feature = "tls")]
        let tls = self.tls.take().or_else(|| crate::tls::TlsSource::from_config(&config));
        if !self.addr_explicit {
            if let Some(addr) = address_from_config(&config) {
                self.addr = addr;
            }
        }
        // Build the typed config beans, then register the Config itself so a
        // handler can inject `&Config`.
        for register in std::mem::take(&mut self.config_beans) {
            register(&config, &mut self.context);
        }
        #[cfg(feature = "http2")]
        let http2 = http2_from_config(&config);
        #[cfg(feature = "tls")]
        // Opt-in for now: the kernel wins on files and loses on small
        // requests (KEP-0020, "Measured"), until sessions move only when a
        // file is about to be sent.
        let kernel_tls = config.get_str("server.tls.kernel").is_some_and(|v| v.trim() == "true");
        let _ = self.context.register_instance::<Config>(Arc::new(config));
        // The application event bus (empty if no listener was added), as a bean.
        let bus = self.bus.take().or_else(|| self.events.take().map(kernway_events::EventBusBuilder::build));
        if let Some(bus) = bus {
            let _ = self.context.register_instance::<kernway_events::EventBus>(Arc::new(bus));
        }
        for apply in std::mem::take(&mut self.overrides) {
            apply(&mut self.context);
        }
        // The custom panic response (if any), as a bean the dispatch resolves.
        if let Some(handler) = self.panic_handler.take() {
            let _ = self
                .context
                .register_instance::<PanicHandler>(Arc::new(PanicHandler(handler)));
        }

        // Apply the precompression toggle here so it is independent of whether
        // `.precompressed()` was called before or after `.static_files()`.
        let static_files = match (self.static_files, self.precompressed) {
            (Some(sf), true) => Some(Arc::new((*sf).clone().precompressed())),
            (other, _) => other,
        };
        let mut dev_listed = None;
        if crate::dev::enabled() {
            self.router.add(
                "GET",
                crate::dev::RELOAD_PATH,
                crate::router::IntoHandler::<()>::into_handler(|_req: kernway_core::request::Request, _scope: &RequestScope| async { crate::dev::reload_stream() }),
            );
            self.router.add(
                "GET",
                crate::dev::SCRIPT_PATH,
                crate::router::IntoHandler::<()>::into_handler(|_req: kernway_core::request::Request, _scope: &RequestScope| async { crate::dev::script() }),
            );
            if let Some(sf) = &static_files {
                crate::dev::watch(sf.root());
            }
            let mut listed = Vec::new();
            for panel in std::mem::take(&mut self.dev_panels) {
                let path = format!("{}{}", crate::dev::DASHBOARD_PATH, panel.name);
                self.router.add("GET", &path, Arc::clone(&panel.handler));
                self.router.add("POST", &path, panel.handler);
                listed.push((panel.name, panel.title));
            }
            dev_listed = Some(listed);
            kernway_log::info!(target: "kernway_server", "development mode ({}): pages reload on change", crate::dev::ENV);
        }
        let shutdown = Shutdown::new();
        if let Some((live, ready)) = self.health_paths.take() {
            self.router.add("GET", &live, crate::router::IntoHandler::<()>::into_handler(|_req: kernway_core::request::Request, _scope: &RequestScope| async {
                crate::health::liveness()
            }));
            let checks = Arc::new(std::mem::take(&mut self.readiness));
            let (timeout, draining) = (self.readiness_timeout, shutdown.clone());
            self.router.add(
                "GET",
                &ready,
                crate::router::IntoHandler::<()>::into_handler(move |_req: kernway_core::request::Request, _scope: &RequestScope| {
                    let (checks, draining) = (Arc::clone(&checks), draining.clone());
                    async move { crate::health::readiness(&checks, timeout, &draining).await }
                }),
            );
        }
        // Last, so the dashboard lists every route, the health checks included.
        if let Some(listed) = dev_listed {
            let routes: Vec<(String, String)> = self.router.routes().iter().filter(|(_, p)| !p.starts_with("/__kernway/")).cloned().collect();
            let body: Arc<str> = crate::dev::dashboard(&listed, &routes).into();
            self.router.add(
                "GET",
                crate::dev::DASHBOARD_PATH,
                crate::router::IntoHandler::<()>::into_handler(move |_req: kernway_core::request::Request, _scope: &RequestScope| {
                    let body = Arc::clone(&body);
                    async move { crate::dev::page("Dashboard", &body) }
                }),
            );
        }
        KernwayApp {
            addr: self.addr,
            shards: self.shards,
            pin_shards,
            io_backend,
            uring,
            drain,
            shutdown,
            upgrader: rt_net::Upgrader::new().ready_timeout(upgrade_ready),
            router: Arc::new(self.router),
            context: Arc::new(self.context),
            middlewares: Arc::new(self.middlewares),
            static_files,
            conn: Arc::new(ConnConfig {
                access_log,
                release: crate::release::header_value(),
                dev: crate::dev::enabled(),
                #[cfg(feature = "http2")]
                http2,
                #[cfg(feature = "tls")]
                kernel_tls,
                ..ConnConfig::new(self.keep_alive, self.file_chunk, self.upload, limits)
            }),
            shard_init: self.shard_init,
            scheduler: std::mem::take(&mut self.scheduler),
            background: std::mem::take(&mut self.background),
            #[cfg(feature = "tls")]
            tls,
        }
    }
}

/// HTTP/2's settings from `server.http2.*` (KEP-0019): on unless
/// `server.http2.enabled = false`; `max_concurrent_streams` per connection.
#[cfg(feature = "http2")]
fn http2_from_config(config: &Config) -> Option<kernway_h2::Config> {
    if config.get_str("server.http2.enabled").is_some_and(|v| v.trim() == "false") {
        return None;
    }
    let mut settings = kernway_h2::Config::default();
    if let Some(text) = config.get_str("server.http2.max_concurrent_streams") {
        match text.trim().parse::<u32>() {
            Ok(n) if n > 0 => settings.max_concurrent_streams = n,
            _ => kernway_log::warn!(target: "kernway_server", "server.http2.max_concurrent_streams: {text:?} is not a positive number; using {}", settings.max_concurrent_streams),
        }
    }
    Some(settings)
}

/// `server.uring.*`, if any key is set. Unset keys keep their defaults.
/// `Err` names the key whose value is not a number or is out of range.
fn uring_from_config(config: &Config) -> Result<Option<rt_core::UringConfig>, String> {
    fn key<T: std::str::FromStr>(config: &Config, name: &str, into: &mut T) -> Result<bool, String> {
        let Some(text) = config.get_str(&format!("server.uring.{name}")) else { return Ok(false) };
        *into = text.trim().parse().map_err(|_| format!("server.uring.{name}: {text:?} is not a number in range"))?;
        Ok(true)
    }
    let mut tuning = rt_core::UringConfig::default();
    let set = key(config, "recv_buffers", &mut tuning.recv_buffers)?
        | key(config, "recv_buffer_size", &mut tuning.recv_buffer_size)?
        | key(config, "send_budget", &mut tuning.send_budget)?;
    if !set {
        return Ok(None);
    }
    tuning.check().map_err(|e| e.to_string())?;
    Ok(Some(tuning))
}

/// `server.access-log` = `stdout` | `stderr` | a file path, and
/// `server.access-log.format` = `combined` (default) | `json`.
fn access_log_from_config(config: &Config) -> Option<crate::access_log::AccessLog> {
    use crate::access_log::{AccessFormat, AccessLog};
    let log = match config.get_str("server.access-log")?.trim() {
        "" | "off" | "false" => return None,
        "stdout" => AccessLog::stdout(),
        "stderr" => AccessLog::stderr(),
        path => match AccessLog::file(path) {
            Ok(log) => log,
            Err(e) => {
                kernway_log::error!(target: "kernway_server", "access log {path}: {e}; not logging requests");
                return None;
            }
        },
    };
    let format = match config.get_str("server.access-log.format").map(str::trim) {
        Some("json") => AccessFormat::Json,
        _ => AccessFormat::Combined,
    };
    Some(log.format(format))
}

/// A poll longer than this blocks every other connection on its shard long
/// enough to show up in latency; it is logged.
const SLOW_POLL: Duration = Duration::from_millis(10);

/// Log a slow poll, at most once per [`SLOW_POLL_LOG_EVERY`], counting the rest:
/// a handler that blocks on every request would otherwise flood the log.
fn report_slow_poll(poll: &rt_core::SlowPoll) {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Mutex;
    // Lock: taken only when a poll was already slow, never on a normal request.
    static LAST: Mutex<Option<std::time::Instant>> = Mutex::new(None);
    static SUPPRESSED: AtomicU64 = AtomicU64::new(0);
    let mut last = LAST.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    // A shard still stuck is always worth a line.
    let due = !poll.finished || last.is_none_or(|t| t.elapsed() >= SLOW_POLL_LOG_EVERY);
    if !due {
        SUPPRESSED.fetch_add(1, Ordering::Relaxed);
        return;
    }
    *last = Some(std::time::Instant::now());
    let more = SUPPRESSED.swap(0, Ordering::Relaxed);
    let also = if more > 0 { format!(" ({more} more since the last report)") } else { String::new() };
    if poll.finished {
        kernway_log::warn!(
            target: "kernway_server",
            "a task held shard {} for {:?} (± {:?}) without yielding{also}; blocking work (file I/O, CPU-heavy loops, a nested block_on) belongs in rt_core::spawn_blocking",
            poll.thread,
            poll.duration,
            poll.resolution
        );
    } else {
        kernway_log::warn!(
            target: "kernway_server",
            "shard {} has been inside one task for {:?} and is serving nothing else{also}",
            poll.thread,
            poll.duration
        );
    }
}

/// How often [`report_slow_poll`] logs at most.
const SLOW_POLL_LOG_EVERY: Duration = Duration::from_secs(10);

/// Install the process logger from config — `logging.level` is the default level,
/// each `logging.level.<module>` an override, `logging.format` picks Pretty/JSON.
/// The `KW_LOG` env var, if set, is the explicit top override (a quick full spec,
/// like `RUST_LOG`) and wins over the config-derived filter. A no-op if a logger
/// was already installed (an explicit `kernway_log::init`).
fn init_logging_from_config(config: &Config) {
    let filter = match std::env::var("KW_LOG") {
        // KW_LOG is the deliberate override — use it verbatim.
        Ok(spec) if !spec.trim().is_empty() => kernway_log::Filter::parse(&spec),
        // Otherwise build the spec from `logging.level` + each `logging.level.*`.
        // (Per-module env overrides still arrive via KW_LOGGING__LEVEL__* → config.)
        _ => {
            let mut spec = config
                .get_str("logging.level")
                .unwrap_or("info")
                .to_string();
            for (module, level) in config.with_prefix("logging.level.") {
                spec.push(',');
                spec.push_str(module);
                spec.push('=');
                spec.push_str(level);
            }
            kernway_log::Filter::parse(&spec)
        }
    };
    let format = match config.get_str("logging.format") {
        Some("json") => kernway_log::Format::Json,
        _ => kernway_log::Format::Pretty,
    };
    kernway_log::init(kernway_log::Logger::new(filter, format));
}

/// A listen address from config: `server.address`, else `server.host:server.port`
/// (host defaults to `0.0.0.0` when only a port is given). `None` if neither is set.
/// A duration key (`30s`, `500ms`, `2m`); a value that does not parse is
/// ignored with a warning, like the `server.limits.*` keys.
fn duration_from_config(config: &Config, key: &str) -> Option<Duration> {
    let raw = config.get_str(key)?;
    let parsed = crate::limits::parse_duration(raw);
    if parsed.is_none() {
        kernway_log::warn!(target: "kernway_server", "ignoring {key}={raw}: not a duration (use 10s, 500ms, 2m)");
    }
    parsed
}

fn address_from_config(config: &Config) -> Option<String> {
    if let Some(address) = config.get_str("server.address") {
        return Some(address.to_string());
    }
    let host = config.get_str("server.host");
    match (host, config.get_str("server.port")) {
        (Some(host), Some(port)) => Some(format!("{host}:{port}")),
        (None, Some(port)) => Some(format!("0.0.0.0:{port}")),
        _ => None,
    }
}

impl Default for AppBuilder {
    fn default() -> Self {
        Self::new()
    }
}

/// A group of routes on a struct — Spring's `@Controller`. Written with
/// `#[controller("/prefix")]` on an `impl` block; each `#[route(METHOD, "/path")]`
/// method becomes a handler, and `#[require_role("ROLE")]` guards it. The struct's
/// fields are its dependencies (injected at construction). Mount with
/// [`AppBuilder::controller`].
pub trait Controller {
    /// Register this controller's routes onto the builder — generated by
    /// `#[controller]`.
    fn register(self: Arc<Self>, app: AppBuilder) -> AppBuilder;
}

/// Whether the request carries `role` — the `SecurityContext` the auth middleware
/// put in the scope (KEP-0005) has it. No context (unauthenticated) → not allowed.
/// This is what `#[require_role("ROLE")]` compiles to, so a controller crate needs
/// only `kernway-server`, not `kernway-security`, in scope.
pub fn role_allowed(scope: &RequestScope, role: &str) -> bool {
    scope
        .get::<kernway_security::SecurityContext>()
        .map(|ctx| ctx.has_role(role))
        .unwrap_or(false)
}

/// The schedule a `#[scheduled(cron = .., zone = ..)]` method runs on — what
/// the attribute compiles to. No zone is UTC.
///
/// # Panics
/// On a bad expression or an unknown zone, naming `what` (the method): a
/// controller with a schedule that can never run must not start.
#[doc(hidden)]
#[must_use]
pub fn scheduled_cron(what: &str, cron: &str, zone: Option<&str>) -> kernway_scheduler::CronSchedule {
    let cron = kernway_scheduler::Cron::parse(cron).unwrap_or_else(|e| panic!("{what}: {e}"));
    let zone = match zone {
        Some(name) => kernway_scheduler::Zone::named(name).unwrap_or_else(|e| panic!("{what}: {e}")),
        None => kernway_scheduler::Zone::Utc,
    };
    cron.in_zone(zone)
}

/// The `403` a failed `#[require_role]` returns — RFC 7807, no detail leaked.
#[must_use]
pub fn forbidden() -> Response {
    Response::new(StatusCode::FORBIDDEN)
        .content_type("application/json; charset=utf-8")
        .body(br#"{"status":403,"title":"Forbidden","detail":"insufficient role"}"#.to_vec())
}

/// The `401` for a request that needs a login but has none — RFC 7807.
#[must_use]
pub fn unauthorized() -> Response {
    Response::new(StatusCode::UNAUTHORIZED)
        .content_type("application/json; charset=utf-8")
        .body(
            br#"{"status":401,"title":"Unauthorized","detail":"authentication required"}"#.to_vec(),
        )
}

/// HTTP application.
pub struct KernwayApp {
    addr: String,
    shards: Option<usize>,
    pin_shards: bool,
    /// `None`: not configured, so rt-core's default (`KW_SERVER_IO_BACKEND`,
    /// else `auto`) applies.
    io_backend: Result<Option<rt_core::IoBackend>, rt_core::UnknownIoBackend>,
    /// `Err` holds why `server.uring.*` cannot be used; refused at start.
    uring: Result<Option<rt_core::UringConfig>, String>,
    drain: Duration,
    shutdown: Shutdown,
    /// Hands the listening sockets to a successor (KEP-0015).
    upgrader: rt_net::Upgrader,
    pub(crate) router: Arc<Router>,
    pub(crate) context: Arc<AppContext>,
    pub(crate) middlewares: Arc<Vec<Arc<dyn Middleware>>>,
    pub(crate) static_files: Option<Arc<StaticFiles>>,
    pub(crate) conn: Arc<ConnConfig>,
    shard_init: Option<ShardInit>,
    scheduler: kernway_scheduler::Scheduler,
    background: Vec<Background>,
    #[cfg(feature = "tls")]
    tls: Option<crate::tls::TlsSource>,
}

impl KernwayApp {
    /// How many shards (core threads) [`run`](Self::run) will start — known
    /// before running, so per-core structures (an `rt_net::CoreMesh`) can be
    /// sized up front.
    #[must_use]
    pub fn shard_count(&self) -> usize {
        let addr = self.addr.parse().unwrap_or_else(|_| ([0, 0, 0, 0], 0).into());
        let mut config = ShardConfig::new(addr);
        if let Some(shards) = self.shards {
            config = config.shards(shards);
        }
        rt_net::shard_thread_count(&config)
    }

    /// Begin configuring an application.
    pub fn builder() -> AppBuilder {
        AppBuilder::new()
    }

    /// A handle that stops this server.
    ///
    /// Take it *before* [`run`](Self::run), which consumes the app: an admin
    /// endpoint, a test harness, or a supervisor thread triggers it, and every
    /// shard drains and returns.
    ///
    /// ```no_run
    /// # use kernway_server::KernwayApp;
    /// let app = KernwayApp::builder().build();
    /// let stop = app.shutdown_handle();
    /// std::thread::spawn(move || stop.trigger());
    /// app.run().unwrap();
    /// ```
    pub fn shutdown_handle(&self) -> Shutdown {
        self.shutdown.clone()
    }

    /// Replace this server with a new build without losing a connection
    /// (KEP-0015): [`Upgrader::upgrade`](rt_net::Upgrader::upgrade) starts the
    /// program again with this server's listening sockets and returns once it
    /// accepts; then trigger [`shutdown_handle`](Self::shutdown_handle).
    ///
    /// [`run`](Self::run) already does this on `SIGUSR2`. This is for an app
    /// that owns its signals, or upgrades from an admin endpoint or a deploy
    /// hook.
    pub fn upgrader(&self) -> rt_net::Upgrader {
        self.upgrader.clone()
    }

    /// Start the server, stopping on Ctrl+C (`SIGINT`) or `SIGTERM`, and
    /// replacing itself with the program's new build on `SIGUSR2` without
    /// losing a connection (KEP-0015, see [`upgrader`](Self::upgrader)).
    ///
    /// Returns once every shard has drained. An error means the address could
    /// not be parsed or bound; a failure on one connection never takes the
    /// server down.
    ///
    /// On a platform with no interrupt support the server still runs — it just
    /// has to be stopped through [`shutdown_handle`](Self::shutdown_handle) or
    /// by killing the process, and says so on stderr rather than pretending the
    /// handler was installed.
    pub fn run(self) -> io::Result<()> {
        let shutdown = self.shutdown.clone();
        if let Err(e) = rt_core::on_interrupt(move || shutdown.trigger()) {
            kernway_log::warn!(target: "kernway_server", "Ctrl+C will not shut down gracefully: {e}");
        }
        if rt_net::supports_upgrade() {
            let (upgrader, shutdown) = (self.upgrader.clone(), self.shutdown.clone());
            let installed = rt_core::on_upgrade_request(move || {
                // The successor is accepting: stepping down loses nothing.
                // On failure it has been stopped and this server goes on.
                if upgrader.upgrade().is_ok() {
                    shutdown.trigger();
                }
            });
            if let Err(e) = installed {
                kernway_log::warn!(target: "kernway_server", "SIGUSR2 will not upgrade the server: {e}");
            }
        }
        self.run_until_shutdown()
    }

    /// Like [`run`](Self::run), but without installing any signal handler —
    /// only [`shutdown_handle`](Self::shutdown_handle) stops it.
    ///
    /// This is what an app that already owns its own signal handling wants, and
    /// what tests want: installing a process-wide handler from a test would
    /// change how the whole test binary responds to Ctrl+C.
    pub fn run_until_shutdown(mut self) -> io::Result<()> {
        let addr: SocketAddr = self.addr.parse().map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("bad address {}: {e}", self.addr),
            )
        })?;

        let mut config = ShardConfig::new(addr)
            .drain_timeout(self.drain)
            .max_connections(self.conn.limits.max_connections)
            .pin_threads(self.pin_shards)
            .upgrades(self.upgrader.clone());
        if let Some(shards) = self.shards {
            config = config.shards(shards);
        }

        // Before the shards start: their reactors pick the driver when created.
        match &self.io_backend {
            Ok(Some(backend)) => rt_core::set_io_backend(*backend),
            Ok(None) => {}
            Err(e) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("server.io_backend: {e}"),
                ))
            }
        }
        match &self.uring {
            Ok(Some(tuning)) => rt_core::set_uring_config(*tuning)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?,
            Ok(None) => {}
            Err(e) => return Err(io::Error::new(io::ErrorKind::InvalidInput, e.clone())),
        }

        // Before the shards start: only executors created after this are watched.
        rt_core::watch_slow_polls(SLOW_POLL, report_slow_poll);

        #[cfg(all(feature = "tls", feature = "http2"))]
        let http2 = self.conn.http2.is_some();
        #[cfg(all(feature = "tls", not(feature = "http2")))]
        let http2 = false;
        #[cfg(feature = "tls")]
        let tls = self.tls.map(|source| source.resolve(http2)).transpose()?;
        #[cfg(feature = "tls")]
        let scheme = if tls.is_some() { "https" } else { "http" };
        // Kernel TLS where this kernel and the TLS config allow it (KEP-0020).
        #[cfg(all(feature = "tls", target_os = "linux"))]
        let kernel_tls = self.conn.kernel_tls && tls.as_deref().is_some_and(kernway_tls::ktls::available);
        #[cfg(not(feature = "tls"))]
        let scheme = "http";
        println!("🚀  Kernway listening on {scheme}://{addr}");
        println!("     {} shard(s), press Ctrl+C to stop\n", config.shards);

        let router = Arc::clone(&self.router);
        let context = Arc::clone(&self.context);
        let middlewares = Arc::clone(&self.middlewares);
        let static_files = self.static_files.clone();
        let conn = Arc::clone(&self.conn);
        let shutdown = self.shutdown.clone();

        let shard_init = self.shard_init.clone();
        // The scheduler runs on shard 0 only: one per process, not one per core.
        let scheduler = Arc::new(std::sync::Mutex::new((!self.scheduler.is_empty()).then(|| self.scheduler.clone())));
        let scheduler_stop = self.shutdown.clone();
        let background = Arc::new(std::sync::Mutex::new(std::mem::take(&mut self.background)));
        let init = move |index: usize| {
            if index == 0 {
                if let Some(jobs) = scheduler.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take() {
                    rt_core::spawn(jobs.run(scheduler_stop.clone()));
                }
                for (name, service) in std::mem::take(&mut *background.lock().unwrap_or_else(std::sync::PoisonError::into_inner)) {
                    kernway_log::debug!(target: "kernway_server", "background service {name} started");
                    rt_core::spawn(service(scheduler_stop.clone()));
                }
            }
            if let Some(init) = &shard_init {
                init(index);
            }
        };
        let access_log = self.conn.access_log.clone();
        #[cfg(target_os = "linux")]
        let upload_dir = self.conn.upload.temp_dir.clone();
        let result = rt_net::run_shards_with_init(config, self.shutdown, init, move |stream| {
            let router = Arc::clone(&router);
            let context = Arc::clone(&context);
            let middlewares = Arc::clone(&middlewares);
            let static_files = static_files.clone();
            let conn = Arc::clone(&conn);
            let shutdown = shutdown.clone();
            #[cfg(feature = "tls")]
            let tls = tls.clone();
            async move {
                #[cfg(feature = "tls")]
                if let Some(tls) = tls {
                    // The session moves to the kernel after the handshake
                    // where it can (KEP-0020); the handshake then reads one
                    // record at a time.
                    #[cfg(target_os = "linux")]
                    if kernel_tls && !stream.is_completion() {
                        let accept = kernway_tls::ServerTlsStream::accept_for_kernel(stream, tls);
                        let Ok(Ok(stream)) = rt_core::timeout(conn.limits.head_timeout, accept).await else { return };
                        match stream.into_kernel() {
                            Ok(stream) => {
                                let h2 = stream.alpn_protocol() == Some(b"h2");
                                serve_tls(stream, h2, router, context, middlewares, static_files, conn, shutdown).await;
                            }
                            Err(kernway_tls::ktls::IntoKernel::Kept(stream)) => {
                                let h2 = stream.alpn_protocol() == Some(b"h2");
                                serve_tls(*stream, h2, router, context, middlewares, static_files, conn, shutdown).await;
                            }
                            // The keys were taken and the kernel refused
                            // them: nothing can be sent safely; close.
                            Err(kernway_tls::ktls::IntoKernel::Lost(e)) => {
                                kernway_log::debug!(target: "kernway_server", "kernel TLS refused a session: {e}");
                            }
                        }
                        return;
                    }
                    // A client that stalls mid-handshake is let go like one
                    // that stalls mid-head.
                    let accept = kernway_tls::ServerTlsStream::accept(stream, tls);
                    if let Ok(Ok(stream)) = rt_core::timeout(conn.limits.head_timeout, accept).await {
                        let h2 = stream.alpn_protocol() == Some(b"h2");
                        serve_tls(stream, h2, router, context, middlewares, static_files, conn, shutdown).await;
                    }
                    return;
                }
                serve_connection(stream, router, context, middlewares, static_files, conn, shutdown).await;
            }
        });

        // Every shard has drained: no upload will reuse a spool file now.
        #[cfg(target_os = "linux")]
        crate::conn::spool_pool::evict(&upload_dir);
        // Write out the last requests' lines.
        if let Some(log) = access_log {
            log.flush();
        }
        if result.is_ok() {
            println!("👋  Kernway stopped");
        }
        result
    }
}

/// Serve one TLS connection: HTTP/2 if the client chose it by ALPN
/// (KEP-0019), HTTP/1.1 otherwise.
#[cfg(feature = "tls")]
#[allow(clippy::too_many_arguments)]
async fn serve_tls<T: crate::conn::transport::Transport>(
    stream: T,
    h2: bool,
    router: Arc<Router>,
    context: Arc<AppContext>,
    middlewares: Arc<Vec<Arc<dyn Middleware>>>,
    static_files: Option<Arc<StaticFiles>>,
    conn: Arc<ConnConfig>,
    shutdown: rt_core::shutdown::Shutdown,
) {
    #[cfg(feature = "http2")]
    if h2 && conn.http2.is_some() {
        crate::conn::h2::serve_h2(stream, Vec::new(), router, context, middlewares, static_files, conn, shutdown).await;
        return;
    }
    #[cfg(not(feature = "http2"))]
    let _ = h2;
    serve_connection(stream, router, context, middlewares, static_files, conn, shutdown).await;
}

/// Wrap a synchronous test body as an async [`Handler`](crate::router::Handler).
#[cfg(test)]
pub(crate) fn sync_handler(
    f: impl Fn(kernway_core::request::Request, &RequestScope) -> Response + Send + Sync + 'static,
) -> crate::router::Handler {
    Arc::new(move |req, scope| {
        let resp = f(req, scope);
        Box::pin(async move { resp })
    })
}

/// Block on a future in a sync test.
#[cfg(test)]
pub(crate) fn block_on<F: std::future::Future>(f: F) -> F::Output {
    rt_core::Executor::new().unwrap().block_on(f).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    
    
    use std::io;
    
    
    
    use std::sync::Arc;
    
    
    use di_core::{AppContext, RequestScope};
    use kernway_config::{Config, FromConfig};
    use kernway_core::{
        error::StatusCode,
        request::Request,
        response::Response,
    };
    
    
    use rt_core::Shutdown;
    
    use crate::{
        limits::ServerLimits,
        middleware::{Middleware, Next},
        router::Router,
    };
    use kernway_core::layer::BoxFuture;
    
    
    
    
    

    fn get(path: &str) -> Request {
        Request::new("GET", path)
    }

    #[test]
    fn upload_settings_come_from_server_upload_unless_the_builder_set_them() {
        let config = |text: &str| Config::builder().parse(text).build();
        let text = "server.upload.max_inmemory_body = 64KB\nserver.upload.max_upload_size = 10mb\nserver.upload.temp_dir = /srv/up";
        let app = KernwayApp::builder().config(config(text)).build();
        let u = &app.conn.upload;
        assert_eq!((u.max_inmemory_body, u.max_upload_size), (64 * 1024, 10 * 1024 * 1024));
        assert_eq!(u.temp_dir, std::path::PathBuf::from("/srv/up"));

        // What the builder set wins; the rest still come from the config.
        let app = KernwayApp::builder().max_upload_size(7).upload_temp_dir("/elsewhere").config(config(text)).build();
        let u = &app.conn.upload;
        assert_eq!((u.max_inmemory_body, u.max_upload_size), (64 * 1024, 7));
        assert_eq!(u.temp_dir, std::path::PathBuf::from("/elsewhere"));

        // A value that is not a size is ignored: the default stays.
        let app = KernwayApp::builder().config(config("server.upload.max_upload_size = lots")).build();
        assert_eq!(app.conn.upload.max_upload_size, UploadConfig::default().max_upload_size);
    }

    #[test]
    fn sizes_read_as_spring_reads_them() {
        assert_eq!(parse_size("1048576"), Some(1_048_576));
        assert_eq!(parse_size(" 512KB "), Some(512 * 1024));
        assert_eq!(parse_size("10MB"), Some(10 << 20));
        assert_eq!(parse_size("4gib"), Some(4 << 30));
        assert_eq!(parse_size("2 M"), Some(2 << 20));
        for bad in ["", "MB", "1.5MB", "-1", "10XB", "99999999999999999999TB"] {
            assert_eq!(parse_size(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn config_drives_the_address_and_registers_beans() {
        // A typed config bean (what #[configuration] generates by hand here).
        struct DbConfig {
            url: String,
        }
        impl FromConfig for DbConfig {
            fn from_config(config: &Config) -> Self {
                DbConfig {
                    url: config.get_str("db.url").unwrap_or_default().to_string(),
                }
            }
        }

        let config = Config::builder()
            .parse("server.port = 7654\ndb.url = postgres://localhost/app")
            .build();
        let app = KernwayApp::builder()
            .config(config)
            .configure::<DbConfig>()
            .build();

        // No .bind() → the address came from server.port.
        assert_eq!(app.addr, "0.0.0.0:7654");
        // The Config itself is an injectable bean.
        assert_eq!(
            app.context.get::<Config>().unwrap().get_str("db.url"),
            Some("postgres://localhost/app")
        );
        // The typed config bean was built from the config and registered.
        assert_eq!(
            app.context.get::<DbConfig>().unwrap().url,
            "postgres://localhost/app"
        );
    }

    #[test]
    fn an_explicit_bind_wins_over_config() {
        let config = Config::builder().parse("server.port = 1111").build();
        let app = KernwayApp::builder()
            .bind("127.0.0.1:2222")
            .config(config)
            .build();
        assert_eq!(
            app.addr, "127.0.0.1:2222",
            "explicit bind is not overridden by config"
        );
    }

    /// `server.drain_timeout` and `server.upgrade.ready_timeout` are read at
    /// build; code wins over config; a value that is not a duration is ignored.
    #[test]
    fn drain_and_upgrade_timeouts_come_from_config() {
        let config = |text: &str| Config::builder().parse(text).build();
        let app = KernwayApp::builder().config(config("server.port = 1")).build();
        assert_eq!(app.drain, rt_net::DEFAULT_DRAIN_TIMEOUT);
        assert!(format!("{:?}", app.upgrader()).contains(&format!("{:?}", rt_net::DEFAULT_READY_TIMEOUT)));

        let text = "server.drain_timeout = 5s\nserver.upgrade.ready_timeout = 3m";
        let app = KernwayApp::builder().config(config(text)).build();
        assert_eq!(app.drain, Duration::from_secs(5));
        assert!(format!("{:?}", app.upgrader()).contains("180s"), "{:?}", app.upgrader());

        let app = KernwayApp::builder()
            .drain_timeout(Duration::from_secs(1))
            .upgrade_ready_timeout(Duration::from_secs(7))
            .config(config(text))
            .build();
        assert_eq!(app.drain, Duration::from_secs(1));
        assert!(format!("{:?}", app.upgrader()).contains("7s"), "{:?}", app.upgrader());

        let app = KernwayApp::builder().config(config("server.drain_timeout = soon")).build();
        assert_eq!(app.drain, rt_net::DEFAULT_DRAIN_TIMEOUT);
    }

    /// `server.uring.*` is read at build: unset keys keep their defaults, a
    /// value that is not a number or is out of range refuses to start.
    #[test]
    fn uring_tuning_comes_from_config_and_bad_values_refuse_to_start() {
        let config = |text: &str| Config::builder().parse(text).build();
        let app = KernwayApp::builder().config(config("server.port = 1")).build();
        assert_eq!(app.uring, Ok(None));
        let app = KernwayApp::builder()
            .config(config("server.uring.recv_buffers = 1024\nserver.uring.send_budget = 65536"))
            .build();
        let want = rt_core::UringConfig { recv_buffers: 1024, send_budget: 65536, ..Default::default() };
        assert_eq!(app.uring, Ok(Some(want)));

        for (text, key) in [
            ("server.uring.recv_buffers = lots", "recv_buffers"),
            ("server.uring.recv_buffers = 500", "recv_buffers"),
            ("server.uring.recv_buffer_size = 100", "recv_buffer_size"),
        ] {
            let err = KernwayApp::builder().bind("127.0.0.1:0").config(config(text)).build().run_until_shutdown().unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "{text}");
            assert!(err.to_string().contains(key), "{text}: {err}");
        }
    }

    /// `server.io_backend` is read at build; code wins over config; a value
    /// naming no driver refuses to start instead of meaning `auto`.
    #[test]
    fn the_io_backend_comes_from_config_and_a_typo_refuses_to_start() {
        use rt_core::IoBackend;
        let config = |text: &str| Config::builder().parse(text).build();

        let app = KernwayApp::builder().config(config("server.port = 1")).build();
        assert_eq!(app.io_backend, Ok(None), "unset: rt-core's default applies");
        let app = KernwayApp::builder().config(config("server.io_backend = uring")).build();
        assert_eq!(app.io_backend, Ok(Some(IoBackend::Uring)));
        let app = KernwayApp::builder()
            .io_backend(IoBackend::Readiness)
            .config(config("server.io_backend = uring"))
            .build();
        assert_eq!(app.io_backend, Ok(Some(IoBackend::Readiness)), "code wins");

        let app = KernwayApp::builder()
            .bind("127.0.0.1:0")
            .config(config("server.io_backend = epol"))
            .build();
        let err = app.run_until_shutdown().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert!(err.to_string().contains("epol"), "{err}");
    }

    /// Shards float by default; config can pin them; code wins over config.
    #[test]
    fn shards_are_unpinned_unless_asked() {
        let empty = || Config::builder().parse("").build();
        assert!(!KernwayApp::builder().config(empty()).build().pin_shards);
        let pinned = Config::builder().parse("server.pin_shards = true").build();
        assert!(KernwayApp::builder().config(pinned).build().pin_shards);
        let pinned = Config::builder().parse("server.pin_shards = true").build();
        assert!(!KernwayApp::builder().config(pinned).pin_shards(false).build().pin_shards);
    }

    #[test]
    fn unmatched_route_is_a_404_with_a_json_body() {
        let router = Router::new();
        let ctx = AppContext::new();
        let response = block_on(handle(get("/nope"), &router, &ctx, &[]));
        assert_eq!(response.status, StatusCode::NOT_FOUND);
        assert!(String::from_utf8_lossy(response.body_bytes()).contains("no route for GET /nope"));
    }

    #[test]
    fn a_matched_route_runs_its_handler() {
        let mut router = Router::new();
        router.add(
            "GET",
            "/ping",
            sync_handler(|_req, _ctx| Response::new(StatusCode::OK).body(b"pong".to_vec())),
        );
        let response = block_on(handle(get("/ping"), &router, &AppContext::new(), &[]));
        assert_eq!(response.body_bytes(), b"pong");
    }

    #[test]
    fn path_params_reach_the_handler() {
        let mut router = Router::new();
        router.add(
            "GET",
            "/users/{id}",
            sync_handler(|req: Request, _ctx: &RequestScope| {
                Response::new(StatusCode::OK).body(req.path_params["id"].clone().into_bytes())
            }),
        );
        let response = block_on(handle(get("/users/42"), &router, &AppContext::new(), &[]));
        assert_eq!(response.body_bytes(), b"42");
    }

    #[test]
    fn a_panicking_handler_becomes_a_500() {
        let mut router = Router::new();
        router.add(
            "GET",
            "/boom",
            sync_handler(|_req, _ctx| -> Response { panic!("handler exploded") }),
        );
        let response = block_on(handle(get("/boom"), &router, &AppContext::new(), &[]));
        assert_eq!(response.status, StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[test]
    fn role_allowed_reads_the_role_from_the_scope() {
        // What #[require_role] compiles to. No context (no auth) → not allowed.
        let app = AppContext::new();
        let scope = RequestScope::new(&app);
        assert!(
            !role_allowed(&scope, "ADMIN"),
            "no SecurityContext → denied"
        );

        // An authenticated context with the role → allowed; another role → denied.
        scope.set(kernway_security::SecurityContext::authenticated(
            "u",
            ["ADMIN"],
        ));
        assert!(role_allowed(&scope, "ADMIN"));
        assert!(!role_allowed(&scope, "USER"));
    }

    #[test]
    fn on_panic_customises_the_panic_response() {
        let mut router = Router::new();
        router.add(
            "GET",
            "/boom",
            sync_handler(|_req, _ctx| -> Response { panic!("kaboom") }),
        );
        // Register a custom panic handler the way `build()` does from `on_panic`.
        let mut context = AppContext::new();
        context
            .register_instance::<PanicHandler>(Arc::new(PanicHandler(Box::new(|message: &str| {
                Response::new(StatusCode::SERVICE_UNAVAILABLE)
                    .body(format!("caught: {message}").into_bytes())
            }))))
            .unwrap();

        let response = block_on(handle(get("/boom"), &router, &context, &[]));
        assert_eq!(
            response.status,
            StatusCode::SERVICE_UNAVAILABLE,
            "custom status used"
        );
        assert!(
            String::from_utf8_lossy(response.body_bytes()).contains("caught: kaboom"),
            "custom body carries the panic message"
        );
    }

    #[test]
    fn middleware_wraps_the_handler() {
        struct Tag;
        impl Middleware for Tag {
            fn name(&self) -> &'static str {
                "Tag"
            }
            fn handle<'a>(
                &'a self,
                req: Request,
                scope: &'a RequestScope,
                next: Next<'a>,
            ) -> BoxFuture<'a, Response> {
                Box::pin(async move {
                    let mut resp = next.run(req, scope).await;
                    resp.headers.insert("x-tag", "seen");
                    resp
                })
            }
        }

        let mut router = Router::new();
        router.add(
            "GET",
            "/x",
            sync_handler(|_req, _ctx| Response::new(StatusCode::OK)),
        );
        let layers: Vec<Arc<dyn Middleware>> = vec![Arc::new(Tag)];
        let response = block_on(handle(get("/x"), &router, &AppContext::new(), &layers));
        assert_eq!(response.headers.get("x-tag").unwrap(), "seen");
    }

    /// Serve exactly one connection on an ephemeral port and return what the
    /// client received — the real socket → parse → handle → encode path.
    ///
    /// Keep-alive off: the client reads to EOF, so a persistent connection
    /// would make every caller wait out the idle timeout.
    fn round_trip(router: Router, raw_request: &'static str) -> String {
        round_trip_with(
            router,
            raw_request,
            KeepAliveConfig {
                enabled: false,
                ..Default::default()
            },
        )
    }

    fn round_trip_with(
        router: Router,
        raw_request: &'static str,
        keep_alive: KeepAliveConfig,
    ) -> String {
        use std::io::{Read, Write};

        let ex = rt_core::Executor::new().unwrap();
        let (mut listener, addr) = ex
            .block_on(async {
                let l = rt_net::AsyncTcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
                let a = l.local_addr().unwrap();
                (l, a)
            })
            .unwrap();

        let client = std::thread::spawn(move || {
            let mut sock = std::net::TcpStream::connect(addr).unwrap();
            sock.write_all(raw_request.as_bytes()).unwrap();
            let mut got = String::new();
            sock.read_to_string(&mut got).unwrap();
            got
        });

        let router = Arc::new(router);
        let context = Arc::new(AppContext::new());
        let middlewares: Arc<Vec<Arc<dyn Middleware>>> = Arc::new(Vec::new());
        ex.block_on(async move {
            let (stream, _) = listener.accept().await.unwrap();
            serve_connection(
                stream,
                router,
                context,
                middlewares,
                None,
                Arc::new(ConnConfig::new(keep_alive, FILE_CHUNK, UploadConfig::default(), ServerLimits::default())),
                Shutdown::new(),
            )
            .await;
        })
        .unwrap();

        client.join().unwrap()
    }

    #[test]
    fn serves_a_real_http_request_over_the_async_transport() {
        let mut router = Router::new();
        router.add(
            "GET",
            "/hello",
            sync_handler(|_req, _ctx| {
                Response::new(StatusCode::OK)
                    .content_type("text/plain")
                    .body(b"hi".to_vec())
            }),
        );

        let got = round_trip(router, "GET /hello HTTP/1.1\r\nHost: x\r\n\r\n");
        assert!(got.starts_with("HTTP/1.1 200 OK\r\n"), "got {got:?}");
        assert!(got.contains("content-length: 2\r\n"));
        assert!(got.ends_with("hi"));
    }

    /// A router with `GET`+`POST /items` and `DELETE /items/{id}`.
    fn items_router() -> Router {
        let mut router = Router::new();
        for (method, pattern) in [
            ("GET", "/items"),
            ("POST", "/items"),
            ("DELETE", "/items/{id}"),
        ] {
            router.add(
                method,
                pattern,
                sync_handler(|_req, _ctx| Response::new(StatusCode::OK)),
            );
        }
        router
    }

    fn options(path: &str) -> Request {
        Request::new("OPTIONS", path)
    }

    #[test]
    fn options_without_a_route_answers_204_with_allow() {
        let router = items_router();
        let response = block_on(handle(options("/items"), &router, &AppContext::new(), &[]));
        assert_eq!(response.status, StatusCode::NO_CONTENT);
        assert_eq!(response.headers.get("allow").unwrap(), "GET, HEAD, POST, OPTIONS");
        assert!(response.body_bytes().is_empty());

        let response = block_on(handle(
            options("/items/7"),
            &router,
            &AppContext::new(),
            &[],
        ));
        assert_eq!(response.headers.get("allow").unwrap(), "DELETE, OPTIONS");
    }

    #[test]
    fn options_on_an_unknown_path_is_still_404() {
        let response = block_on(handle(
            options("/nope"),
            &items_router(),
            &AppContext::new(),
            &[],
        ));
        assert_eq!(response.status, StatusCode::NOT_FOUND);
    }

    #[test]
    fn options_star_lists_every_method_the_app_serves() {
        let response = block_on(handle(
            options("*"),
            &items_router(),
            &AppContext::new(),
            &[],
        ));
        assert_eq!(response.status, StatusCode::NO_CONTENT);
        let allow = response.headers.get("allow").unwrap();
        for m in ["GET", "POST", "DELETE", "OPTIONS"] {
            assert!(allow.contains(m), "{m} missing from {allow:?}");
        }

        // Even an app with no routes answers `OPTIONS *`.
        let response = block_on(handle(
            options("*"),
            &Router::new(),
            &AppContext::new(),
            &[],
        ));
        assert_eq!(response.status, StatusCode::NO_CONTENT);
        assert_eq!(response.headers.get("allow").unwrap(), "OPTIONS");
    }

    #[test]
    fn an_explicit_options_route_wins_over_the_automatic_answer() {
        let mut router = items_router();
        router.add(
            "OPTIONS",
            "/items",
            sync_handler(|_req, _ctx| Response::new(StatusCode::OK).body(b"custom".to_vec())),
        );
        let response = block_on(handle(options("/items"), &router, &AppContext::new(), &[]));
        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(response.body_bytes(), b"custom");
        assert!(response.headers.get("allow").is_none());

        // …and the automatic answer now lists OPTIONS once, in place.
        assert_eq!(router.allowed_methods("/items"), ["GET", "POST", "OPTIONS"]);
    }

    #[test]
    fn options_round_trips_over_http() {
        let got = round_trip(items_router(), "OPTIONS /items HTTP/1.1\r\nHost: x\r\n\r\n");
        assert!(
            got.starts_with("HTTP/1.1 204 No Content\r\n"),
            "got {got:?}"
        );
        assert!(got.contains("allow: GET, HEAD, POST, OPTIONS\r\n"), "got {got:?}");
        assert!(got.ends_with("\r\n\r\n"), "204 carries no body: {got:?}");
    }

    /// Status line of a raw response, e.g. `HTTP/1.1 204 No Content`.
    fn status_line(raw: &str) -> &str {
        raw.lines().next().unwrap_or("")
    }

    #[test]
    fn options_odd_paths_match_exactly_what_get_would() {
        // OPTIONS must agree with routing: wherever GET/POST would match, OPTIONS
        // answers 204; wherever they would 404, so does OPTIONS.
        let cases: [(&'static str, &str); 9] = [
            ("OPTIONS /items?x=1&y=2 HTTP/1.1\r\nHost: x\r\n\r\n", "204"), // query ignored
            ("OPTIONS /items/ HTTP/1.1\r\nHost: x\r\n\r\n", "204"),        // trailing slash
            ("OPTIONS //items HTTP/1.1\r\nHost: x\r\n\r\n", "204"),        // doubled slash
            ("OPTIONS /items/7 HTTP/1.1\r\nHost: x\r\n\r\n", "204"),       // param route
            ("OPTIONS /items/7/extra HTTP/1.1\r\nHost: x\r\n\r\n", "404"), // deeper than any route
            ("OPTIONS /ITEMS HTTP/1.1\r\nHost: x\r\n\r\n", "404"),         // paths are case-sensitive
            ("OPTIONS / HTTP/1.1\r\nHost: x\r\n\r\n", "404"),              // no root route
            ("OPTIONS /nope HTTP/1.1\r\nHost: x\r\n\r\n", "404"),          // unknown
            ("GET * HTTP/1.1\r\nHost: x\r\n\r\n", "404"),                  // `*` is OPTIONS-only
        ];
        for (raw, want) in cases {
            let got = round_trip(items_router(), raw);
            assert!(
                status_line(&got).contains(want),
                "{:?} → {:?}, want {want}",
                raw.lines().next().unwrap(),
                status_line(&got)
            );
        }
        // And the GET side of the same odd paths, for the comparison above.
        for (raw, want) in [
            ("GET /items/ HTTP/1.1\r\nHost: x\r\n\r\n", "200"),
            ("GET //items HTTP/1.1\r\nHost: x\r\n\r\n", "200"),
            ("GET /ITEMS HTTP/1.1\r\nHost: x\r\n\r\n", "404"),
        ] {
            let got = round_trip(items_router(), raw);
            assert!(status_line(&got).contains(want), "{raw:?} → {got:?}");
        }
    }

    fn cors_layers() -> Vec<Arc<dyn Middleware>> {
        vec![Arc::new(crate::Cors::new().allow_origin("https://app.example"))]
    }

    fn with_headers(mut req: Request, headers: &[(&str, &str)]) -> Request {
        for (k, v) in headers {
            req.headers.insert(k, v);
        }
        req
    }

    #[test]
    fn a_cors_preflight_is_answered_by_cors_never_by_the_router() {
        let mut router = items_router();
        // An explicit OPTIONS route that would be obvious if it ever ran.
        router.add(
            "OPTIONS",
            "/items",
            sync_handler(|_req, _ctx| Response::new(StatusCode::OK).body(b"route".to_vec())),
        );
        let preflight = |path: &str| {
            with_headers(
                options(path),
                &[
                    ("origin", "https://app.example"),
                    ("access-control-request-method", "POST"),
                ],
            )
        };
        let layers = cors_layers();

        // Known path, even one with an explicit OPTIONS route: Cors answers.
        let r = block_on(handle(preflight("/items"), &router, &AppContext::new(), &layers));
        assert_eq!(r.status, StatusCode::NO_CONTENT);
        assert_eq!(
            r.headers.get("access-control-allow-origin").unwrap(),
            "https://app.example"
        );
        assert!(r.headers.get("access-control-allow-methods").is_some());
        assert!(r.body_bytes().is_empty(), "the OPTIONS route must not run");
        assert!(r.headers.get("allow").is_none(), "the router must not answer");

        // Path no route serves: still Cors' 204, not our 404 — a preflight
        // never reaches routing (the real request that follows will 404).
        let r = block_on(handle(preflight("/nope"), &router, &AppContext::new(), &layers));
        assert_eq!(r.status, StatusCode::NO_CONTENT);
        assert!(r.headers.get("allow").is_none());

        // Disallowed origin: Cors' bare 204 (no allow-origin) → the browser blocks.
        let r = block_on(handle(
            with_headers(
                options("/items"),
                &[
                    ("origin", "https://evil.example"),
                    ("access-control-request-method", "POST"),
                ],
            ),
            &router,
            &AppContext::new(),
            &layers,
        ));
        assert_eq!(r.status, StatusCode::NO_CONTENT);
        assert!(r.headers.get("access-control-allow-origin").is_none());
        assert!(r.headers.get("allow").is_none());
    }

    #[test]
    fn a_plain_options_behind_cors_gets_the_router_answer_plus_cors_headers() {
        let layers = cors_layers();
        // No Access-Control-Request-Method → not a preflight → routed.
        let req = with_headers(options("/items"), &[("origin", "https://app.example")]);
        let r = block_on(handle(req, &items_router(), &AppContext::new(), &layers));
        assert_eq!(r.status, StatusCode::NO_CONTENT);
        assert_eq!(r.headers.get("allow").unwrap(), "GET, HEAD, POST, OPTIONS");
        assert_eq!(
            r.headers.get("access-control-allow-origin").unwrap(),
            "https://app.example"
        );

        // …and an unknown path is still 404 through Cors.
        let req = with_headers(options("/nope"), &[("origin", "https://app.example")]);
        let r = block_on(handle(req, &items_router(), &AppContext::new(), &layers));
        assert_eq!(r.status, StatusCode::NOT_FOUND);
    }

    #[test]
    fn serves_a_post_body_to_the_handler() {
        let mut router = Router::new();
        router.add(
            "POST",
            "/echo",
            sync_handler(|req: Request, _ctx: &RequestScope| {
                Response::new(StatusCode::OK).body(req.body.clone())
            }),
        );

        let got = round_trip(
            router,
            "POST /echo HTTP/1.1\r\ncontent-length: 5\r\n\r\nhello",
        );
        assert!(got.ends_with("hello"), "got {got:?}");
    }

    #[test]
    fn a_malformed_request_gets_a_400_rather_than_a_dropped_connection() {
        let got = round_trip(Router::new(), "GARBAGE\r\n\r\n");
        assert!(
            got.starts_with("HTTP/1.1 400 Bad Request\r\n"),
            "got {got:?}"
        );
    }

    /// Serve one connection with owned request bytes and a custom upload config.
    fn serve_upload(router: Router, request: Vec<u8>, upload: UploadConfig) -> String {
        use std::io::{Read, Write};
        let ex = rt_core::Executor::new().unwrap();
        let (mut listener, addr) = ex
            .block_on(async {
                let l = rt_net::AsyncTcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
                let a = l.local_addr().unwrap();
                (l, a)
            })
            .unwrap();
        let client = std::thread::spawn(move || {
            let mut sock = std::net::TcpStream::connect(addr).unwrap();
            sock.write_all(&request).unwrap();
            let mut got = Vec::new();
            sock.read_to_end(&mut got).unwrap();
            String::from_utf8_lossy(&got).into_owned()
        });
        let router = Arc::new(router);
        let context = Arc::new(AppContext::new());
        let middlewares: Arc<Vec<Arc<dyn Middleware>>> = Arc::new(Vec::new());
        ex.block_on(async move {
            let (stream, _) = listener.accept().await.unwrap();
            serve_connection(
                stream,
                router,
                context,
                middlewares,
                None,
                Arc::new(ConnConfig::new(
                    KeepAliveConfig::default(),
                    FILE_CHUNK,
                    upload,
                    ServerLimits::default(),
                )),
                Shutdown::new(),
            )
            .await;
        })
        .unwrap();
        client.join().unwrap()
    }

    #[test]
    fn a_large_body_spools_to_disk_not_memory() {
        // Threshold 1 KiB → a 100 KiB body streams to a temp file. The handler reports
        // what it saw: an empty in-memory body, and a spool file holding every byte.
        let mut router = Router::new();
        router.add(
            "POST",
            "/up",
            sync_handler(|req: Request, _ctx: &RequestScope| {
                let on_disk = req
                    .body_spool
                    .as_ref()
                    .map(|s| (s.len, std::fs::read(&s.path).map(|v| v.len()).unwrap_or(0)));
                Response::new(StatusCode::OK)
                    .body(format!("body={} spool={on_disk:?}", req.body.len()).into_bytes())
            }),
        );

        let payload = vec![b'm'; 100 * 1024];
        let mut request = format!(
            "POST /up HTTP/1.1\r\nHost: x\r\ncontent-length: {}\r\n\r\n",
            payload.len()
        )
        .into_bytes();
        request.extend_from_slice(&payload);

        let upload = UploadConfig {
            max_inmemory_body: 1024,
            ..UploadConfig::default()
        };
        let got = serve_upload(router, request, upload);
        assert!(
            got.ends_with(&format!(
                "body=0 spool=Some(({}, {}))",
                payload.len(),
                payload.len()
            )),
            "large body must be spooled whole to disk with an empty in-memory body: {got:?}"
        );
    }

    #[test]
    fn a_small_body_stays_in_memory() {
        // Under the threshold → the existing fast path: in `req.body`, no spool.
        let mut router = Router::new();
        router.add(
            "POST",
            "/up",
            sync_handler(|req: Request, _ctx: &RequestScope| {
                Response::new(StatusCode::OK).body(
                    format!("body={} spool={}", req.body.len(), req.body_spool.is_some())
                        .into_bytes(),
                )
            }),
        );
        let request = b"POST /up HTTP/1.1\r\nHost: x\r\ncontent-length: 5\r\n\r\nhello".to_vec();
        let upload = UploadConfig {
            max_inmemory_body: 1024,
            ..UploadConfig::default()
        };
        let got = serve_upload(router, request, upload);
        assert!(
            got.ends_with("body=5 spool=false"),
            "small body stays in memory: {got:?}"
        );
    }

    #[test]
    fn an_upload_over_the_ceiling_is_refused_with_413() {
        let payload = vec![b'x'; 5000];
        let mut request = format!(
            "POST /up HTTP/1.1\r\nHost: x\r\ncontent-length: {}\r\n\r\n",
            payload.len()
        )
        .into_bytes();
        request.extend_from_slice(&payload);
        // Ceiling 1000 < 5000 → 413 before any body is spooled.
        let upload = UploadConfig {
            max_inmemory_body: 100,
            max_upload_size: 1000,
            ..UploadConfig::default()
        };
        let got = serve_upload(Router::new(), request, upload);
        assert!(
            got.starts_with("HTTP/1.1 413"),
            "over-limit upload must be refused: {got:?}"
        );
    }

    #[test]
    fn upload_file_persist_moves_the_spooled_file() {
        let dir = std::env::temp_dir();
        let src = dir.join(format!("kernway-test-src-{}.tmp", std::process::id()));
        let dst = dir.join(format!("kernway-test-dst-{}.tmp", std::process::id()));
        std::fs::write(&src, b"song bytes").unwrap();

        let mut req = Request::new("POST", "/up");
        req.body_spool = Some(kernway_core::request::SpooledBody {
            lease: None,
            recycle: None,
            path: src.clone(),
            len: 10,
        });
        let upload = crate::upload::UploadFile::from_request(&req).unwrap();
        assert_eq!(upload.len(), 10);

        let dst_move = dst.clone();
        rt_core::Executor::new()
            .unwrap()
            .block_on(async move { upload.persist(dst_move).await.unwrap() })
            .unwrap();

        assert_eq!(
            std::fs::read(&dst).unwrap(),
            b"song bytes",
            "content moved intact"
        );
        assert!(!src.exists(), "source temp file was moved away");
        std::fs::remove_file(&dst).ok();
    }

    #[test]
    fn a_bad_address_is_reported_instead_of_panicking() {
        let err = KernwayApp::builder()
            .bind("not-an-address")
            .build()
            .run()
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    /// `.metrics(path)`: requests are counted by status class and timed, and the
    /// path serves them (with the process metrics) in the Prometheus text format.
    #[cfg(feature = "metrics")]
    #[test]
    fn metrics_counts_requests_and_serves_them() {
        let app = KernwayApp::builder()
            .metrics("/metrics")
            .get("/ok", |_req: Request, _s: &RequestScope| async { Response::new(StatusCode::OK) })
            .build();
        let run = |path: &str| block_on(handle(get(path), &app.router, &app.context, &app.middlewares));
        let count = |text: &str, class: &str| -> u64 {
            let key = format!("http_requests_total{{class=\"{class}\"}} ");
            text.lines().find_map(|l| l.strip_prefix(key.as_str())).map_or(0, |v| v.trim().parse().unwrap())
        };
        let before = String::from_utf8(run("/metrics").body_bytes().to_vec()).unwrap();
        assert_eq!(run("/ok").status, StatusCode::OK);
        assert_eq!(run("/ok").status, StatusCode::OK);
        assert_eq!(run("/missing").status.0, 404);
        let resp = run("/metrics");
        assert!(resp.headers.get("content-type").unwrap().starts_with("text/plain"));
        let text = String::from_utf8(resp.body_bytes().to_vec()).unwrap();
        // The global registry is process-wide: compare against the scrape before.
        assert!(count(&text, "2xx") >= count(&before, "2xx") + 2, "{text}");
        assert!(count(&text, "4xx") > count(&before, "4xx"), "{text}");
        assert!(text.contains("# TYPE http_request_duration_seconds histogram"), "{text}");
    }
}
