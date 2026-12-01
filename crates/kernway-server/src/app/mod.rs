//! KernwayApp — app builder + HTTP server.
//!
//! The transport is [`rt_net`]: one shard per core, each with its own
//! `SO_REUSEPORT` listener and executor, one task per connection. Handlers and
//! middleware are still synchronous — they run to completion inside the
//! connection's task — so porting the transport did not change a single
//! handler signature. Making them `async` is the next step, and belongs with
//! the `kernway-core` spec work.

use std::any::Any;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskCx, Poll};
use std::time::Duration;

use di_core::{AppContext, RequestScope};
use kernway_config::{Config, FromConfig};
use kernway_core::{
    error::StatusCode,
    request::Request,
    response::{Body, Response, Upgraded, UpgradedRead, UpgradedWrite},
};
use kernway_http::{
    encode_head, encode_head_chunked, encode_response, parse_head, Connection, ParsedHead,
};
use kernway_static::{mime_for, StaticFiles};
use rt_core::Shutdown;
use rt_net::{AsyncTcpStream, ShardConfig};

use crate::{
    middleware::{Middleware, Next},
    router::Router,
};
use kernway_core::layer::BoxFuture;

/// Read buffer growth step per connection.
const READ_CHUNK: usize = 8 * 1024;

/// Bounds on persistent connections.
#[derive(Debug, Clone, Copy)]
pub struct KeepAliveConfig {
    /// Serve more than one request per connection.
    pub enabled: bool,
    /// How long to wait for the next request before closing an idle connection.
    pub idle_timeout: Duration,
    /// Most requests to serve on one connection before closing it.
    pub max_requests: u32,
}

impl Default for KeepAliveConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            // Long enough for a browser to reuse the connection across a page
            // load, short enough that abandoned sockets do not accumulate.
            idle_timeout: Duration::from_secs(5),
            max_requests: 1000,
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

impl Default for UploadConfig {
    fn default() -> Self {
        Self {
            max_inmemory_body: 1024 * 1024, // 1 MiB — covers virtually all JSON/form posts
            max_upload_size: 4 * 1024 * 1024 * 1024, // 4 GiB — generous for media, bounded vs DoS
            temp_dir: std::env::temp_dir(),
        }
    }
}

/// Run the matched handler (the terminal of the middleware chain). The handler
/// owns the request and returns a `'static` future, so nothing here is borrowed
/// across its `await`.
fn run_handler(
    req: Request,
    router: &Router,
    scope: &RequestScope,
) -> BoxFuture<'static, Response> {
    match router.find(&req.method, &req.path) {
        Some((handler, params)) => {
            let mut req = req;
            req.path_params = params;
            handler(req, scope)
        }
        None if req.method.eq_ignore_ascii_case("OPTIONS") => {
            // No explicit OPTIONS route: answer it from the routing table
            // (RFC 9110 §9.3.7). `OPTIONS *` asks about the server as a whole.
            let server_wide = req.path == "*";
            let mut methods = if server_wide {
                router.all_methods()
            } else {
                router.allowed_methods(&req.path)
            };
            // A path no route serves is still a 404, OPTIONS or not.
            if methods.is_empty() && !server_wide {
                return not_found(&req);
            }
            if !methods.iter().any(|m| m == "OPTIONS") {
                methods.push("OPTIONS".to_string());
            }
            let allow = methods.join(", ");
            Box::pin(async move {
                let mut response = Response::new(StatusCode::NO_CONTENT);
                response.headers.insert("allow", &allow);
                response
            })
        }
        None => not_found(&req),
    }
}

/// The `404` for a request no route answers.
fn not_found(req: &Request) -> BoxFuture<'static, Response> {
    let body = format!(r#"{{"error":"no route for {} {}"}}"#, req.method, req.path);
    Box::pin(async move {
        Response::new(StatusCode::NOT_FOUND)
            .content_type("application/json")
            .body(body.into_bytes())
    })
}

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
    shards: Option<usize>,
    keep_alive: KeepAliveConfig,
    drain: Duration,
    max_connections: Option<usize>,
    /// Readiness checks, their timeout, and where liveness/readiness are served.
    readiness: Vec<crate::health::Check>,
    readiness_timeout: Duration,
    health_paths: Option<(String, String)>,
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
    /// Application event listeners (KEP-0013); the bus becomes a bean at `build`.
    events: Option<kernway_events::EventBusBuilder>,
}

/// A deferred typed-config bean registration, run once the config is resolved.
type ConfigBean = Box<dyn FnOnce(&Config, &mut AppContext)>;
/// A caller-supplied response builder for a caught handler panic.
type PanicFn = Box<dyn Fn(&str) -> Response + Send + Sync>;
/// A per-shard start hook (`on_shard_start`), given the shard index.
type ShardInit = Arc<dyn Fn(usize) + Send + Sync>;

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
            shards: None,
            keep_alive: KeepAliveConfig::default(),
            drain: rt_net::DEFAULT_DRAIN_TIMEOUT,
            max_connections: None,
            readiness: Vec::new(),
            readiness_timeout: crate::health::DEFAULT_CHECK_TIMEOUT,
            health_paths: None,
            config: None,
            config_beans: Vec::new(),
            panic_handler: None,
            shard_init: None,
            scheduler: kernway_scheduler::Scheduler::new(),
            events: Some(kernway_events::EventBus::builder()),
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
    /// `rt_net::CoreMesh`, a per-core cache, a timer wheel). Tasks it spawns
    /// count toward the shutdown drain, so they should stop on
    /// `rt_core::until_shutdown`.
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
        self.events = self.events.take().map(|b| b.on(name, listener));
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

    /// Tune persistent connections (idle timeout, request cap, on/off).
    pub fn keep_alive(mut self, keep_alive: KeepAliveConfig) -> Self {
        self.keep_alive = keep_alive;
        self
    }

    /// How long in-flight requests get to finish after shutdown is signalled.
    ///
    /// Keep it below the grace period your orchestrator allows (Kubernetes
    /// gives 30s before `SIGKILL`), or the drain is cut off by a kill anyway.
    pub fn drain_timeout(mut self, timeout: Duration) -> Self {
        self.drain = timeout;
        self
    }

    /// Serve at most `max` connections per shard at once. At the limit a shard stops
    /// accepting until one closes; new connections wait in the kernel backlog, so an
    /// overloaded core pushes back instead of taking on work it cannot finish. Pair with
    /// [`ConcurrencyLimit`](crate::ConcurrencyLimit) to shed requests on open
    /// connections.
    pub fn max_connections_per_shard(mut self, max: usize) -> Self {
        self.max_connections = Some(max);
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
    pub fn metrics(self, path: &str) -> Self {
        self.layer(crate::metrics::RequestMetrics::global())
            .get(path, |_req: Request, _scope: &RequestScope| async { crate::metrics::scrape() })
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

    /// Chunk size for streaming a file body, in bytes (default 64 KiB).
    ///
    /// Each chunk is one `read` on the blocking pool and one socket `write`, so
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
    pub fn max_inmemory_body(mut self, bytes: usize) -> Self {
        self.upload.max_inmemory_body = bytes;
        self
    }

    /// Hard ceiling on a request body, in bytes (default 4 GiB). A larger body is refused
    /// with `413 Payload Too Large` before any of it is spooled — the backstop against a
    /// disk-filling upload. Size it to your largest legitimate upload.
    pub fn max_upload_size(mut self, bytes: u64) -> Self {
        self.upload.max_upload_size = bytes;
        self
    }

    /// Directory for spooled upload temp files (default [`std::env::temp_dir`]). Point it
    /// at the same filesystem as your final storage so `UploadFile::persist` can rename
    /// rather than copy across devices.
    pub fn upload_temp_dir(mut self, dir: impl Into<std::path::PathBuf>) -> Self {
        self.upload.temp_dir = dir.into();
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
        let _ = self.context.register_instance::<Config>(Arc::new(config));
        // The application event bus (empty if no listener was added), as a bean.
        if let Some(events) = self.events.take() {
            let _ = self.context.register_instance::<kernway_events::EventBus>(Arc::new(events.build()));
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
        let shutdown = Shutdown::new();
        if let Some((live, ready)) = self.health_paths.take() {
            self.router.add("GET", &live, crate::router::IntoHandler::<()>::into_handler(|_req: Request, _scope: &RequestScope| async {
                crate::health::liveness()
            }));
            let checks = Arc::new(std::mem::take(&mut self.readiness));
            let (timeout, draining) = (self.readiness_timeout, shutdown.clone());
            self.router.add(
                "GET",
                &ready,
                crate::router::IntoHandler::<()>::into_handler(move |_req: Request, _scope: &RequestScope| {
                    let (checks, draining) = (Arc::clone(&checks), draining.clone());
                    async move { crate::health::readiness(&checks, timeout, &draining).await }
                }),
            );
        }
        KernwayApp {
            addr: self.addr,
            shards: self.shards,
            keep_alive: self.keep_alive,
            drain: self.drain,
            max_connections: self.max_connections,
            shutdown,
            router: Arc::new(self.router),
            context: Arc::new(self.context),
            middlewares: Arc::new(self.middlewares),
            static_files,
            file_chunk: self.file_chunk,
            upload: Arc::new(self.upload),
            shard_init: self.shard_init,
            scheduler: std::mem::take(&mut self.scheduler),
        }
    }
}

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
    keep_alive: KeepAliveConfig,
    drain: Duration,
    max_connections: Option<usize>,
    shutdown: Shutdown,
    router: Arc<Router>,
    context: Arc<AppContext>,
    middlewares: Arc<Vec<Arc<dyn Middleware>>>,
    static_files: Option<Arc<StaticFiles>>,
    file_chunk: usize,
    upload: Arc<UploadConfig>,
    shard_init: Option<ShardInit>,
    scheduler: kernway_scheduler::Scheduler,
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

    /// Start the server, stopping on Ctrl+C (`SIGINT`) or `SIGTERM`.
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
        self.run_until_shutdown()
    }

    /// Like [`run`](Self::run), but without installing any signal handler —
    /// only [`shutdown_handle`](Self::shutdown_handle) stops it.
    ///
    /// This is what an app that already owns its own signal handling wants, and
    /// what tests want: installing a process-wide handler from a test would
    /// change how the whole test binary responds to Ctrl+C.
    pub fn run_until_shutdown(self) -> io::Result<()> {
        let addr: SocketAddr = self.addr.parse().map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("bad address {}: {e}", self.addr),
            )
        })?;

        let mut config = ShardConfig::new(addr).drain_timeout(self.drain);
        if let Some(shards) = self.shards {
            config = config.shards(shards);
        }
        if let Some(max) = self.max_connections {
            config = config.max_connections(max);
        }

        println!("🚀  Kernway listening on http://{addr}");
        println!("     {} shard(s), press Ctrl+C to stop\n", config.shards);

        let router = Arc::clone(&self.router);
        let context = Arc::clone(&self.context);
        let middlewares = Arc::clone(&self.middlewares);
        let static_files = self.static_files.clone();
        let keep_alive = self.keep_alive;
        let file_chunk = self.file_chunk;
        let upload = Arc::clone(&self.upload);
        let shutdown = self.shutdown.clone();

        let shard_init = self.shard_init.clone();
        // The scheduler runs on shard 0 only: one per process, not one per core.
        let scheduler = Arc::new(std::sync::Mutex::new((!self.scheduler.is_empty()).then(|| self.scheduler.clone())));
        let scheduler_stop = self.shutdown.clone();
        let init = move |index: usize| {
            if index == 0 {
                if let Some(jobs) = scheduler.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take() {
                    rt_core::spawn(jobs.run(scheduler_stop.clone()));
                }
            }
            if let Some(init) = &shard_init {
                init(index);
            }
        };
        let result = rt_net::run_shards_with_init(config, self.shutdown, init, move |stream| {
            let router = Arc::clone(&router);
            let context = Arc::clone(&context);
            let middlewares = Arc::clone(&middlewares);
            let static_files = static_files.clone();
            let upload = Arc::clone(&upload);
            let shutdown = shutdown.clone();
            async move {
                serve_connection(
                    stream,
                    router,
                    context,
                    middlewares,
                    static_files,
                    keep_alive,
                    file_chunk,
                    upload,
                    shutdown,
                )
                .await;
            }
        });

        if result.is_ok() {
            println!("👋  Kernway stopped");
        }
        result
    }
}

/// Serve requests on `stream` until the connection closes.
///
/// Persistent by default for HTTP/1.1 (RFC 9112 §9.3). Two bounds keep a
/// kept-alive connection from being a free resource hold:
///
/// - [`KeepAliveConfig::idle_timeout`] — a client that opens a connection and
///   goes quiet is dropped instead of pinning a task and an fd forever;
/// - [`KeepAliveConfig::max_requests`] — an upper bound per connection, so
///   buffers and any per-connection state are eventually reclaimed.
// A connection handler threads the shared per-server state (router, context,
// middleware, static files, and the four tuning configs) down one call; grouping
// them into a struct would just move the same fields behind one more indirection.
mod connection;
mod panic;
mod static_files;
mod testing;
pub use testing::{TestClient, TestRequest, TestResponse};

use connection::*;
use panic::*;
pub use static_files::serve_file;
use static_files::*;

/// Run the async middleware chain and the matched route ([KEP-0006]), with panic
/// isolation: a handler (or middleware) that panics becomes a `500`, so one bad
/// request cannot take down the connection task or the requests sharing it.
async fn handle(
    request: Request,
    router: &Router,
    context: &AppContext,
    middlewares: &[Arc<dyn Middleware>],
) -> Response {
    // Build and run the whole chain *inside* the wrapped future, so a panic caught
    // by `CatchUnwind` covers not just an `.await` deep in a handler but also the
    // eager work of dispatch itself (scope, terminal, `Next::run`).
    let inner: BoxFuture<'_, Response> = Box::pin(async move {
        // One request scope per request (KEP-0005), over the application context.
        // Middleware may set request-scoped beans on it; the handler resolves them.
        let scope = RequestScope::new(context);
        let terminal = move |req: Request, scope: &RequestScope| run_handler(req, router, scope);
        Next {
            rest: middlewares,
            terminal: &terminal,
        }
        .run(request, &scope)
        .await
    });
    // A custom panic response, if the app registered one (`on_panic`).
    let on_panic = context.get::<PanicHandler>().ok();
    CatchUnwind { inner, on_panic }.await
}

/// Wrap a synchronous test body as an async [`Handler`](crate::router::Handler).
#[cfg(test)]
fn sync_handler(
    f: impl Fn(Request, &RequestScope) -> Response + Send + Sync + 'static,
) -> crate::router::Handler {
    Arc::new(move |req, scope| {
        let resp = f(req, scope);
        Box::pin(async move { resp })
    })
}

/// Block on a future in a sync test.
#[cfg(test)]
fn block_on<F: std::future::Future>(f: F) -> F::Output {
    rt_core::Executor::new().unwrap().block_on(f).unwrap()
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod keep_alive_tests;

#[cfg(test)]
mod static_file_tests;
