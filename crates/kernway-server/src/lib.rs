//! # kernway-server
//!
//! The piece that turns a pile of components into a running HTTP server:
//! address binding, routing, middleware, and the shard/drain lifecycle.
//!
//! ## The flow
//!
//! ```text
//!   AppBuilder                    KernwayApp::run
//!   ──────────                    ───────────────
//!   .route(...)   ──┐             bind + N shards (one per core, via rt-net)
//!   .middleware() ──┤                        │
//!   .register(...)──┤  build()               ▼  per connection, per shard
//!   .shards(n)    ──┘   ───►  App    parse (kernway-http) ─► Router::find
//!                                                                │
//!                                     middleware chain ◄─────────┘
//!                                            │
//!                                            ▼
//!                                        handler ─► Response ─► write
//! ```
//!
//! A shard owns its connections start to finish — no task ever moves between
//! cores, so nothing on this path needs a lock.
//!
//! ## Routing
//!
//! [`Router`] splits routes in two at registration time. A pattern with no
//! placeholder can only ever match one path, so it goes into a hash map and
//! costs one lookup. Only patterns containing `{...}` are walked segment by
//! segment. Static routes therefore do not get slower as the app grows — see
//! `benches/` for the numbers that motivated the split.
//!
//! ## Shutdown
//!
//! `run` consumes the app, so a shutdown trigger has to be taken *before* it.
//! Firing one stops accepts, lets in-flight requests finish within the drain
//! timeout, then force-closes whatever is left.

#![forbid(unsafe_code)]

/// The access log: one line per answered request (`AppBuilder::access_log`).
pub mod access_log;
pub mod app;
mod conn;
mod dispatch;
mod static_serve;
/// Per-shard free-list of connection I/O buffers (internal).
mod bufpool;
/// JWT bearer authentication middleware (`BearerAuth`, feature = `jwt`).
#[cfg(feature = "jwt")]
pub mod auth;
/// Config-driven backend selection (memory / file / redis) for the security stores.
pub mod backends;
/// Dynamic response compression middleware (feature = `compression`).
#[cfg(feature = "compression")]
pub mod compression;

/// HTTPS without a proxy (feature = `tls`).
#[cfg(feature = "tls")]
pub mod tls;
/// Prometheus metrics: `AppBuilder::metrics(path)` (feature = `metrics`).
#[cfg(feature = "metrics")]
pub mod metrics;
/// CORS — cross-origin resource sharing middleware (Spring's `cors()`).
pub mod cors;
// Request deadlines: RequestTimeout + Deadline (KEP-0011).
pub mod deadline;
/// Cross-origin isolation (COOP/COEP/CORP) for `SharedArrayBuffer` / threaded wasm.
pub mod cross_origin;
/// CSRF protection for every state-changing request.
pub mod csrf;
/// Typed argument extraction for `#[controller]` methods.
pub mod extract;
/// Per-client bounds on time and resources (`server.limits.*`).
pub mod limits;
// Liveness / readiness endpoints.
pub mod health;
pub mod idempotency;
/// Synchronous middleware chain and the built-in layers.
pub mod middleware;
/// `Multipart` — a `multipart/form-data` request body (RFC 7578).
pub mod multipart;
// Per-core load shedding: ConcurrencyLimit.
pub mod overload;
/// Rate limiting — a per-client token bucket returning `429`.
pub mod rate_limit;
pub mod dev;
pub mod release;
pub mod router;
/// Web security — central, path-based access rules (Spring's `HttpSecurity`).
pub mod security;
// Documented by its own `//!` (a `///` here would make rustdoc resolve that
// page's links from this module, where `TestClient` is not in scope).
pub mod testing;
/// Visitor tracking + ban middleware (`VisitorTracking`, `BanFilter`).
pub mod tracking;
// W3C Trace Context: Tracing + TraceContext.
pub mod trace;
/// `UploadFile` — a large request body streamed to a temp file.
pub mod upload;

pub use app::{AppBuilder, Controller, KeepAliveConfig, KernwayApp};
pub use limits::ServerLimits;
/// The I/O driver choice for [`AppBuilder::io_backend`] (KEP-0014).
pub use rt_core::IoBackend;
pub use access_log::{AccessFormat, AccessLog};
pub use middleware::{Middleware, Next};
pub use router::Router;
// The async handler/middleware future type (KEP-0006).
pub use kernway_core::layer::BoxFuture;
// The per-request DI scope handlers receive (KEP-0005), re-exported so a handler
// signature `|req, scope| …` needs only kernway-server in scope.
pub use di_core::RequestScope;
// Re-exported so `#[controller]`/`#[route]`-generated code references only
// `::kernway_server::…` — a controller crate needs just this one dependency.
pub use kernway_core::error::StatusCode;
pub use kernway_core::request::Request;
pub use kernway_core::response::Response;
// The role check `#[require_role]` compiles to (reads the SecurityContext the auth
// middleware put in the scope, KEP-0005) and the 401/403 responses.
pub use app::{forbidden, role_allowed, scheduled_cron, unauthorized};

#[doc(inline)]
pub use static_serve::serve_file;
// Central, path-based access rules (Spring's HttpSecurity), and the SecurityHeaders
// middleware (kernway-server implements `Middleware` for it — see security.rs).
#[cfg(feature = "compression")]
pub use compression::Compression;
pub use cors::Cors;
pub use deadline::{Deadline, RequestTimeout};
pub use overload::ConcurrencyLimit;
pub use trace::{TraceContext, Tracing};
// Scheduled jobs (KEP-0012).
pub use kernway_scheduler::{Cron, CronSchedule, JobLock, MemoryJobLock, Scheduler, Zone};
// Application events (KEP-0013).
pub use kernway_events::{EventBus, EventError, PendingEvents};
pub use cross_origin::{Corp, CrossOriginIsolation};
pub use csrf::CsrfProtection;
pub use kernway_security::SecurityHeaders;
pub use rate_limit::RateLimit;
pub use idempotency::{Idempotency, MemoryIdempotencyStore};
pub use security::{Access, HttpSecurity, SecurityLayer};
// Typed argument extraction + the extractors, re-exported so `#[controller]` method
// params (`id: Path<u64>`, `body: Validated<T>`) reference only `::kernway_server::`.
pub use app::UploadConfig;
pub use extract::Extract;
pub use kernway_web::{json, Json, Path, ProblemDetail, Query, Validated};
pub use multipart::{Multipart, Part};
#[cfg(feature = "fuzzing")]
#[doc(hidden)]
pub use multipart::fuzz_splitter_against_parser;
pub use upload::UploadFile;
// Visitor tracking + ban middleware and its types.
pub use kernway_security::{BanList, Bans, RequestMeta};
pub use tracking::{BanFilter, VisitorTracking};
// Config-driven backend selection.
pub use backends::{session_store_from_config, BackendError, BanBackend};
// JWT authentication — header or cookie, roles + authorities (feature = `jwt`).
#[cfg(feature = "jwt")]
pub use auth::{BearerAuth, JwtAuth, TokenSource};
#[cfg(feature = "jwt")]
pub use kernway_security::{Claims, Jwt, JwtError, Validation};
// Live activity — the "who's on the site and where" middleware + store (feature =
// `presence`, forwarded to kernway-security).
#[cfg(feature = "presence")]
pub use kernway_security::{ActiveVisitor, Activity, InMemoryActivity};
#[cfg(feature = "presence")]
pub use tracking::ActivityTracking;
