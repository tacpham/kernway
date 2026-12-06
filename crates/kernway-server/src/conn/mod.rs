//! Serving a connection: what every connection shares, and the protocols.

pub(crate) mod h1;
#[cfg(feature = "http2")]
pub(crate) mod h2;
pub(crate) mod spool;
#[cfg(target_os = "linux")]
pub(crate) mod spool_pool;
pub(crate) mod transport;

pub(crate) use transport::Transport;



use crate::limits::ServerLimits;
use crate::app::*;

/// What every connection on the server is configured with, shared by all of
/// them (one `Arc`, cloned per connection).
pub(crate) struct ConnConfig {
    pub(crate) keep_alive: KeepAliveConfig,
    pub(crate) file_chunk: usize,
    pub(crate) upload: UploadConfig,
    pub(crate) limits: ServerLimits,
    /// Bytes all spooled bodies hold on disk together, against
    /// [`ServerLimits::max_spool_bytes_total`].
    pub(crate) spool: kernway_core::request::SpoolBudget,
    /// Where each answered request is logged, if anywhere.
    pub(crate) access_log: Option<crate::access_log::AccessLog>,
    /// `X-Release` on every response, when this process knows its release
    /// (KEP-0016).
    pub(crate) release: Option<String>,
    /// Development mode (`KW_DEV`): HTML gets the reload script.
    pub(crate) dev: bool,
    /// HTTP/2's settings, when it is on (KEP-0019).
    #[cfg(feature = "http2")]
    pub(crate) http2: Option<kernway_h2::Config>,
    /// Hand TLS sessions to the kernel after the handshake where it can take
    /// them (KEP-0020, Linux), when a large file is about to be sent:
    /// `server.tls.kernel = true`; off by default for now.
    #[cfg(feature = "tls")]
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub(crate) kernel_tls: bool,
}

impl ConnConfig {
    pub(crate) fn new(keep_alive: KeepAliveConfig, file_chunk: usize, upload: UploadConfig, limits: ServerLimits) -> Self {
        let spool = kernway_core::request::SpoolBudget::new(limits.max_spool_bytes_total);
        Self {
            keep_alive,
            file_chunk,
            upload,
            limits,
            spool,
            access_log: None,
            release: None,
            dev: false,
            #[cfg(feature = "http2")]
            http2: Some(kernway_h2::Config::default()),
            #[cfg(feature = "tls")]
            kernel_tls: false,
        }
    }
}
