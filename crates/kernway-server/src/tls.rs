//! HTTPS: the server speaking TLS itself, no proxy in front.
//!
//! Turned on by configuration —
//!
//! ```text
//! server.tls.cert = /etc/kernway/fullchain.pem
//! server.tls.key  = /etc/kernway/privkey.pem
//! # optional: require client certificates from this CA (mutual TLS)
//! server.tls.client-ca = /etc/kernway/clients.pem
//! ```
//!
//! — or in code with [`AppBuilder::tls_files`](crate::AppBuilder::tls_files).
//! Either gives TLS 1.2 and 1.3 (rustls's safe defaults, the ring provider),
//! session resumption, and ALPN `http/1.1`. For anything else — certificates
//! chosen by SNI, a certificate reloaded without a restart, other versions or
//! suites — build a [`ServerConfig`](kernway_tls::rustls::ServerConfig) and pass it to
//! [`AppBuilder::tls_config`](crate::AppBuilder::tls_config): the server takes
//! it as it is.
//!
//! The handshake runs on the connection's shard, bounded by
//! [`ServerLimits::head_timeout`](crate::ServerLimits::head_timeout).
//!
//! On Linux, with `server.tls.kernel = true`, the session then moves to the
//! kernel (kernel TLS, KEP-0020) where it can: the kernel encrypts and decrypts the records, and a file goes out
//! by `sendfile`, encrypted from the page cache. That needs the kernel's
//! `tls` module (`modprobe tls`) and a cipher it runs; a session it cannot
//! take stays with rustls, where files and uploads pass through user space.
//! It is off by default: measured, the kernel wins on large files and loses
//! on small requests. A
//! [`ServerConfig`](kernway_tls::rustls::ServerConfig) built by hand moves only if it sets
//! `enable_secret_extraction`.

use std::io;
use std::path::PathBuf;
use std::sync::Arc;

use kernway_config::Config;
pub use kernway_tls::rustls::ServerConfig;

/// The protocols offered by ALPN when the server builds the config.
pub(crate) const ALPN: &[&[u8]] = &[b"http/1.1"];
/// The same with HTTP/2 offered first (KEP-0019): a client that speaks both
/// picks it.
pub(crate) const ALPN_H2: &[&[u8]] = &[b"h2", b"http/1.1"];

/// Where the server's TLS comes from.
#[derive(Clone)]
pub(crate) enum TlsSource {
    /// PEM files, read when the server starts.
    Files { cert: PathBuf, key: PathBuf, client_ca: Option<PathBuf> },
    /// A config built by the application, used as it is.
    Config(Arc<ServerConfig>),
}

impl TlsSource {
    /// `server.tls.cert` + `server.tls.key` (+ `server.tls.client-ca`).
    pub(crate) fn from_config(config: &Config) -> Option<Self> {
        let path = |key: &str| config.get_str(key).map(str::trim).filter(|v| !v.is_empty()).map(PathBuf::from);
        Some(Self::Files { cert: path("server.tls.cert")?, key: path("server.tls.key")?, client_ca: path("server.tls.client-ca") })
    }

    /// The config to accept with; a file that cannot be read or parsed is
    /// an error naming it — the server does not start half-configured.
    /// `http2`: offer `h2` by ALPN (a config built by the application keeps
    /// its own protocol list).
    pub(crate) fn resolve(self, http2: bool) -> io::Result<Arc<ServerConfig>> {
        match self {
            Self::Config(config) => Ok(config),
            Self::Files { cert, key, client_ca } => {
                let read = |p: &PathBuf| std::fs::read(p).map_err(|e| io::Error::new(e.kind(), format!("TLS file {}: {e}", p.display())));
                let (cert_pem, key_pem) = (read(&cert)?, read(&key)?);
                let ca_pem = client_ca.as_ref().map(read).transpose()?;
                let identity = kernway_tls::ServerIdentity { cert_pem: &cert_pem, key_pem: &key_pem, client_ca_pem: ca_pem.as_deref() };
                kernway_tls::server_config(identity, if http2 { ALPN_H2 } else { ALPN })
                    .map_err(|e| io::Error::new(e.kind(), format!("TLS {} / {}: {e}", cert.display(), key.display())))
            }
        }
    }
}
