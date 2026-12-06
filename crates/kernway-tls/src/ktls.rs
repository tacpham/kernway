//! Kernel TLS for a server session (Linux): rustls runs the handshake, then
//! the record keys go to the kernel and the connection is plain TCP to us —
//! `sendfile` included, with the file's pages encrypted in the kernel and
//! never copied through user space.
//!
//! A session moves when it is clean: every byte read from the socket ends a
//! whole record (the stream follows record framing as rustls reads, see
//! `RecordTracker`), rustls owes the client nothing, and the socket does not
//! do completion I/O. Plaintext rustls already decrypted moves with it, read
//! first. Only a version and cipher [`rt_net::ktls::probe`] found working are
//! handed over, so the keys are given up only where they will be taken. The
//! server moves a session when it is about to send a large file: the
//! kernel's per-record cost loses on small responses and wins on files.
//!
//! After the hand-over, a record that is not application data (the client's
//! `close_notify`, or a TLS 1.3 KeyUpdate) ends the connection, and the
//! number of records sent is bounded below the cipher's confidentiality
//! limit — the kernel tracks neither.

use std::io;
use std::os::fd::AsRawFd;

use rt_net::ktls::{self, Cipher, Keys, Version};
use rt_net::AsyncTcpStream;
use rustls::{CipherSuite, ConnectionTrafficSecrets, ProtocolVersion, ServerConfig};

use crate::stream::ServerTlsStream;

/// The most plaintext one record carries.
const RECORD_PLAINTEXT: u64 = 1 << 14;

static MOVED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Sessions this process has handed to the kernel so far.
pub fn sessions_moved() -> u64 {
    MOVED.load(std::sync::atomic::Ordering::Relaxed)
}

/// Whether sessions accepted with `config` can move to the kernel here: the
/// config allows taking the keys, and the kernel runs at least one cipher.
pub fn available(config: &ServerConfig) -> bool {
    config.enable_secret_extraction && ktls::probe().any()
}

/// The kernel's names for the negotiated version and cipher, if it has them.
fn kernel_suite(version: ProtocolVersion, suite: CipherSuite) -> Option<(Version, Cipher)> {
    let version = match version {
        ProtocolVersion::TLSv1_3 => Version::Tls13,
        ProtocolVersion::TLSv1_2 => Version::Tls12,
        _ => return None,
    };
    let cipher = match suite {
        CipherSuite::TLS13_AES_128_GCM_SHA256
        | CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256
        | CipherSuite::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256 => Cipher::Aes128Gcm,
        CipherSuite::TLS13_AES_256_GCM_SHA384
        | CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384
        | CipherSuite::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384 => Cipher::Aes256Gcm,
        CipherSuite::TLS13_CHACHA20_POLY1305_SHA256
        | CipherSuite::TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256
        | CipherSuite::TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256 => Cipher::Chacha20Poly1305,
        _ => return None,
    };
    Some((version, cipher))
}

/// Records a session may send before it must end: half the AEAD's
/// confidentiality limit (AES-GCM: 2^24.5 records, RFC 8446 §5.5, taken as
/// 2^24); ChaCha20-Poly1305 has none that matters.
fn record_budget(cipher: Cipher) -> u64 {
    match cipher {
        Cipher::Aes128Gcm | Cipher::Aes256Gcm => 1 << 23,
        Cipher::Chacha20Poly1305 => u64::MAX,
    }
}

fn split(secrets: &ConnectionTrafficSecrets) -> Option<(&[u8], &[u8])> {
    match secrets {
        ConnectionTrafficSecrets::Aes128Gcm { key, iv }
        | ConnectionTrafficSecrets::Aes256Gcm { key, iv }
        | ConnectionTrafficSecrets::Chacha20Poly1305 { key, iv } => Some((key.as_ref(), iv.as_ref())),
        _ => None,
    }
}

/// Why a session did not move to the kernel.
pub enum IntoKernel {
    /// Nothing was given up: the session goes on in user space.
    Kept(Box<ServerTlsStream>),
    /// The keys were taken but the kernel refused them; the connection is
    /// lost and must be closed.
    Lost(io::Error),
}

impl ServerTlsStream {
    /// Move the session to the kernel. [`IntoKernel::Kept`] if it cannot go
    /// now (a cipher this kernel lacks, a config that keeps its keys, part of
    /// a record already read, completion I/O on the socket).
    pub fn into_kernel(self) -> Result<KernelTlsStream, IntoKernel> {
        let Some(suite) = self.negotiated() else { return Err(IntoKernel::Kept(Box::new(self))) };
        let Some((version, cipher)) = kernel_suite(suite.0, suite.1) else {
            return Err(IntoKernel::Kept(Box::new(self)));
        };
        if !ktls::probe().has(version, cipher) || !self.clean_for_kernel() {
            return Err(IntoKernel::Kept(Box::new(self)));
        }
        let alpn = self.alpn_protocol().map(<[u8]>::to_vec);
        let (tcp, prefix, secrets) = match self.take_secrets() {
            Ok(v) => v,
            Err(e) => return Err(IntoKernel::Lost(e)),
        };
        let (Some((tx_key, tx_iv)), Some((rx_key, rx_iv))) = (split(&secrets.tx.1), split(&secrets.rx.1)) else {
            return Err(IntoKernel::Lost(io::Error::other("kTLS: an unknown cipher's secrets")));
        };
        let tx = Keys { key: tx_key, iv: tx_iv, seq: secrets.tx.0 };
        let rx = Keys { key: rx_key, iv: rx_iv, seq: secrets.rx.0 };
        ktls::install(&tcp, version, cipher, tx, rx).map_err(IntoKernel::Lost)?;
        MOVED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(KernelTlsStream { tcp, records_left: record_budget(cipher), alpn, closed: false, prefix, prefix_pos: 0 })
    }
}

/// A TLS session the kernel encrypts and decrypts: to us, a TCP socket.
pub struct KernelTlsStream {
    tcp: AsyncTcpStream,
    /// Records that may still be sent, counted pessimistically.
    records_left: u64,
    alpn: Option<Vec<u8>>,
    /// A control record arrived; reads return end of stream from here.
    closed: bool,
    /// Plaintext rustls decrypted before the hand-over, read first.
    prefix: Vec<u8>,
    prefix_pos: usize,
}

impl KernelTlsStream {
    /// The application protocol agreed by ALPN, if any.
    pub fn alpn_protocol(&self) -> Option<&[u8]> {
        self.alpn.as_deref()
    }

    /// The socket under the session.
    pub fn get_ref(&self) -> &AsyncTcpStream {
        &self.tcp
    }

    /// Read decrypted application data; `Ok(0)` at end of stream, which
    /// includes a `close_notify` or any other record that is not data.
    pub async fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.prefix_pos < self.prefix.len() {
            let n = buf.len().min(self.prefix.len() - self.prefix_pos);
            buf[..n].copy_from_slice(&self.prefix[self.prefix_pos..self.prefix_pos + n]);
            self.prefix_pos += n;
            if self.prefix_pos == self.prefix.len() {
                self.prefix = Vec::new();
                self.prefix_pos = 0;
            }
            return Ok(n);
        }
        if self.closed {
            return Ok(0);
        }
        match self.tcp.read(buf).await {
            Err(e) if matches!(ktls::classify(&e), ktls::KtlsRead::ControlRecord) => {
                self.closed = true;
                Ok(0)
            }
            other => other,
        }
    }

    /// Count the records `len` bytes may take, at worst one more than full
    /// records, against the budget.
    fn spend(&mut self, len: usize) -> io::Result<()> {
        let records = (len as u64).div_ceil(RECORD_PLAINTEXT) + 1;
        if records > self.records_left {
            return Err(io::Error::other("kTLS: the session's record budget is spent"));
        }
        self.records_left -= records;
        Ok(())
    }

    /// Write all of `buf`, encrypted by the kernel.
    pub async fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        self.spend(buf.len())?;
        self.tcp.write_all(buf).await
    }

    /// Write a head and a body together.
    pub async fn write_head_body(&mut self, head: &[u8], body: &[u8]) -> io::Result<()> {
        self.spend(head.len() + body.len())?;
        self.tcp.write_head_body(head, body).await
    }

    /// Send up to `len` bytes of `file` from `offset`, encrypted by the
    /// kernel from the page cache.
    pub async fn send_file(&mut self, file: &std::fs::File, offset: u64, len: usize) -> io::Result<usize> {
        self.spend(len)?;
        self.tcp.send_file(file, offset, len).await
    }

    /// Send `close_notify` (best effort) and shut the write side.
    pub fn close_now(&mut self) {
        let _ = ktls::send_alert(&self.tcp, 1, 0);
        let _ = self.tcp.shutdown(std::net::Shutdown::Write);
    }

    /// The socket, for a protocol that takes it over (a WebSocket). `None`
    /// while plaintext carried over from rustls is still unread: the socket
    /// alone would lose it.
    pub fn into_inner(self) -> Option<AsyncTcpStream> {
        (self.prefix_pos == self.prefix.len()).then_some(self.tcp)
    }
}

impl AsRawFd for KernelTlsStream {
    fn as_raw_fd(&self) -> std::os::fd::RawFd {
        self.tcp.as_raw_fd()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_aead_suite_rustls_offers_maps_to_a_kernel_cipher() {
        let provider = rustls::crypto::ring::default_provider();
        for suite in provider.cipher_suites {
            let version = suite.version().version;
            assert!(kernel_suite(version, suite.suite()).is_some(), "{:?}", suite.suite());
        }
    }

    #[test]
    fn the_record_budget_is_spent_pessimistically() {
        let (a, _b) = rt_core::Executor::new()
            .unwrap()
            .block_on(async {
                let listener = rt_net::AsyncTcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
                let addr = listener.local_addr().unwrap();
                let a = AsyncTcpStream::connect(addr).await.unwrap();
                (a, listener)
            })
            .unwrap();
        let mut s = KernelTlsStream { tcp: a, records_left: 5, alpn: None, closed: false, prefix: Vec::new(), prefix_pos: 0 };
        s.spend(1).unwrap(); // 2
        s.spend(16 * 1024 + 1).unwrap(); // 3
        assert!(s.spend(0).is_err(), "nothing left");
    }
}
