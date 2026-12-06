//! Kernel TLS for a server session (Linux): rustls runs the handshake, then
//! the record keys go to the kernel and the connection is plain TCP to us —
//! `sendfile` included, with the file's pages encrypted in the kernel and
//! never copied through user space.
//!
//! The order matters, and each step is what keeps it safe:
//! 1. [`ServerTlsStream::accept_for_kernel`] runs the handshake reading the
//!    socket one record at a time, so no byte the client sent after its
//!    `Finished` is taken out of the kernel: a request pipelined behind the
//!    handshake is still in the socket, for the kernel to decrypt.
//! 2. Everything rustls owes the client (its `Finished`, session tickets) is
//!    written before the keys are taken; rustls refuses otherwise.
//! 3. [`ServerTlsStream::into_kernel`] hands over only a version and cipher
//!    [`rt_net::ktls::probe`] found working on this kernel, so the keys are
//!    given up only where they will be taken.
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

/// The largest TLS record on the wire: 2^14 plaintext + 256 of expansion.
const MAX_RECORD: usize = (1 << 14) + 256;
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
    /// [`accept`](Self::accept), reading the handshake one record at a time
    /// so that nothing after the client's `Finished` leaves the socket — the
    /// condition for [`into_kernel`](Self::into_kernel). A few more reads per
    /// handshake than `accept`.
    pub async fn accept_for_kernel(tcp: AsyncTcpStream, config: std::sync::Arc<ServerConfig>) -> io::Result<Self> {
        let mut stream = Self::new_server(tcp, config)?;
        let mut record = Vec::with_capacity(MAX_RECORD);
        while stream.is_handshaking() {
            stream.flush_records().await?;
            if !stream.is_handshaking() {
                break;
            }
            read_record(stream.socket_mut(), &mut record).await?;
            stream.feed_record(&record)?;
        }
        stream.flush_records().await?;
        Ok(stream)
    }

    /// Move the session to the kernel. [`IntoKernel::Kept`] if it cannot go
    /// (a cipher this kernel lacks, a config that keeps its keys, bytes
    /// already read past the handshake, completion I/O on the socket).
    pub fn into_kernel(self) -> Result<KernelTlsStream, IntoKernel> {
        let Some(suite) = self.negotiated() else { return Err(IntoKernel::Kept(Box::new(self))) };
        let Some((version, cipher)) = kernel_suite(suite.0, suite.1) else {
            return Err(IntoKernel::Kept(Box::new(self)));
        };
        if !ktls::probe().has(version, cipher) || !self.clean_for_kernel() {
            return Err(IntoKernel::Kept(Box::new(self)));
        }
        let alpn = self.alpn_protocol().map(<[u8]>::to_vec);
        let (tcp, secrets) = match self.take_secrets() {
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
        Ok(KernelTlsStream { tcp, records_left: record_budget(cipher), alpn, closed: false })
    }
}

/// Read exactly one TLS record (header and body) from `tcp` into `out`.
async fn read_record(tcp: &mut AsyncTcpStream, out: &mut Vec<u8>) -> io::Result<()> {
    out.clear();
    out.resize(5, 0);
    read_exact(tcp, &mut out[..5]).await?;
    let len = usize::from(u16::from_be_bytes([out[3], out[4]]));
    if len > MAX_RECORD {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "TLS record too large"));
    }
    out.resize(5 + len, 0);
    read_exact(tcp, &mut out[5..]).await
}

async fn read_exact(tcp: &mut AsyncTcpStream, mut buf: &mut [u8]) -> io::Result<()> {
    while !buf.is_empty() {
        match tcp.read(buf).await? {
            0 => return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "peer closed during TLS handshake")),
            n => buf = &mut buf[n..],
        }
    }
    Ok(())
}

/// A TLS session the kernel encrypts and decrypts: to us, a TCP socket.
pub struct KernelTlsStream {
    tcp: AsyncTcpStream,
    /// Records that may still be sent, counted pessimistically.
    records_left: u64,
    alpn: Option<Vec<u8>>,
    /// A control record arrived; reads return end of stream from here.
    closed: bool,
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

    /// The socket, for a protocol that takes it over (a WebSocket).
    pub fn into_inner(self) -> AsyncTcpStream {
        self.tcp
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
        let mut s = KernelTlsStream { tcp: a, records_left: 5, alpn: None, closed: false };
        s.spend(1).unwrap(); // 2
        s.spend(16 * 1024 + 1).unwrap(); // 3
        assert!(s.spend(0).is_err(), "nothing left");
    }
}
