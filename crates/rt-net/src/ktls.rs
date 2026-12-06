//! Kernel TLS (Linux): hand an established TLS session's record keys to the
//! kernel, which then encrypts what is written to the socket and decrypts what
//! is read from it. The socket is used as plain TCP afterwards, `sendfile`
//! included: file pages are encrypted in the kernel and never copied through
//! user space.
//!
//! This module only installs keys; the handshake that produced them is the TLS
//! library's (`kernway-tls`). [`probe`] finds which versions and ciphers this
//! kernel serves, by a round trip through a loopback pair, so a server decides
//! before a handshake whether to hand a session over at all.
//!
//! What the kernel does not do for us, the caller must:
//! - A record that is not application data (an alert, a TLS 1.3 KeyUpdate)
//!   fails a plain `read` with `EIO`; the stream treats that as the end of
//!   the connection (see [`KtlsRead`]).
//! - The AEAD's confidentiality limit is not tracked by the kernel; the caller
//!   counts records and ends the connection well before it.

use std::io;
use std::os::fd::{AsRawFd, RawFd};
use std::sync::OnceLock;

/// `SOL_TLS` (linux/socket.h).
const SOL_TLS: libc::c_int = 282;
/// `TCP_ULP` (linux/tcp.h).
const TCP_ULP: libc::c_int = 31;
/// `TLS_TX` / `TLS_RX` (linux/tls.h).
const TLS_TX: libc::c_int = 1;
const TLS_RX: libc::c_int = 2;
/// `TLS_SET_RECORD_TYPE` (linux/tls.h): the cmsg type that sends a record of
/// another content type (an alert).
const TLS_SET_RECORD_TYPE: libc::c_int = 1;

/// A TLS protocol version the kernel can take over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Version {
    /// TLS 1.2.
    Tls12,
    /// TLS 1.3.
    Tls13,
}

impl Version {
    fn wire(self) -> u16 {
        match self {
            Self::Tls12 => 0x0303,
            Self::Tls13 => 0x0304,
        }
    }
}

/// An AEAD the kernel can run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cipher {
    /// AES-128-GCM.
    Aes128Gcm,
    /// AES-256-GCM.
    Aes256Gcm,
    /// ChaCha20-Poly1305.
    Chacha20Poly1305,
}

impl Cipher {
    /// `TLS_CIPHER_*` (linux/tls.h).
    fn id(self) -> u16 {
        match self {
            Self::Aes128Gcm => 51,
            Self::Aes256Gcm => 52,
            Self::Chacha20Poly1305 => 54,
        }
    }

    fn key_len(self) -> usize {
        match self {
            Self::Aes128Gcm => 16,
            Self::Aes256Gcm | Self::Chacha20Poly1305 => 32,
        }
    }
}

/// One direction's record keys: the AEAD key, the 12-byte IV (for AES-GCM
/// under TLS 1.2, the 4-byte salt and the 8-byte explicit nonce), and the
/// sequence number of the next record.
#[derive(Clone, Copy)]
pub struct Keys<'a> {
    /// The AEAD key.
    pub key: &'a [u8],
    /// The 12-byte IV.
    pub iv: &'a [u8],
    /// The next record's sequence number.
    pub seq: u64,
}

impl std::fmt::Debug for Keys<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never the key material.
        f.debug_struct("Keys").field("seq", &self.seq).finish_non_exhaustive()
    }
}

/// The `tls12_crypto_info_*` struct for `setsockopt(SOL_TLS, TLS_TX/RX)`:
/// `{ u16 version; u16 cipher; iv; key; salt; rec_seq }` for AES-GCM, and
/// `{ …; iv[12]; key[32]; rec_seq }` for ChaCha20 (no salt). Every field is
/// a byte array after the two u16s, so the struct has no padding.
fn crypto_info(version: Version, cipher: Cipher, keys: Keys<'_>) -> io::Result<Vec<u8>> {
    if keys.key.len() != cipher.key_len() || keys.iv.len() != 12 {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "kTLS: key or IV of the wrong length"));
    }
    let mut info = Vec::with_capacity(56);
    info.extend_from_slice(&version.wire().to_ne_bytes());
    info.extend_from_slice(&cipher.id().to_ne_bytes());
    match cipher {
        Cipher::Aes128Gcm | Cipher::Aes256Gcm => {
            info.extend_from_slice(&keys.iv[4..]); // iv[8]
            info.extend_from_slice(keys.key);
            info.extend_from_slice(&keys.iv[..4]); // salt[4]
        }
        Cipher::Chacha20Poly1305 => {
            info.extend_from_slice(keys.iv); // iv[12]
            info.extend_from_slice(keys.key);
        }
    }
    info.extend_from_slice(&keys.seq.to_be_bytes()); // rec_seq[8]
    Ok(info)
}

fn setsockopt(fd: RawFd, level: libc::c_int, name: libc::c_int, value: &[u8]) -> io::Result<()> {
    let len = libc::socklen_t::try_from(value.len()).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
    // SAFETY: `value` is a live byte slice of `len` bytes; the kernel copies
    // it and keeps no pointer to it.
    let rc = unsafe { libc::setsockopt(fd, level, name, value.as_ptr().cast(), len) };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// Install the session's keys on a connected TCP socket: from here the kernel
/// encrypts writes with `tx` and decrypts reads with `rx`. On an error the
/// socket may be half set up: the caller must close it, not fall back to
/// user-space TLS on it (the TLS library's state was already given up).
pub fn install(socket: &impl AsRawFd, version: Version, cipher: Cipher, tx: Keys<'_>, rx: Keys<'_>) -> io::Result<()> {
    let fd = socket.as_raw_fd();
    let tx = crypto_info(version, cipher, tx)?;
    let rx = crypto_info(version, cipher, rx)?;
    setsockopt(fd, libc::IPPROTO_TCP, TCP_ULP, b"tls")?;
    setsockopt(fd, SOL_TLS, TLS_TX, &tx)?;
    setsockopt(fd, SOL_TLS, TLS_RX, &rx)
}

/// Send a TLS alert record (`level`, `description`) on a kTLS socket: a
/// `close_notify` is `(1, 0)`. Best effort and non-blocking: a full send
/// buffer drops it, as a closing connection may.
pub fn send_alert(socket: &impl AsRawFd, level: u8, description: u8) -> io::Result<()> {
    let mut payload = [level, description];
    let mut iov = libc::iovec { iov_base: payload.as_mut_ptr().cast(), iov_len: payload.len() };
    // SAFETY: CMSG_SPACE is a pure size computation.
    let space = unsafe { libc::CMSG_SPACE(1) } as usize;
    let mut control = vec![0u8; space];
    // SAFETY: zeroed msghdr is a valid empty header; the pointers set below
    // point at `iov` and `control`, which outlive the sendmsg call.
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control.as_mut_ptr().cast();
    msg.msg_controllen = space as _;
    // SAFETY: `msg` has a control buffer of CMSG_SPACE(1) bytes, so the first
    // header fits and CMSG_DATA has one byte behind it.
    unsafe {
        let cmsg = libc::CMSG_FIRSTHDR(&msg);
        (*cmsg).cmsg_level = SOL_TLS;
        (*cmsg).cmsg_type = TLS_SET_RECORD_TYPE;
        (*cmsg).cmsg_len = libc::CMSG_LEN(1) as _;
        *libc::CMSG_DATA(cmsg) = 21; // alert
    }
    // SAFETY: `msg` is fully initialised and its buffers are live.
    let rc = unsafe { libc::sendmsg(socket.as_raw_fd(), &msg, libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL) };
    if rc < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

/// What a read error on a kTLS socket means.
pub enum KtlsRead {
    /// A record that is not application data arrived (`EIO` from a plain
    /// read): an alert such as `close_notify`, or a TLS 1.3 handshake message
    /// such as KeyUpdate. The connection cannot go on; end it as at EOF.
    ControlRecord,
    /// Any other error.
    Other,
}

/// Classify a read error from a kTLS socket.
pub fn classify(e: &io::Error) -> KtlsRead {
    if e.raw_os_error() == Some(libc::EIO) {
        KtlsRead::ControlRecord
    } else {
        KtlsRead::Other
    }
}

/// Which versions and ciphers this kernel runs, each found by a round trip:
/// keys installed on both ends of a loopback pair, a record written on one and
/// read back, decrypted, on the other.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Support {
    tls12: [bool; 3],
    tls13: [bool; 3],
}

impl Support {
    const CIPHERS: [Cipher; 3] = [Cipher::Aes128Gcm, Cipher::Aes256Gcm, Cipher::Chacha20Poly1305];

    /// Whether `version` with `cipher` works here.
    pub fn has(&self, version: Version, cipher: Cipher) -> bool {
        let i = Self::CIPHERS.iter().position(|c| *c == cipher).unwrap_or(0);
        match version {
            Version::Tls12 => self.tls12[i],
            Version::Tls13 => self.tls13[i],
        }
    }

    /// Whether anything works here.
    pub fn any(&self) -> bool {
        self.tls12.iter().chain(&self.tls13).any(|b| *b)
    }
}

/// What this kernel supports, probed once per process.
pub fn probe() -> Support {
    static SUPPORT: OnceLock<Support> = OnceLock::new();
    *SUPPORT.get_or_init(|| {
        let mut s = Support::default();
        for (i, cipher) in Support::CIPHERS.into_iter().enumerate() {
            s.tls12[i] = round_trip(Version::Tls12, cipher).is_ok();
            s.tls13[i] = round_trip(Version::Tls13, cipher).is_ok();
        }
        s
    })
}

/// One probe: install keys on a blocking loopback pair, send one record each
/// way, and check both arrive intact.
pub(crate) fn round_trip(version: Version, cipher: Cipher) -> io::Result<()> {
    use std::io::{Read, Write};
    use std::time::Duration;
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let mut a = std::net::TcpStream::connect(listener.local_addr()?)?;
    let (mut b, _) = listener.accept()?;
    for s in [&a, &b] {
        s.set_read_timeout(Some(Duration::from_secs(2)))?;
    }
    let (k1, k2) = ([0x11u8; 32], [0x22u8; 32]);
    let (iv1, iv2) = ([0x33u8; 12], [0x44u8; 12]);
    let n = cipher.key_len();
    let one = Keys { key: &k1[..n], iv: &iv1, seq: 7 };
    let two = Keys { key: &k2[..n], iv: &iv2, seq: 0 };
    install(&a, version, cipher, one, two)?;
    install(&b, version, cipher, two, one)?;
    let mut got = [0u8; 5];
    a.write_all(b"probe")?;
    b.read_exact(&mut got)?;
    if &got != b"probe" {
        return Err(io::Error::other("kTLS probe: the record did not survive"));
    }
    b.write_all(b"reply")?;
    a.read_exact(&mut got)?;
    if &got != b"reply" {
        return Err(io::Error::other("kTLS probe: the record did not survive"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_crypto_info_matches_the_kernel_layout() {
        let key = [1u8; 16];
        let iv: Vec<u8> = (0..12).collect();
        let info = crypto_info(Version::Tls13, Cipher::Aes128Gcm, Keys { key: &key, iv: &iv, seq: 0x0102 }).unwrap();
        assert_eq!(info.len(), 40, "sizeof(struct tls12_crypto_info_aes_gcm_128)");
        assert_eq!(&info[..2], &0x0304u16.to_ne_bytes());
        assert_eq!(&info[2..4], &51u16.to_ne_bytes());
        assert_eq!(&info[4..12], &iv[4..], "iv: the explicit part");
        assert_eq!(&info[12..28], &key);
        assert_eq!(&info[28..32], &iv[..4], "salt: the implicit part");
        assert_eq!(&info[32..], &[0, 0, 0, 0, 0, 0, 1, 2], "rec_seq, big-endian");
        let long = [1u8; 32];
        assert_eq!(crypto_info(Version::Tls12, Cipher::Aes256Gcm, Keys { key: &long, iv: &iv, seq: 0 }).unwrap().len(), 56);
        assert_eq!(crypto_info(Version::Tls13, Cipher::Chacha20Poly1305, Keys { key: &long, iv: &iv, seq: 0 }).unwrap().len(), 56);
        assert!(crypto_info(Version::Tls13, Cipher::Aes128Gcm, Keys { key: &long, iv: &iv, seq: 0 }).is_err());
    }

    #[test]
    fn the_probe_round_trips_where_the_kernel_has_tls() {
        // Some kernels (containers without the `tls` module) have none: then
        // the probe says so and nothing is installed anywhere.
        let s = probe();
        eprintln!("kTLS support: {s:?}");
        if std::env::var_os("KW_EXPECT_KTLS").is_some() {
            assert!(s.any(), "the tls module is loaded, yet no cipher round-trips");
        }
        if s.any() {
            assert!(s.has(Version::Tls13, Cipher::Aes128Gcm) || s.has(Version::Tls12, Cipher::Aes128Gcm));
        }
    }
}
