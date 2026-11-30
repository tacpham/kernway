//! # kernway-codec
//!
//! The byte-level primitives every Kernway crate shares, written once:
//!
//! - [`base64`] — standard and URL-safe (RFC 4648 §4 / §5), padded or not,
//!   lenient or strict decoding;
//! - [`hex`] — lower / upper case encoding and decoding;
//! - [`percent`] — URL percent-decoding (paths and form bodies);
//! - [`digest`] (feature `digest`) — SHA-1 / SHA-256 / SHA-384 / SHA-512,
//!   HMAC, PBKDF2 and constant-time comparison, all on *ring*: the one
//!   implementation in the workspace, never hand-rolled;
//! - [`aes`] (feature `aes`) — the AES block modes *ring* lacks: CBC with
//!   PKCS #7 padding and the RFC 3394 key wrap.
//!
//! A leaf crate: no runtime, no sockets — a crate that only needs to encode
//! or hash takes this, not `kernway-wire`.

#![forbid(unsafe_code)]

#[cfg(feature = "aes")]
pub mod aes;
pub mod base64;
#[cfg(feature = "digest")]
pub mod digest;
pub mod hex;
pub mod percent;
