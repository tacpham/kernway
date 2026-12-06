//! HTTP/2 (RFC 9113) for Kernway, sans I/O: frames, HPACK (RFC 7541) and the
//! server side of a connection as a state machine — bytes in, events and
//! bytes out. The server drives it from a connection task ([KEP-0019]).
//!
//! [KEP-0019]: https://github.com/kernway/kernway/blob/main/docs/kep/0019-http2.md

#![forbid(unsafe_code)]

pub mod frame;
pub mod hpack;
pub mod server;

pub use frame::Reason;
pub use server::{Config, Connection, ConnectionError, Event, RequestHead, SendError};
