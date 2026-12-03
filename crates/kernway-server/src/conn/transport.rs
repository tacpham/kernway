//! What a connection protocol needs from the byte stream under it.
//!
//! The HTTP/1 loop is written against [`Transport`], not a TCP socket, so the
//! same code serves a real connection and the in-memory one the
//! [`TestClient`](crate::testing::TestClient) uses: a test sees exactly the
//! bytes a client would.

use std::io;
use std::net::SocketAddr;

use kernway_core::layer::BoxFuture;
use kernway_core::response::{UpgradedRead, UpgradedWrite};
use rt_net::AsyncTcpStream;

/// A duplex byte stream an HTTP connection runs over.
pub(crate) trait Transport: Sized {
    /// Read into `buf`; `Ok(0)` is end of stream.
    async fn read(&mut self, buf: &mut [u8]) -> io::Result<usize>;
    /// Write all of `buf`.
    async fn write_all(&mut self, buf: &[u8]) -> io::Result<()>;
    /// Write a head and a body together (one syscall where the transport can).
    async fn write_head_body(&mut self, head: &[u8], body: &[u8]) -> io::Result<()>;
    /// Signal end of stream to the peer; reading may continue.
    fn shutdown_write(&mut self);
    /// The client's address, if there is one.
    fn peer_addr(&self) -> Option<SocketAddr>;
    /// Hand the stream to another protocol (a WebSocket after `101`). `None`
    /// if this transport cannot be upgraded; the connection then just ends.
    fn upgrade(self) -> Option<(Box<dyn UpgradedRead>, Box<dyn UpgradedWrite>)>;
}

impl Transport for AsyncTcpStream {
    async fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        AsyncTcpStream::read(self, buf).await
    }

    async fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        AsyncTcpStream::write_all(self, buf).await
    }

    async fn write_head_body(&mut self, head: &[u8], body: &[u8]) -> io::Result<()> {
        AsyncTcpStream::write_head_body(self, head, body).await
    }

    fn shutdown_write(&mut self) {
        let _ = self.shutdown(std::net::Shutdown::Write);
    }

    fn peer_addr(&self) -> Option<SocketAddr> {
        AsyncTcpStream::peer_addr(self).ok()
    }

    fn upgrade(self) -> Option<(Box<dyn UpgradedRead>, Box<dyn UpgradedWrite>)> {
        // The socket's connection count travels with its halves.
        let (reader, writer) = self.into_split();
        Some((Box::new(UpgradeReader(reader)), Box::new(UpgradeWriter(writer))))
    }
}

/// The read half of an upgraded connection, as `kernway-core` sees it.
struct UpgradeReader(rt_net::stream::TcpReadHalf);

impl UpgradedRead for UpgradeReader {
    fn read<'a>(&'a mut self, buf: &'a mut [u8]) -> BoxFuture<'a, io::Result<usize>> {
        Box::pin(self.0.read(buf))
    }
}

/// The write half of an upgraded connection, as `kernway-core` sees it.
struct UpgradeWriter(rt_net::stream::TcpWriteHalf);

impl UpgradedWrite for UpgradeWriter {
    fn write_all<'a>(&'a mut self, buf: &'a [u8]) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(self.0.write_all(buf))
    }

    fn write_all_vectored<'a>(&'a mut self, bufs: &'a [&'a [u8]]) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(self.0.write_all_vectored(bufs))
    }

    fn shutdown(&mut self) {
        let _ = self.0.shutdown(std::net::Shutdown::Write);
    }
}
