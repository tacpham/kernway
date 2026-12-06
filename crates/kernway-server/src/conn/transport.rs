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
    /// Send up to `len` bytes of `file` from `offset` without copying them
    /// through user space, if this transport can. `Ok(None)`: it cannot (TLS,
    /// the in-memory test transport, a platform without `sendfile`) — send
    /// from a buffer instead.
    async fn send_file(&mut self, file: &std::fs::File, offset: u64, len: usize) -> io::Result<Option<usize>> {
        let _ = (file, offset, len);
        Ok(None)
    }
    /// Move up to `len` body bytes into `pipe` without copying them through
    /// user space, if this transport can (plain TCP on Linux). `Ok(None)`:
    /// it cannot — read into a buffer instead.
    #[cfg(target_os = "linux")]
    async fn splice_into(&mut self, pipe: &rt_core::fs::SplicePipe, len: usize) -> io::Result<Option<rt_core::fs::SpliceStep>> {
        let _ = (pipe, len);
        Ok(None)
    }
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

    async fn send_file(&mut self, file: &std::fs::File, offset: u64, len: usize) -> io::Result<Option<usize>> {
        match AsyncTcpStream::send_file(self, file, offset, len).await {
            Err(e) if e.kind() == io::ErrorKind::Unsupported => Ok(None),
            other => other.map(Some),
        }
    }

    #[cfg(target_os = "linux")]
    async fn splice_into(&mut self, pipe: &rt_core::fs::SplicePipe, len: usize) -> io::Result<Option<rt_core::fs::SpliceStep>> {
        AsyncTcpStream::splice_into(self, pipe, len).await.map(Some)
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

#[cfg(feature = "tls")]
mod tls {
    use super::{BoxFuture, SocketAddr, Transport, UpgradedRead, UpgradedWrite};
    use kernway_tls::rustls::ServerConnection;
    use kernway_tls::{ServerTlsStream, TlsReadHalf, TlsWriteHalf};
    use std::io;

    /// HTTP over TLS. No `sendfile` or `splice`: the bytes must pass through
    /// user space to be encrypted, so files and uploads take the buffered path.
    impl Transport for ServerTlsStream {
        async fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            ServerTlsStream::read(self, buf).await
        }

        async fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
            ServerTlsStream::write_all(self, buf).await
        }

        async fn write_head_body(&mut self, head: &[u8], body: &[u8]) -> io::Result<()> {
            // One set of records, one socket write.
            self.write_all_vectored(&[head, body]).await
        }

        fn shutdown_write(&mut self) {
            self.close_now();
        }

        fn peer_addr(&self) -> Option<SocketAddr> {
            self.get_ref().peer_addr().ok()
        }

        fn upgrade(self) -> Option<(Box<dyn UpgradedRead>, Box<dyn UpgradedWrite>)> {
            let (read, write) = self.into_split();
            Some((Box::new(TlsUpgradeReader(read)), Box::new(TlsUpgradeWriter(write))))
        }
    }

    struct TlsUpgradeReader(TlsReadHalf<ServerConnection>);

    impl UpgradedRead for TlsUpgradeReader {
        fn read<'a>(&'a mut self, buf: &'a mut [u8]) -> BoxFuture<'a, io::Result<usize>> {
            Box::pin(self.0.read(buf))
        }
    }

    struct TlsUpgradeWriter(TlsWriteHalf<ServerConnection>);

    impl UpgradedWrite for TlsUpgradeWriter {
        fn write_all<'a>(&'a mut self, buf: &'a [u8]) -> BoxFuture<'a, io::Result<()>> {
            Box::pin(self.0.write_all(buf))
        }

        fn write_all_vectored<'a>(&'a mut self, bufs: &'a [&'a [u8]]) -> BoxFuture<'a, io::Result<()>> {
            Box::pin(self.0.write_all_vectored(bufs))
        }

        fn shutdown(&mut self) {
            let _ = self.0.shutdown();
        }
    }
}

/// HTTP over TLS that moves to kernel TLS (KEP-0020) when it is about to
/// send a large file: rustls carries requests and small responses, where
/// the kernel's per-record cost loses; the kernel carries the file, by
/// `sendfile` from the page cache, and the rest of the connection.
#[cfg(all(feature = "tls", target_os = "linux"))]
pub(crate) use kernel_tls::AdaptiveTls;

#[cfg(all(feature = "tls", target_os = "linux"))]
mod kernel_tls {
    use super::{SocketAddr, Transport, UpgradedRead, UpgradedWrite};
    use kernway_tls::ktls::{IntoKernel, KernelTlsStream};
    use kernway_tls::ServerTlsStream;
    use std::io;

    /// The smallest file range worth moving the session for: below it the
    /// kernel's per-record cost outweighs the copies it saves.
    const KERNEL_FROM: usize = 64 * 1024;

    pub(crate) struct AdaptiveTls(Session);

    enum Session {
        User(Box<ServerTlsStream>),
        Kernel(KernelTlsStream),
        /// The keys were taken and the kernel refused them: nothing more
        /// may be sent or read.
        Lost,
    }

    fn lost() -> io::Error {
        io::Error::new(io::ErrorKind::BrokenPipe, "the TLS session was lost moving to the kernel")
    }

    impl AdaptiveTls {
        pub(crate) fn new(stream: ServerTlsStream) -> Self {
            Self(Session::User(Box::new(stream)))
        }

        /// Move to the kernel if the session is clean now; stay otherwise.
        fn try_move(&mut self) -> io::Result<()> {
            let Session::User(user) = std::mem::replace(&mut self.0, Session::Lost) else { return Ok(()) };
            match user.into_kernel() {
                Ok(kernel) => {
                    kernway_log::warn!(target: "kernway_server", "kTLS diag: moved");
                    self.0 = Session::Kernel(kernel);
                    Ok(())
                }
                Err(IntoKernel::Kept(user)) => {
                    kernway_log::warn!(target: "kernway_server", "kTLS diag: kept");
                    self.0 = Session::User(user);
                    Ok(())
                }
                Err(IntoKernel::Lost(e)) => {
                    kernway_log::warn!(target: "kernway_server", "kernel TLS refused a session (closed): {e}");
                    Err(lost())
                }
            }
        }
    }

    impl Transport for AdaptiveTls {
        async fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            match &mut self.0 {
                Session::User(s) => s.read(buf).await,
                Session::Kernel(s) => {
                    let r = s.read(buf).await;
                    if !matches!(r, Ok(n) if n > 0) {
                        kernway_log::warn!(target: "kernway_server", "kTLS diag: kernel read {r:?}");
                    }
                    r
                }
                Session::Lost => Err(lost()),
            }
        }

        async fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
            match &mut self.0 {
                Session::User(s) => s.write_all(buf).await,
                Session::Kernel(s) => {
                    let r = s.write_all(buf).await;
                    if let Err(e) = &r {
                        kernway_log::warn!(target: "kernway_server", "kTLS diag: write_all {} -> {e} ({:?})", buf.len(), e.raw_os_error());
                    }
                    r
                }
                Session::Lost => Err(lost()),
            }
        }

        async fn write_head_body(&mut self, head: &[u8], body: &[u8]) -> io::Result<()> {
            match &mut self.0 {
                Session::User(s) => s.write_all_vectored(&[head, body]).await,
                Session::Kernel(s) => {
                    let r = s.write_head_body(head, body).await;
                    if let Err(e) = &r {
                        kernway_log::warn!(target: "kernway_server", "kTLS diag: write_head_body -> {e} ({:?})", e.raw_os_error());
                    }
                    r
                }
                Session::Lost => Err(lost()),
            }
        }

        async fn send_file(&mut self, file: &std::fs::File, offset: u64, len: usize) -> io::Result<Option<usize>> {
            kernway_log::warn!(target: "kernway_server", "kTLS diag: send_file asked {len} at {offset}");
            if len >= KERNEL_FROM {
                self.try_move()?;
            }
            match &mut self.0 {
                // Through a buffer, encrypted by rustls.
                Session::User(_) => Ok(None),
                Session::Kernel(s) => match s.send_file(file, offset, len).await {
                    Err(e) if e.kind() == io::ErrorKind::Unsupported => Ok(None),
                    Err(e) => {
                        kernway_log::warn!(target: "kernway_server", "sendfile over kernel TLS failed: {e} ({:?})", e.raw_os_error());
                        Err(e)
                    }
                    ok => {
                        kernway_log::warn!(target: "kernway_server", "kTLS diag: sendfile {ok:?} of {len} at {offset}");
                        ok.map(Some)
                    }
                },
                Session::Lost => Err(lost()),
            }
        }

        fn shutdown_write(&mut self) {
            match &mut self.0 {
                Session::User(s) => s.close_now(),
                Session::Kernel(s) => s.close_now(),
                Session::Lost => {}
            }
        }

        fn peer_addr(&self) -> Option<SocketAddr> {
            match &self.0 {
                Session::User(s) => s.get_ref().peer_addr().ok(),
                Session::Kernel(s) => s.get_ref().peer_addr().ok(),
                Session::Lost => None,
            }
        }

        fn upgrade(self) -> Option<(Box<dyn UpgradedRead>, Box<dyn UpgradedWrite>)> {
            match self.0 {
                Session::User(s) => Transport::upgrade(*s),
                // The kernel keeps encrypting and decrypting the socket's halves.
                Session::Kernel(s) => s.into_inner().and_then(Transport::upgrade),
                Session::Lost => None,
            }
        }
    }
}
