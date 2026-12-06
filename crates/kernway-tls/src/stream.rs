//! TLS on the Kernway runtime, by driving `rustls` over the async socket ourselves.
//!
//! `rustls` is a sync state machine, not an I/O library: you feed it the TLS bytes you
//! read from the socket ([`read_tls`](rustls::ConnectionCommon::read_tls) +
//! [`process_new_packets`](rustls::ConnectionCommon::process_new_packets)) and drain
//! the TLS bytes it wants to send ([`write_tls`](rustls::ConnectionCommon::write_tls)),
//! while reading/writing *plaintext* through its [`reader`](rustls::Reader)/
//! [`writer`](rustls::Writer). That decoupling is exactly what lets us pump it over the
//! Kernway async socket with no tokio — the same job `tokio-rustls` does for tokio.
//!
//! One pump serves both sides: [`TlsStream`] is generic over the `rustls`
//! connection, [`AsyncTlsStream`] dials (client), [`ServerTlsStream`] accepts.
//!
//! How the server certificate is checked is the [`ClientConfig`]'s business — see
//! [`crate::client_config`].

use std::cell::RefCell;
use std::io::{self, Read, Write};
use std::ops::DerefMut;
use std::rc::Rc;
use std::sync::Arc;

use rt_net::stream::{TcpReadHalf, TcpWriteHalf};
use rt_net::AsyncTcpStream;
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection, ConnectionCommon, ServerConfig, ServerConnection, SideData};

/// Bytes read from the socket per pump.
const READ_CHUNK: usize = 16 * 1024;
/// Encrypted bytes gathered before one socket write: several records per
/// syscall on a large write, without holding a large body twice.
const WRITE_BATCH: usize = 64 * 1024;

/// The most plaintext one TLS record carries.
const ONE_RECORD: usize = 16 * 1024;

/// A TLS connection to a server (client side).
pub type AsyncTlsStream = TlsStream<ClientConnection>;
/// A TLS connection from a client (server side).
pub type ServerTlsStream = TlsStream<ServerConnection>;

/// A TLS session: the async TCP socket plus the `rustls` state machine.
/// Exposes `read`/`write_all` matching [`AsyncTcpStream`], so the HTTP layer treats it
/// the same as a plain socket.
pub struct TlsStream<C> {
    tcp: AsyncTcpStream,
    tls: Session<C>,
    /// Encrypted records on their way to the socket, reused write after write.
    outbox: Vec<u8>,
    /// Every byte taken from the socket was a whole record fed on its own
    /// (`accept_for_kernel`): rustls holds no partial record, so the session
    /// can move to the kernel. Any other read clears it.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    record_exact: bool,
}

/// The `rustls` connection and the plaintext already taken out of it.
struct Session<C> {
    conn: C,
    /// Decrypted plaintext pulled out of `rustls` but not yet handed to the caller. We
    /// drain `rustls`'s own (bounded) plaintext buffer into here after *every*
    /// `process_new_packets`, so it can never hit its `"received plaintext buffer full"`
    /// limit — which `read_tls` raises as backpressure when a fast, large download (e.g.
    /// Cloudflare pushing a multi-MB `.ts` segment in a burst of TLS records) decrypts
    /// faster than the caller reads. Treating that as fatal truncated the body mid-stream.
    inbox: Vec<u8>,
    /// Read cursor into `inbox`; bytes before it were already returned to the caller.
    inbox_pos: usize,
    /// The peer sent `close_notify` — no more plaintext will arrive.
    closed: bool,
}

impl<C, D> Session<C>
where
    C: DerefMut<Target = ConnectionCommon<D>>,
    D: SideData + 'static,
{
    fn new(conn: C) -> Self {
        Self { conn, inbox: Vec::new(), inbox_pos: 0, closed: false }
    }

    /// Copy waiting plaintext into `buf`; `None` if there is none.
    fn take_plaintext(&mut self, buf: &mut [u8]) -> Option<usize> {
        if self.inbox_pos == self.inbox.len() {
            return None;
        }
        let n = buf.len().min(self.inbox.len() - self.inbox_pos);
        buf[..n].copy_from_slice(&self.inbox[self.inbox_pos..self.inbox_pos + n]);
        self.inbox_pos += n;
        if self.inbox_pos == self.inbox.len() {
            self.inbox.clear();
            self.inbox_pos = 0;
        }
        Some(n)
    }

    /// Feed TLS bytes read from the socket, draining the decrypted plaintext
    /// into `inbox` after each step so `rustls`'s bounded buffer never fills.
    fn feed(&mut self, mut tls: &[u8]) -> io::Result<()> {
        while !tls.is_empty() {
            self.conn.read_tls(&mut tls)?; // consumes from `tls`
            self.conn.process_new_packets().map_err(to_io)?;
            self.drain_plaintext()?;
        }
        Ok(())
    }

    /// Move all currently-decrypted plaintext out of `rustls` and into `inbox`.
    fn drain_plaintext(&mut self) -> io::Result<()> {
        let mut tmp = [0u8; 16384];
        loop {
            match self.conn.reader().read(&mut tmp) {
                // `Ok(0)` from the reader is a clean close_notify — record it and stop.
                Ok(0) => {
                    self.closed = true;
                    return Ok(());
                }
                Ok(n) => self.inbox.extend_from_slice(&tmp[..n]),
                // Nothing more decrypted right now.
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                Err(e) => return Err(e),
            }
        }
    }

    /// Hand `rustls` as much of `buf` as it will buffer; the bytes taken.
    fn put_plaintext(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.conn.writer().write(buf)
    }

    /// Serialise pending records into `out`, up to about [`WRITE_BATCH`].
    fn take_records(&mut self, out: &mut Vec<u8>) -> io::Result<()> {
        while self.conn.wants_write() && out.len() < WRITE_BATCH {
            if self.conn.write_tls(out)? == 0 {
                break;
            }
        }
        Ok(())
    }
}

impl AsyncTlsStream {
    /// Wrap `tcp` in TLS for `server_name` (used for SNI and certificate validation),
    /// completing the handshake before returning.
    pub async fn connect(tcp: AsyncTcpStream, config: Arc<ClientConfig>, server_name: &str) -> io::Result<Self> {
        let name = ServerName::try_from(server_name.to_string())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid server name"))?;
        let conn = ClientConnection::new(config, name).map_err(to_io)?;
        let mut stream = Self::from_handshaken(tcp, conn);
        stream.handshake().await?;
        Ok(stream)
    }

    /// A TLS session whose handshake already ran over another transport
    /// (SQL Server's TDS 7.x carries the handshake inside PRELOGIN packets);
    /// from here on its records go straight over `tcp`.
    pub fn from_handshaken(tcp: AsyncTcpStream, conn: ClientConnection) -> Self {
        Self { tcp, tls: Session::new(conn), outbox: Vec::new(), record_exact: false }
    }
}

impl ServerTlsStream {
    /// Accept a TLS session from the client on `tcp`, completing the
    /// handshake before returning. Bound it with a timeout: a client that
    /// stops mid-handshake is otherwise waited for as long as it keeps the
    /// socket open.
    pub async fn accept(tcp: AsyncTcpStream, config: Arc<ServerConfig>) -> io::Result<Self> {
        let mut stream = Self::new_server(tcp, config)?;
        stream.handshake().await?;
        Ok(stream)
    }

    pub(crate) fn new_server(tcp: AsyncTcpStream, config: Arc<ServerConfig>) -> io::Result<Self> {
        let conn = ServerConnection::new(config).map_err(to_io)?;
        Ok(Self { tcp, tls: Session::new(conn), outbox: Vec::new(), record_exact: true })
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn is_handshaking(&self) -> bool {
        self.tls.conn.is_handshaking()
    }

    #[cfg(target_os = "linux")]
    pub(crate) async fn flush_records(&mut self) -> io::Result<()> {
        self.flush_tls().await
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn socket_mut(&mut self) -> &mut AsyncTcpStream {
        &mut self.tcp
    }

    /// Feed one whole record read from the socket.
    #[cfg(target_os = "linux")]
    pub(crate) fn feed_record(&mut self, record: &[u8]) -> io::Result<()> {
        self.tls.feed(record)
    }

    /// The negotiated version and cipher suite, once the handshake is done.
    #[cfg(target_os = "linux")]
    pub(crate) fn negotiated(&self) -> Option<(rustls::ProtocolVersion, rustls::CipherSuite)> {
        Some((self.tls.conn.protocol_version()?, self.tls.conn.negotiated_cipher_suite()?.suite()))
    }

    /// Nothing is held in user space that the kernel would not see: no
    /// partial record, no plaintext set aside, nothing left to send, no
    /// close seen, and no receives already completed into our buffers.
    #[cfg(target_os = "linux")]
    pub(crate) fn clean_for_kernel(&self) -> bool {
        self.record_exact
            && !self.tls.conn.is_handshaking()
            && !self.tls.conn.wants_write()
            && self.tls.inbox.is_empty()
            && !self.tls.closed
            && !self.tcp.is_completion()
    }

    /// Give up the session's keys: the socket and the secrets for both
    /// directions, with their next sequence numbers.
    #[cfg(target_os = "linux")]
    pub(crate) fn take_secrets(self) -> io::Result<(AsyncTcpStream, rustls::ExtractedSecrets)> {
        // The deprecated call is the one the buffered connection has; what
        // it lacks (KeyUpdate, client-side tickets) the kernel stream answers
        // by ending the connection.
        #[allow(deprecated)]
        let secrets = self.tls.conn.dangerous_extract_secrets().map_err(to_io)?;
        Ok((self.tcp, secrets))
    }

    /// The host name the client asked for (SNI), if it sent one.
    pub fn server_name(&self) -> Option<&str> {
        self.tls.conn.server_name()
    }
}

impl<C, D> TlsStream<C>
where
    C: DerefMut<Target = ConnectionCommon<D>>,
    D: SideData + 'static,
{
    /// Run the handshake to completion, exchanging TLS records over the socket.
    async fn handshake(&mut self) -> io::Result<()> {
        while self.tls.conn.is_handshaking() {
            self.flush_tls().await?; // send our pending handshake records
            if !self.tls.conn.is_handshaking() {
                break;
            }
            if self.pump_from_socket().await? == 0 {
                return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "peer closed during TLS handshake"));
            }
        }
        self.flush_tls().await // drain any final records
    }

    /// The peer's leaf certificate (DER), once the handshake is done — for
    /// channel binding (`tls-server-end-point`), or a client certificate.
    pub fn peer_certificate(&self) -> Option<&[u8]> {
        self.tls.conn.peer_certificates().and_then(|c| c.first()).map(|c| c.as_ref())
    }

    /// The application protocol agreed by ALPN (`b"h2"`, `b"http/1.1"`), if any.
    pub fn alpn_protocol(&self) -> Option<&[u8]> {
        self.tls.conn.alpn_protocol()
    }

    /// The TCP socket under the session.
    pub fn get_ref(&self) -> &AsyncTcpStream {
        &self.tcp
    }

    /// Abandon the TLS session (no close_notify) and return the TCP socket, for
    /// protocols that restart TLS from scratch on the same connection (Oracle
    /// TCPS renegotiation). Any undelivered plaintext is discarded.
    pub fn into_inner(self) -> AsyncTcpStream {
        self.tcp
    }

    /// Write plaintext: buffer it into `rustls`, then flush the resulting TLS records.
    /// rustls buffers at most a bounded amount of unsent plaintext (64 KiB by
    /// default), so a large write is fed in pieces, flushing the encrypted
    /// records to the socket whenever the buffer is full.
    pub async fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        self.write_all_vectored(&[buf]).await
    }

    /// Write every buffer, in order, as if concatenated — a head and its body
    /// go out in the same records and the same socket write.
    pub async fn write_all_vectored(&mut self, bufs: &[&[u8]]) -> io::Result<()> {
        // rustls seals each write in records of its own: a small head and
        // body written apart cost two records — two AEAD operations, two
        // headers on the wire. Joined, they are one.
        let total: usize = bufs.iter().map(|b| b.len()).sum();
        if bufs.len() > 1 && total <= ONE_RECORD {
            self.outbox.clear();
            for b in bufs {
                self.outbox.extend_from_slice(b);
            }
            let joined = std::mem::take(&mut self.outbox);
            let result = self.write_parts(&[&joined]).await;
            self.outbox = joined;
            return result;
        }
        self.write_parts(bufs).await
    }

    async fn write_parts(&mut self, bufs: &[&[u8]]) -> io::Result<()> {
        for mut buf in bufs.iter().copied() {
            while !buf.is_empty() {
                let n = self.tls.put_plaintext(buf)?;
                if n == 0 {
                    // Buffer full: send what is queued, then keep writing.
                    self.flush_tls().await?;
                    continue;
                }
                buf = &buf[n..];
            }
        }
        self.flush_tls().await
    }

    /// Read plaintext, pulling and decrypting more TLS from the socket as needed. Plaintext
    /// is served from our own `inbox` (filled by `pump_from_socket`, which drains `rustls`
    /// eagerly so its bounded buffer never overflows on a large, fast body).
    pub async fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        loop {
            // Plaintext set aside earlier (the handshake, an idle check).
            if let Some(n) = self.tls.take_plaintext(buf) {
                return Ok(n);
            }
            // Decrypted and waiting in rustls: straight into `buf`.
            match self.tls.conn.reader().read(buf) {
                Ok(0) => {
                    // close_notify: a clean end of stream.
                    self.tls.closed = true;
                    return Ok(0);
                }
                Ok(n) => return Ok(n),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                // The socket ended without a close_notify: the end too.
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(0),
                Err(e) => return Err(e),
            }
            if self.tls.closed {
                return Ok(0);
            }
            // rustls holds no plaintext now, so its received-plaintext limit
            // cannot refuse the read: records go from the socket into its
            // buffer, are decrypted in place, and the loop hands them over.
            let tls = &mut self.tls;
            if self.tcp.read_with(|socket| tls.conn.read_tls(socket)).await? == 0 {
                tls.closed = true;
                return Ok(0);
            }
            tls.conn.process_new_packets().map_err(to_io)?;
        }
    }

    /// Say goodbye: send `close_notify` and end the socket's sending side.
    /// Reading may continue.
    pub async fn close(&mut self) -> io::Result<()> {
        self.tls.conn.send_close_notify();
        self.flush_tls().await?;
        self.tcp.shutdown(std::net::Shutdown::Write)
    }

    /// [`close`](Self::close) without waiting: `close_notify` goes out if
    /// the socket takes it now, then the sending side ends. For a connection
    /// being dropped where nothing can be awaited.
    pub fn close_now(&mut self) {
        self.tls.conn.send_close_notify();
        self.outbox.clear();
        while self.tls.conn.wants_write() {
            if self.tls.conn.write_tls(&mut self.outbox).map_or(true, |n| n == 0) {
                break;
            }
        }
        let mut rest = &self.outbox[..];
        while !rest.is_empty() {
            match self.tcp.try_write(rest) {
                Ok(n) if n > 0 => rest = &rest[n..],
                _ => break,
            }
        }
        let _ = self.tcp.shutdown(std::net::Shutdown::Write);
    }

    /// Whether this idle session can carry another request: nothing undelivered,
    /// and the peer has neither closed the socket nor sent `close_notify`. Checked
    /// without waiting; records that arrived meanwhile (a TLS 1.3 session ticket)
    /// are processed, not mistaken for data.
    pub fn is_idle_open(&mut self) -> bool {
        if self.tls.closed || self.tls.inbox_pos < self.tls.inbox.len() {
            return false;
        }
        let mut chunk = [0u8; 8192];
        loop {
            match self.tcp.try_read(&mut chunk) {
                Ok(0) => return false,
                Ok(n) => {
                    if self.tls.feed(&chunk[..n]).is_err() || self.tls.closed || !self.tls.inbox.is_empty() {
                        return false;
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return true,
                Err(_) => return false,
            }
        }
    }

    /// Split into a read half and a write half that can be used at the same
    /// time, by different tasks on the same thread (a WebSocket's reader and
    /// writer). They share the session; neither holds it across a wait.
    ///
    /// Records the read half's processing asks to send (a TLS 1.3 key update
    /// answer) go out with the write half's next write.
    pub fn into_split(self) -> (TlsReadHalf<C>, TlsWriteHalf<C>) {
        let (read, write) = self.tcp.into_split();
        let shared = Rc::new(RefCell::new(self.tls));
        (
            TlsReadHalf { tcp: read, tls: Rc::clone(&shared) },
            TlsWriteHalf { tcp: write, tls: shared, outbox: self.outbox },
        )
    }

    /// Drain every TLS record `rustls` wants to send, writing them to the
    /// socket — rustls hands its queued records to one vectored write.
    async fn flush_tls(&mut self) -> io::Result<()> {
        let tls = &mut self.tls;
        while tls.conn.wants_write() {
            if self.tcp.write_with(|socket| tls.conn.write_tls(socket)).await? == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
        }
        Ok(())
    }

    /// Read TLS bytes from the socket straight into `rustls` and process
    /// them, setting aside any plaintext. Returns the socket bytes read
    /// (`0` at EOF).
    async fn pump_from_socket(&mut self) -> io::Result<usize> {
        self.record_exact = false;
        let tls = &mut self.tls;
        let n = self.tcp.read_with(|socket| tls.conn.read_tls(socket)).await?;
        if n > 0 {
            tls.conn.process_new_packets().map_err(to_io)?;
            tls.drain_plaintext()?;
        }
        Ok(n)
    }
}

/// The read half of a [`TlsStream::into_split`].
pub struct TlsReadHalf<C> {
    tcp: TcpReadHalf,
    tls: Rc<RefCell<Session<C>>>,
}

impl<C, D> TlsReadHalf<C>
where
    C: DerefMut<Target = ConnectionCommon<D>>,
    D: SideData + 'static,
{
    /// Read plaintext; `Ok(0)` at the end of the stream.
    pub async fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let mut chunk = [0u8; READ_CHUNK];
        loop {
            {
                let mut tls = self.tls.borrow_mut();
                if let Some(n) = tls.take_plaintext(buf) {
                    return Ok(n);
                }
                if tls.closed {
                    return Ok(0);
                }
            }
            // The session is not borrowed while the socket is awaited.
            let n = self.tcp.read(&mut chunk).await?;
            if n == 0 {
                return Ok(0);
            }
            self.tls.borrow_mut().feed(&chunk[..n])?;
        }
    }
}

/// The write half of a [`TlsStream::into_split`].
pub struct TlsWriteHalf<C> {
    tcp: TcpWriteHalf,
    tls: Rc<RefCell<Session<C>>>,
    outbox: Vec<u8>,
}

impl<C, D> TlsWriteHalf<C>
where
    C: DerefMut<Target = ConnectionCommon<D>>,
    D: SideData + 'static,
{
    /// Write all of `buf`.
    pub async fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        self.write_all_vectored(&[buf]).await
    }

    /// Write every buffer, in order, as if concatenated.
    pub async fn write_all_vectored(&mut self, bufs: &[&[u8]]) -> io::Result<()> {
        let mut bufs = bufs.iter().copied().filter(|b| !b.is_empty());
        let mut current = bufs.next();
        loop {
            self.outbox.clear();
            {
                // Plaintext in until rustls's buffer is full, records out —
                // then the borrow ends before the socket is awaited.
                let mut tls = self.tls.borrow_mut();
                while let Some(buf) = current {
                    let n = tls.put_plaintext(buf)?;
                    if n == 0 {
                        break;
                    }
                    current = if n == buf.len() { bufs.next() } else { Some(&buf[n..]) };
                }
                tls.take_records(&mut self.outbox)?;
            }
            if !self.outbox.is_empty() {
                self.tcp.write_all(&self.outbox).await?;
            } else if current.is_none() {
                return Ok(());
            }
        }
    }

    /// End the socket's sending side without a `close_notify` — for a
    /// protocol that already said goodbye inside the stream (a WebSocket's
    /// close frame) and cannot wait here.
    pub fn shutdown(&self) -> io::Result<()> {
        self.tcp.shutdown(std::net::Shutdown::Write)
    }

    /// Send `close_notify` and end the socket's sending side.
    pub async fn close(&mut self) -> io::Result<()> {
        self.tls.borrow_mut().conn.send_close_notify();
        self.write_all(&[]).await?;
        self.tcp.shutdown(std::net::Shutdown::Write)
    }
}

/// Map a `rustls` error to `io::Error`.
fn to_io(e: rustls::Error) -> io::Error {
    io::Error::other(e)
}
