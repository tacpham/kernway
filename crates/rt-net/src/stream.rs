//! `AsyncTcpStream` — a TCP connection driven by the shard's reactor.

use std::future::Future;
use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr};
use std::pin::Pin;
use std::task::{Context, Poll};

use mio::Token;
use rt_core::Direction;

/// Waits for one readiness edge on a registered source.
///
/// Parks the current waker on the first poll and completes on the second — the
/// caller then retries its syscall. A spurious wake just costs one extra retry.
pub(crate) struct Readiness {
    token: Token,
    direction: Direction,
    parked: bool,
}

impl Readiness {
    pub(crate) fn new(token: Token, direction: Direction) -> Self {
        Self {
            token,
            direction,
            parked: false,
        }
    }
}

impl Future for Readiness {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.parked {
            return Poll::Ready(());
        }
        self.parked = true;
        let (token, direction) = (self.token, self.direction);
        rt_core::with_reactor(|r| r.park(token, direction, cx.waker().clone()));
        Poll::Pending
    }
}

/// An async TCP connection.
///
/// # Readiness loop
/// Every operation retries the syscall until it succeeds or returns something
/// other than `WouldBlock`, and only parks once the kernel has actually said
/// "no more data". That ordering matters: `mio` is edge-triggered, so parking
/// before draining would wait for an edge that has already been consumed.
pub struct AsyncTcpStream {
    inner: mio::net::TcpStream,
    token: Token,
    /// Set on sockets a shard accepted: keeps them in the shard's connection
    /// count until the last handle (including split halves) is dropped.
    /// Declared after `inner` so the count drops only once the socket is closed.
    guard: Option<crate::activity::ActivityGuard>,
    /// Set when the last read drained the receive queue: the reactor's
    /// readable-edge count at that moment. See [`read`](Self::read).
    drained_at: Option<u32>,
    /// Completion I/O (io_uring with a buffer ring, KEP-0014): reads come from
    /// the shard's completion receives instead of `recv` on readiness, and
    /// writes are queued as the shard's batched completion sends instead of
    /// `write`/`writev`.
    completion: bool,
}

impl AsyncTcpStream {
    /// Register an already-connected mio stream with the current shard.
    ///
    /// # Panics
    /// If called outside an executor — there is no reactor to register with.
    pub fn from_mio(mut inner: mio::net::TcpStream) -> io::Result<Self> {
        let (token, completion) = rt_core::with_reactor(|r| r.register_stream(&mut inner))?;
        Ok(Self {
            inner,
            token,
            guard: None,
            drained_at: None,
            completion,
        })
    }

    /// Whether this stream does completion I/O (io_uring receives). Such a
    /// stream may hold bytes the kernel already handed over, so its session
    /// cannot move to kernel TLS mid-stream.
    pub fn is_completion(&self) -> bool {
        self.completion
    }

    /// Count this socket as one of the shard's connections for as long as it
    /// (or either half of it) is alive.
    pub(crate) fn track_as_connection(&mut self) {
        self.guard = Some(crate::activity::track_connection());
    }

    /// Adopt a std stream (it is switched to non-blocking mode).
    pub fn from_std(stream: std::net::TcpStream) -> io::Result<Self> {
        stream.set_nonblocking(true)?;
        Self::from_mio(mio::net::TcpStream::from_std(stream))
    }

    /// Connect to `addr`.
    ///
    /// TCP connect is asynchronous at the kernel level: the socket reports
    /// writable once the handshake resolves, and `take_error` is what
    /// distinguishes "connected" from "refused" — a writable event alone does
    /// not mean success.
    pub async fn connect(addr: SocketAddr) -> io::Result<Self> {
        let mut stream = Self::from_mio(mio::net::TcpStream::connect(addr)?)?;
        loop {
            stream.park(Direction::Write).await?;
            if let Some(err) = stream.inner.take_error()? {
                return Err(err);
            }
            match stream.inner.peer_addr() {
                // Windows reports the peer of a socket that is still
                // connecting; a connected socket always has a concrete local
                // address, an unfinished one 0.0.0.0 / ::. Keep waiting.
                Ok(_) if stream.inner.local_addr().map_or(true, |a| a.ip().is_unspecified()) => continue,
                Ok(_) => return Ok(stream),
                // Still in progress — wait for the next writable edge.
                Err(e) if e.kind() == io::ErrorKind::NotConnected => continue,
                Err(e) if e.raw_os_error() == Some(libc_einprogress()) => continue,
                Err(e) => return Err(e),
            }
        }
    }

    /// Read what has already arrived, without waiting: `Err` of kind
    /// [`WouldBlock`](io::ErrorKind::WouldBlock) when nothing has. `Ok(0)` means
    /// the peer closed its side. For checking an idle connection (a pooled
    /// keep-alive the server may have closed) without parking on the reactor.
    pub fn try_read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.completion {
            let token = self.token;
            if let Some(got) = rt_core::with_reactor(|r| r.recv(token, buf, false)) {
                return got;
            }
            // Nothing queued. With a receive in the kernel, its next completion
            // has what arrives; without one, the socket itself is safe to read.
            if rt_core::with_reactor(|r| r.recv_busy(token)) {
                return Err(io::ErrorKind::WouldBlock.into());
            }
        }
        loop {
            match self.inner.read(buf) {
                Err(e) if would_block(&e) => return Err(io::ErrorKind::WouldBlock.into()),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                other => return other,
            }
        }
    }

    /// Read into `buf`, returning the number of bytes read. `Ok(0)` means the
    /// peer closed its side.
    ///
    /// A read that returns fewer bytes than `buf` holds has emptied the kernel's
    /// receive queue. The next read then waits for a new readable edge first
    /// instead of calling `recv` straight away — on a keep-alive connection that
    /// call would return `EAGAIN` almost every time (≈0.8 wasted syscalls per
    /// request, measured). Tokio clears readiness on a short read for the same
    /// reason. The edge count, not a flag, decides: data that arrived in between
    /// moved it, and then the read goes ahead at once. A closed read side always
    /// goes ahead: end of stream can ride in on the same edge as the last data.
    pub async fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.completion {
            return self.recv_completion(buf).await;
        }
        // `take`: if this future is cancelled while parked (a timeout), the
        // next read goes straight to the syscall — never a wait on a stale state.
        if let Some(seen) = self.drained_at.take() {
            if !rt_core::with_reactor(|r| r.readable_since(self.token, seen)) {
                self.park(Direction::Read).await?;
            }
        }
        loop {
            match self.inner.read(buf) {
                Ok(n) => {
                    if SHORT_READ_DRAINS && n > 0 && n < buf.len() {
                        self.drained_at = Some(rt_core::with_reactor(|r| r.drained(self.token)));
                    }
                    return Ok(n);
                }
                Err(e) if would_block(&e) => self.park(Direction::Read).await?,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
    }

    /// Let `read` pull from the socket itself — a state machine with its own
    /// buffer (rustls's `read_tls`) reads straight into it, with no copy
    /// through ours. `read` gets the socket as an [`io::Read`]; if it fails
    /// with `WouldBlock` this waits for the socket and calls it again.
    /// Readiness is tracked as in [`read`](Self::read).
    pub async fn read_with<T>(&mut self, mut read: impl FnMut(&mut dyn io::Read) -> io::Result<T>) -> io::Result<T> {
        if self.completion {
            loop {
                match read(&mut Queued { token: self.token }) {
                    Err(e) if would_block(&e) => self.park(Direction::Read).await?,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    other => return other,
                }
            }
        }
        if let Some(seen) = self.drained_at.take() {
            if !rt_core::with_reactor(|r| r.readable_since(self.token, seen)) {
                self.park(Direction::Read).await?;
            }
        }
        loop {
            let mut source = Source { inner: &mut self.inner, short: false };
            match read(&mut source) {
                Ok(v) => {
                    if SHORT_READ_DRAINS && source.short {
                        self.drained_at = Some(rt_core::with_reactor(|r| r.drained(self.token)));
                    }
                    return Ok(v);
                }
                Err(e) if would_block(&e) => self.park(Direction::Read).await?,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
    }

    /// Let `write` push into the socket itself — rustls's `write_tls` hands
    /// its queued records to one vectored write, with no copy through ours.
    /// If it fails with `WouldBlock` this waits for room and calls it again.
    pub async fn write_with<T>(&mut self, mut write: impl FnMut(&mut dyn io::Write) -> io::Result<T>) -> io::Result<T> {
        if self.completion {
            loop {
                match write(&mut Sender { inner: &self.inner, token: self.token }) {
                    Err(e) if would_block(&e) => self.park(Direction::Write).await?,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    other => return other,
                }
            }
        }
        loop {
            match write(&mut self.inner) {
                Err(e) if would_block(&e) => self.park(Direction::Write).await?,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                other => return other,
            }
        }
    }

    /// Wait for one readiness edge on `direction`.
    ///
    /// A lost edge (readiness that fired while no waker was parked) is covered by
    /// the reactor remembering it (`Parked::read_ready`/`write_ready`) and honouring
    /// it at the next `park`. We deliberately do NOT `reregister` here: re-arming an
    /// already-registered fd re-delivers its *current* readiness as a fresh edge on
    /// every park, so an idle-but-signalled socket (`recvfrom` → `WouldBlock` while
    /// the poller still reports readable — e.g. a Cloudflare keep-alive) would wake,
    /// retry, `WouldBlock`, re-arm, wake … busy-looping a whole core. Register-once
    /// plus the remembered edge is enough and never spins.
    /// Read from the shard's completion receives: copy what is queued, or
    /// arm a receive and wait for it. `&self`, so the read half of a split
    /// stream shares it.
    ///
    /// A large read (a body into a big buffer) with nothing queued and no
    /// receive armed reads the socket directly instead: into `buf`, one copy,
    /// as many bytes as are there. Through a ring buffer it would be two
    /// copies, 16 KiB at a time, which measured 15% slower on 8 MiB bodies.
    async fn recv_completion(&self, buf: &mut [u8]) -> io::Result<usize> {
        let token = self.token;
        let bulk = buf.len() > BULK_READ;
        loop {
            if let Some(got) = rt_core::with_reactor(|r| r.recv(token, buf, !bulk)) {
                return got;
            }
            if bulk && !rt_core::with_reactor(|r| r.recv_busy(token)) {
                // mio implements `Read` for `&TcpStream`: a shared borrow is enough.
                match (&self.inner).read(buf) {
                    Err(e) if would_block(&e) => rt_core::with_reactor(|r| r.arm_readable(token))?,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    other => return other,
                }
            }
            Readiness::new(token, Direction::Read).await;
        }
    }

    /// Write through the shard's completion sends: queue `parts` (waiting for
    /// room if the queue is full) and return how much was taken. `None`: write
    /// the socket directly, because this is not a completion stream or the
    /// write is large. A large write waits for the queue to drain first, so
    /// bytes never overtake each other.
    async fn send_completion(&self, parts: &[io::IoSlice<'_>]) -> Option<io::Result<usize>> {
        if !self.completion {
            return None;
        }
        let token = self.token;
        loop {
            match rt_core::with_reactor(|r| queue_send(r, token, parts)) {
                Some(Err(e)) if would_block(&e) => Readiness::new(token, Direction::Write).await,
                other => return other,
            }
        }
    }

    /// Wait until every queued send has left (or one failed).
    async fn flush_sends(&self) -> io::Result<()> {
        if !self.completion {
            return Ok(());
        }
        let token = self.token;
        loop {
            if let Some(done) = rt_core::with_reactor(|r| r.send_flushed(token)) {
                return done;
            }
            Readiness::new(token, Direction::Write).await;
        }
    }

    async fn park(&mut self, direction: Direction) -> io::Result<()> {
        Readiness::new(self.token, direction).await;
        Ok(())
    }

    /// Write what the socket takes now, without waiting: `Err` of kind
    /// [`WouldBlock`](io::ErrorKind::WouldBlock) when its buffer is full. For
    /// a last word on a connection being dropped (a TLS `close_notify`).
    pub fn try_write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.completion {
            let token = self.token;
            if let Some(sent) = rt_core::with_reactor(|r| r.send(token, &[io::IoSlice::new(buf)])) {
                return sent;
            }
        }
        loop {
            match self.inner.write(buf) {
                Err(e) if would_block(&e) => return Err(io::ErrorKind::WouldBlock.into()),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                other => return other,
            }
        }
    }

    /// Write from `buf`, returning the number of bytes accepted (may be short).
    ///
    /// On a completion stream "accepted" means queued: the bytes go out with
    /// the shard's next wait, and a failure is reported by a later write or
    /// [`flush`](Self::flush).
    pub async fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if let Some(sent) = self.send_completion(&[io::IoSlice::new(buf)]).await {
            return sent;
        }
        loop {
            match self.inner.write(buf) {
                Err(e) if would_block(&e) => self.park(Direction::Write).await?,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                other => return other,
            }
        }
    }

    /// Move up to `len` bytes from this socket into `pipe` without copying
    /// them through user space, waiting until some arrive. `Ok(0)`: the peer
    /// closed. Never ask for more than the pipe has room for.
    #[cfg(target_os = "linux")]
    pub async fn splice_into(&mut self, pipe: &rt_core::fs::SplicePipe, len: usize) -> io::Result<rt_core::fs::SpliceStep> {
        use rt_core::fs::SpliceStep;
        use std::os::fd::AsRawFd;
        if !self.completion {
            loop {
                match rt_core::fs::splice_from_socket(self.inner.as_raw_fd(), pipe, len) {
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => self.park(Direction::Read).await?,
                    other => return other,
                }
            }
        }
        // Completion receives: bytes already received come first, through
        // the pipe's write end. Then the receive is paused (the socket must
        // not be read two ways at once), and the socket is spliced directly.
        let token = self.token;
        loop {
            let mut put = |data: &[u8]| pipe.fill_from(&data[..data.len().min(len)]);
            match rt_core::with_reactor(|r| r.drain_queued(token, &mut put)) {
                Some(Ok(0)) => return Ok(SpliceStep::PipeFull),
                Some(Ok(n)) => return Ok(SpliceStep::Moved(n)),
                Some(Err(e)) if would_block(&e) => return Ok(SpliceStep::PipeFull),
                Some(Err(e)) => return Err(e),
                None => {}
            }
            match rt_core::with_reactor(|r| r.recv_pause(token)) {
                rt_core::RecvPause::Pending => {
                    self.park(Direction::Read).await?;
                    continue;
                }
                rt_core::RecvPause::Ended(Ok(())) => return Ok(SpliceStep::End),
                rt_core::RecvPause::Ended(Err(e)) => return Err(e),
                rt_core::RecvPause::Paused => {}
            }
            match rt_core::fs::splice_from_socket(self.inner.as_raw_fd(), pipe, len) {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    rt_core::with_reactor(|r| r.arm_readable(token))?;
                    self.park(Direction::Read).await?;
                }
                other => return other,
            }
        }
    }

    /// Send up to `len` bytes of `file` from `offset` straight from the page
    /// cache to this socket — no copy through user space — waiting until the
    /// socket can take some. Returns the bytes sent (at least one, unless the
    /// file ended); [`Unsupported`](io::ErrorKind::Unsupported) where the
    /// platform has no `sendfile`, and then the caller sends from a buffer.
    ///
    /// Send only what [`rt_core::fs::Residency`] reported in memory: a cold
    /// page would make the shard wait for the disk.
    pub async fn send_file(&mut self, file: &std::fs::File, offset: u64, len: usize) -> io::Result<usize> {
        // `sendfile` writes the socket itself: what is queued goes first.
        self.flush_sends().await?;
        #[cfg(unix)]
        loop {
            use std::os::fd::AsRawFd;
            match rt_core::fs::send_file(self.inner.as_raw_fd(), file, offset, len) {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => self.park(Direction::Write).await?,
                other => return other,
            }
        }
        #[cfg(not(unix))]
        {
            let _ = (file, offset, len);
            Err(io::ErrorKind::Unsupported.into())
        }
    }

    /// Write the whole buffer, looping over short writes.
    pub async fn write_all(&mut self, mut buf: &[u8]) -> io::Result<()> {
        while !buf.is_empty() {
            match self.write(buf).await? {
                0 => {
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "connection accepted no more bytes",
                    ))
                }
                n => buf = &buf[n..],
            }
        }
        Ok(())
    }

    /// Write a response head and body together in one vectored write (`writev`).
    ///
    /// `head` is a small owned buffer; `body` is borrowed straight from the response
    /// — so, unlike coalescing into one buffer, the body is never copied. Handing the
    /// kernel head+body as a single `writev` still keeps them in one syscall, so a
    /// keep-alive response is not split for Nagle to stall (and `nodelay` is set
    /// anyway). Partial writes advance across the two slices; a 0-return is a closed
    /// peer. For an empty body this degenerates to writing just the head.
    pub async fn write_head_body(&mut self, head: &[u8], body: &[u8]) -> io::Result<()> {
        let total = head.len() + body.len();
        let mut written = 0usize;
        while written < total {
            // Rebuild the remaining slices each round: once the head is fully sent,
            // the first slice is empty and only the body tail remains.
            let (h, b): (&[u8], &[u8]) = if written < head.len() {
                (&head[written..], body)
            } else {
                (&[], &body[written - head.len()..])
            };
            let slices = [io::IoSlice::new(h), io::IoSlice::new(b)];
            let res = match self.send_completion(&slices).await {
                Some(sent) => sent,
                None => self.inner.write_vectored(&slices),
            };
            match res {
                Ok(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "connection accepted no more bytes",
                    ))
                }
                Ok(n) => written += n,
                Err(e) if would_block(&e) => self.park(Direction::Write).await?,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    /// Wait until what was written has been handed to the kernel. Immediate
    /// under readiness I/O, where every write already was. On a completion
    /// stream it waits for the queued sends, and reports a send that failed.
    pub async fn flush(&mut self) -> io::Result<()> {
        self.flush_sends().await?;
        self.inner.flush()
    }

    /// Close one or both directions. On a completion stream with sends still
    /// queued, the shutdown happens once they are sent, so it never cuts them off.
    pub fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        let token = self.token;
        if self.completion && rt_core::try_with_reactor(|r| r.shutdown_after_send(token, how)).unwrap_or(false) {
            return Ok(());
        }
        self.inner.shutdown(how)
    }

    /// Address of the remote peer.
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.inner.peer_addr()
    }

    /// Local address of this socket.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.local_addr()
    }

    /// Disable Nagle's algorithm — worth setting for request/response traffic.
    pub fn set_nodelay(&self, nodelay: bool) -> io::Result<()> {
        self.inner.set_nodelay(nodelay)
    }

    /// Split into a read half and a write half that can be used by **two tasks at
    /// once** — one waiting to read while the other writes. That is what a
    /// full-duplex protocol such as WebSocket needs: a reader task blocked on the
    /// next frame must not stop a broadcast from being written.
    ///
    /// Both halves stay on this shard (they are `!Send`, like the stream). The
    /// reactor parks read and write wakers separately per token, so the two
    /// directions never steal each other's wake-ups. The socket is deregistered
    /// and closed when the last half is dropped.
    pub fn into_split(self) -> (TcpReadHalf, TcpWriteHalf) {
        let shared = std::rc::Rc::new(self);
        (
            TcpReadHalf {
                stream: std::rc::Rc::clone(&shared),
            },
            TcpWriteHalf { stream: shared },
        )
    }
}

/// The reading half of a split [`AsyncTcpStream`] — see [`AsyncTcpStream::into_split`].
pub struct TcpReadHalf {
    stream: std::rc::Rc<AsyncTcpStream>,
}

/// The writing half of a split [`AsyncTcpStream`] — see [`AsyncTcpStream::into_split`].
pub struct TcpWriteHalf {
    stream: std::rc::Rc<AsyncTcpStream>,
}

impl TcpReadHalf {
    /// Read into `buf`; `Ok(0)` means the peer closed its side.
    pub async fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.stream.completion {
            return self.stream.recv_completion(buf).await;
        }
        loop {
            // mio implements `Read` for `&TcpStream`: a shared borrow is enough.
            match (&self.stream.inner).read(buf) {
                Err(e) if would_block(&e) => {
                    Readiness::new(self.stream.token, Direction::Read).await;
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                other => return other,
            }
        }
    }

    /// Address of the remote peer.
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.stream.peer_addr()
    }
}

impl TcpWriteHalf {
    /// Write from `buf`, returning the number of bytes accepted (may be short).
    pub async fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if let Some(sent) = self.stream.send_completion(&[io::IoSlice::new(buf)]).await {
            return sent;
        }
        loop {
            match (&self.stream.inner).write(buf) {
                Err(e) if would_block(&e) => {
                    Readiness::new(self.stream.token, Direction::Write).await;
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                other => return other,
            }
        }
    }

    /// Write the whole buffer, looping over short writes.
    pub async fn write_all(&mut self, mut buf: &[u8]) -> io::Result<()> {
        while !buf.is_empty() {
            match self.write(buf).await? {
                0 => {
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "connection accepted no more bytes",
                    ))
                }
                n => buf = &buf[n..],
            }
        }
        Ok(())
    }

    /// Write every buffer in order with vectored writes (`writev`): many small
    /// frames — or one shared broadcast buffer per connection — leave in as few
    /// syscalls as the kernel allows, with no copy into a joined buffer.
    ///
    /// At most [`MAX_IOV`] slices are passed per call (the POSIX `IOV_MAX`
    /// floor); short writes advance across buffer boundaries.
    pub async fn write_all_vectored(&mut self, bufs: &[&[u8]]) -> io::Result<()> {
        let (mut idx, mut off) = (0usize, 0usize);
        // Skip leading empty buffers.
        while idx < bufs.len() && bufs[idx].is_empty() {
            idx += 1;
        }
        let mut slices: Vec<io::IoSlice<'_>> = Vec::with_capacity(bufs.len().min(MAX_IOV));
        while idx < bufs.len() {
            slices.clear();
            slices.push(io::IoSlice::new(&bufs[idx][off..]));
            for b in bufs[idx + 1..].iter().take(MAX_IOV - 1) {
                slices.push(io::IoSlice::new(b));
            }
            let sent = match self.stream.send_completion(&slices).await {
                Some(sent) => sent,
                None => (&self.stream.inner).write_vectored(&slices),
            };
            let mut n = match sent {
                Ok(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "connection accepted no more bytes",
                    ))
                }
                Ok(n) => n,
                Err(e) if would_block(&e) => {
                    Readiness::new(self.stream.token, Direction::Write).await;
                    continue;
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            };
            // Advance (idx, off) by n bytes.
            while n > 0 {
                let left = bufs[idx].len() - off;
                if n >= left {
                    n -= left;
                    idx += 1;
                    off = 0;
                } else {
                    off += n;
                    n = 0;
                }
            }
            while idx < bufs.len() && bufs[idx].is_empty() {
                idx += 1;
            }
        }
        Ok(())
    }

    /// Close one or both directions of the shared socket.
    pub fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        self.stream.shutdown(how)
    }
}

/// Most slices handed to one `writev` (POSIX guarantees `IOV_MAX` ≥ 1024 on Linux/macOS).
pub const MAX_IOV: usize = 1024;

impl std::fmt::Debug for TcpReadHalf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("TcpReadHalf").field(&self.stream).finish()
    }
}

impl std::fmt::Debug for TcpWriteHalf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("TcpWriteHalf").field(&self.stream).finish()
    }
}

impl Drop for AsyncTcpStream {
    fn drop(&mut self) {
        // `try_with_reactor`: a stream may outlive its executor (dropped during
        // shutdown), and there is nothing to deregister from in that case.
        let _ = rt_core::try_with_reactor(|r| r.deregister(&mut self.inner, self.token));
    }
}

impl std::fmt::Debug for AsyncTcpStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AsyncTcpStream")
            .field("peer", &self.inner.peer_addr().ok())
            .field("token", &self.token)
            .finish()
    }
}

/// Whether a short read may be taken as "the receive queue is empty, wait for
/// the next edge" without a `recv` that returns `EAGAIN`. epoll and kqueue
/// raise a new edge for every arrival, so yes. mio on Windows (IOCP, AFD
/// polls) reports readiness again only after an operation has returned
/// `WouldBlock` — skip that `recv` and no event ever comes: a client
/// trickling a body stalled until the idle timeout (seen in CI).
const SHORT_READ_DRAINS: bool = cfg!(unix);

/// The socket as an [`io::Read`] for [`AsyncTcpStream::read_with`],
/// noting a short read (the receive queue emptied).
struct Source<'a> {
    inner: &'a mut mio::net::TcpStream,
    short: bool,
}

impl io::Read for Source<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.short = n > 0 && n < buf.len();
        Ok(n)
    }
}

/// Writes larger than this skip completion sends when nothing is queued: they
/// go to the socket directly, with no copy into a send buffer.
const BULK_WRITE: usize = 64 * 1024;

/// Queue `parts` as a completion send, or `None` to write directly: a large
/// write with nothing queued. A large write with sends still queued waits
/// (`WouldBlock`) for them to drain, so it cannot overtake them.
fn queue_send(r: &mut rt_core::Reactor, token: Token, parts: &[io::IoSlice<'_>]) -> Option<io::Result<usize>> {
    let total: usize = parts.iter().map(|p| p.len()).sum();
    if total > BULK_WRITE {
        return match r.send_flushed(token) {
            Some(Ok(())) => None,
            Some(Err(e)) => Some(Err(e)),
            None => Some(Err(io::ErrorKind::WouldBlock.into())),
        };
    }
    r.send(token, parts)
}

/// The shard's completion sends as an [`io::Write`], for
/// [`AsyncTcpStream::write_with`] (rustls's `write_tls`): `WouldBlock` when
/// the queue is full. A large write goes to the socket, as in
/// [`queue_send`].
struct Sender<'a> {
    inner: &'a mio::net::TcpStream,
    token: Token,
}

impl io::Write for Sender<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.write_vectored(&[io::IoSlice::new(buf)])
    }

    fn write_vectored(&mut self, parts: &[io::IoSlice<'_>]) -> io::Result<usize> {
        let token = self.token;
        match rt_core::with_reactor(|r| queue_send(r, token, parts)) {
            Some(sent) => sent,
            None => (&*self.inner).write_vectored(parts),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Reads larger than this skip completion receives when nothing is queued
/// (see [`AsyncTcpStream::recv_completion`]): one ring buffer's worth.
const BULK_READ: usize = 16 * 1024;

/// The shard's completion receives as an [`io::Read`], for
/// [`AsyncTcpStream::read_with`]: `WouldBlock` (with a receive armed) when
/// nothing is queued yet.
struct Queued {
    token: Token,
}

impl io::Read for Queued {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let token = self.token;
        rt_core::with_reactor(|r| r.recv(token, buf, true)).unwrap_or_else(|| Err(io::ErrorKind::WouldBlock.into()))
    }
}

pub(crate) fn would_block(e: &io::Error) -> bool {
    e.kind() == io::ErrorKind::WouldBlock
}

/// `EINPROGRESS` — a connect still in flight. Only Unix reports it here.
fn libc_einprogress() -> i32 {
    #[cfg(unix)]
    {
        libc::EINPROGRESS
    }
    #[cfg(not(unix))]
    {
        -1 // never matches a real errno on this platform
    }
}

#[cfg(unix)]
impl std::os::fd::AsRawFd for AsyncTcpStream {
    fn as_raw_fd(&self) -> std::os::fd::RawFd {
        self.inner.as_raw_fd()
    }
}

#[cfg(test)]
mod split_tests {
    use super::*;
    use rt_core::Executor;
    use std::cell::RefCell;
    use std::rc::Rc;
    use std::time::Duration;

    /// Connecting where nothing listens is an error on every OS — over IPv4
    /// and IPv6 loopback — not a stream that fails later.
    #[test]
    fn connecting_to_a_closed_port_is_refused() {
        let ex = Executor::new().unwrap();
        for addr in ["127.0.0.1:1", "[::1]:1"] {
            let addr: SocketAddr = addr.parse().unwrap();
            let r = ex.block_on(async move { AsyncTcpStream::connect(addr).await }).unwrap();
            // Which error depends on the OS and the runner's IPv6 setup
            // (refused, unreachable, even EINVAL on a macOS runner without
            // ::1); what matters is that it is one.
            if let Ok(s) = r {
                panic!("{addr}: nothing listens, yet connected: peer {:?}, local {:?}", s.peer_addr(), s.local_addr());
            }
        }
    }

    /// Several refused connects in a row on one task — what a client trying
    /// each address of a name does. On Windows the second one was taken for
    /// connected: a wake came early and `peer_addr` answers for a socket
    /// still connecting.
    #[test]
    fn refused_connects_in_a_row_are_each_refused() {
        let ex = Executor::new().unwrap();
        let results = ex
            .block_on(async {
                let mut out = Vec::new();
                for addr in ["[::1]:1", "127.0.0.1:1", "[::1]:1", "127.0.0.1:1"] {
                    let addr: SocketAddr = addr.parse().unwrap();
                    out.push((addr, AsyncTcpStream::connect(addr).await.map(|s| (s.peer_addr().ok(), s.local_addr().ok()))));
                }
                out
            })
            .unwrap();
        for (addr, r) in results {
            assert!(r.is_err(), "{addr}: nothing listens, yet connected (peer, local) = {r:?}");
        }
    }

    /// A reader task parked on `read` must not block a writer task on the same
    /// socket: the server greets the client while its reader is already waiting.
    #[test]
    fn halves_read_and_write_concurrently() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let client = std::thread::spawn(move || {
            let mut c = std::net::TcpStream::connect(addr).unwrap();
            let mut greet = [0u8; 5];
            c.read_exact(&mut greet).unwrap();
            c.write_all(b"ping").unwrap();
            greet
        });
        let (server, _) = listener.accept().unwrap();

        let ex = Executor::new().unwrap();
        let got = ex
            .block_on(async move {
                let (mut rd, mut wr) = AsyncTcpStream::from_std(server).unwrap().into_split();
                let read: Rc<RefCell<Option<Vec<u8>>>> = Rc::default();
                let slot = Rc::clone(&read);
                // The reader starts first and parks: nothing has been sent yet.
                rt_core::spawn(async move {
                    let mut buf = [0u8; 4];
                    let mut n = 0;
                    while n < 4 {
                        n += rd.read(&mut buf[n..]).await.unwrap();
                    }
                    *slot.borrow_mut() = Some(buf.to_vec());
                });
                rt_core::sleep(Duration::from_millis(20)).await;
                wr.write_all(b"hello").await.unwrap();
                for _ in 0..200 {
                    if read.borrow().is_some() {
                        break;
                    }
                    rt_core::sleep(Duration::from_millis(5)).await;
                }
                let out = read.borrow_mut().take();
                out
            })
            .unwrap();
        assert_eq!(client.join().unwrap(), *b"hello");
        assert_eq!(got.as_deref(), Some(&b"ping"[..]));
    }

    /// Vectored writes deliver every byte in order, across many buffers (more
    /// than one `writev` worth) and large ones that force short writes.
    #[test]
    fn vectored_write_delivers_everything_in_order() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let mut bufs: Vec<Vec<u8>> = (0..3000u32).map(|i| i.to_be_bytes().to_vec()).collect();
        bufs.insert(10, Vec::new());
        bufs.push(vec![0xAB; 4 << 20]); // big: the kernel buffer fills mid-write
        let expected: Vec<u8> = bufs.concat();
        let len = expected.len();
        let client = std::thread::spawn(move || {
            use std::io::Read as _;
            let mut c = std::net::TcpStream::connect(addr).unwrap();
            let mut got = Vec::with_capacity(len);
            c.read_to_end(&mut got).unwrap();
            got
        });
        let (server, _) = listener.accept().unwrap();
        let ex = Executor::new().unwrap();
        ex.block_on(async move {
            let (_rd, mut wr) = AsyncTcpStream::from_std(server).unwrap().into_split();
            let refs: Vec<&[u8]> = bufs.iter().map(Vec::as_slice).collect();
            wr.write_all_vectored(&refs).await.unwrap();
            wr.shutdown(Shutdown::Write).unwrap();
        })
        .unwrap();
        assert!(client.join().unwrap() == expected);
    }

    /// A read cancelled while parked (a timeout) leaves its waker in the
    /// reactor. When the next edge lands on that stale waker, it is consumed
    /// without being remembered — so a reader that drained the socket must still
    /// see that new data arrived, and read it at once instead of waiting for an
    /// edge that already came.
    #[test]
    fn a_drained_read_still_sees_data_whose_edge_a_stale_waker_took() {
        use std::io::Write as _;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client = std::net::TcpStream::connect(addr).unwrap();
        let (server, _) = listener.accept().unwrap();
        let ex = Executor::new().unwrap();
        ex.block_on(async move {
            let mut s = AsyncTcpStream::from_std(server).unwrap();
            let mut buf = [0u8; 64];
            // 1. A read that times out: its waker stays parked in the reactor.
            assert!(rt_core::timeout(Duration::from_millis(20), s.read(&mut buf)).await.is_err());
            // 2. Data, drained by a read before the reactor runs again (loopback
            //    delivers it at once), so the stale waker is still parked.
            client.write_all(b"x").unwrap();
            assert_eq!(s.read(&mut buf).await.unwrap(), 1);
            // 3. New data. The reactor hands its edge to the stale waker, which
            //    consumes it without leaving `read_ready` behind.
            client.write_all(b"y").unwrap();
            rt_core::sleep(Duration::from_millis(20)).await;
            // 4. It must be read now. (A reader that missed the edge still gets
            //    the data once anything else wakes its task — here the timeout's
            //    own timer — so "how long" is the assertion, not "whether".)
            let started = std::time::Instant::now();
            let n = rt_core::timeout(Duration::from_secs(2), s.read(&mut buf))
                .await
                .expect("the drained reader missed an edge and hung")
                .unwrap();
            assert_eq!(&buf[..n], b"y");
            assert!(
                started.elapsed() < Duration::from_millis(500),
                "the drained reader missed an edge and waited {:?}",
                started.elapsed()
            );
        })
        .unwrap();
    }

    /// Data and the peer's FIN arriving together: the read that takes the data
    /// is short, yet the stream is not "drained" — end of file is still to be
    /// read, and its edge came before that read. The next read must return 0 at
    /// once, not park for an edge that will never come (found by a TLS test that
    /// hung: "bye", close_notify and FIN in one burst).
    #[test]
    fn end_of_stream_after_a_short_read_is_seen_at_once() {
        use std::io::Write as _;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client = std::net::TcpStream::connect(addr).unwrap();
        let (server, _) = listener.accept().unwrap();
        let ex = Executor::new().unwrap();
        ex.block_on(async move {
            let mut s = AsyncTcpStream::from_std(server).unwrap();
            client.write_all(b"bye").unwrap();
            client.shutdown(Shutdown::Write).unwrap();
            // Let the reactor see the data-and-FIN edge before anyone reads.
            rt_core::sleep(Duration::from_millis(20)).await;
            let mut buf = [0u8; 64];
            assert_eq!(s.read(&mut buf).await.unwrap(), 3);
            let started = std::time::Instant::now();
            let n = rt_core::timeout(Duration::from_secs(2), s.read(&mut buf))
                .await
                .expect("end of stream never seen: the read parked")
                .unwrap();
            assert_eq!(n, 0);
            assert!(started.elapsed() < Duration::from_millis(500), "EOF took {:?}", started.elapsed());
        })
        .unwrap();
    }

    /// After a drain, a reader parks and wakes on the next data — the common
    /// keep-alive cycle, many times over.
    #[test]
    fn a_drained_reader_wakes_for_each_new_message() {
        use std::io::{Read as _, Write as _};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let client = std::thread::spawn(move || {
            let mut c = std::net::TcpStream::connect(addr).unwrap();
            c.set_nodelay(true).unwrap();
            let mut byte = [0u8; 1];
            for i in 0..2000u32 {
                c.write_all(&i.to_be_bytes()).unwrap();
                c.read_exact(&mut byte).unwrap();
            }
        });
        let (server, _) = listener.accept().unwrap();
        let ex = Executor::new().unwrap();
        ex.block_on(async move {
            let mut s = AsyncTcpStream::from_std(server).unwrap();
            let mut buf = [0u8; 64];
            for i in 0..2000u32 {
                let mut got = Vec::new();
                while got.len() < 4 {
                    let n = rt_core::timeout(Duration::from_secs(2), s.read(&mut buf))
                        .await
                        .expect("hung waiting for a message")
                        .unwrap();
                    got.extend_from_slice(&buf[..n]);
                }
                assert_eq!(got, i.to_be_bytes());
                s.write_all(b"k").await.unwrap();
            }
        })
        .unwrap();
        client.join().unwrap();
    }

    /// Dropping both halves closes the socket: the peer reads EOF.
    #[test]
    fn dropping_both_halves_closes_the_socket() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let client = std::thread::spawn(move || {
            let mut c = std::net::TcpStream::connect(addr).unwrap();
            c.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let mut rest = Vec::new();
            c.read_to_end(&mut rest).unwrap();
            rest
        });
        let (server, _) = listener.accept().unwrap();
        let ex = Executor::new().unwrap();
        ex.block_on(async move {
            let (rd, mut wr) = AsyncTcpStream::from_std(server).unwrap().into_split();
            wr.write_all(b"bye").await.unwrap();
            drop(rd);
            drop(wr);
        })
        .unwrap();
        assert_eq!(client.join().unwrap(), b"bye");
    }
}
