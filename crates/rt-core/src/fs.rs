//! File I/O a shard may do itself — because it cannot block — and the
//! zero-copy send that goes with it.
//!
//! A shard must never wait on a disk: every other connection on it would wait
//! too. That is why file I/O goes through [`spawn_blocking`](crate::spawn_blocking).
//! But data already in the page cache costs no disk wait, and handing such a
//! read to the pool and back costs more than the read. So the runtime asks the
//! kernel *which part of a file is in memory* ([`Residency`]) and serves that
//! part on the shard — zero-copy with [`send_file`] where the socket allows —
//! and only the cold part on the pool.
//!
//! How residency is known, per platform (probed, not assumed):
//!
//! | Platform / file system | Method |
//! |---|---|
//! | Linux tmpfs, ramfs | always in memory — no check |
//! | Linux, any other (ext4, xfs, overlayfs, …) | `mmap` + `mincore` |
//! | macOS | `mmap` + `mincore` |
//! | Windows, or a file that cannot be mapped | unknown: everything goes to the pool |
//!
//! `mincore` and not the alternatives, because it is the one that is right
//! everywhere we run: `preadv2(RWF_NOWAIT)` is refused by overlayfs (Docker's
//! root file system) and tmpfs, and `cachestat` reports an overlayfs file as
//! never cached (its pages belong to the inode underneath). A mapping of an
//! overlayfs file is a mapping of the real file, so `mincore` sees its pages.
//!
//! Residency is a snapshot: a page can be evicted between the check and the
//! send, and then that one send waits for the disk. Under memory pressure that
//! is rare and short; the alternative — every send on the pool — is the cost
//! this module exists to avoid.

use std::fs::File;
use std::io;

/// Which parts of one file are in memory now.
///
/// Built once per file being served (one `mmap`, released on drop); each
/// [`resident`](Self::resident) call is one `mincore`.
pub struct Residency {
    imp: imp::Residency,
}

impl Residency {
    /// Prepare to ask about the first `len` bytes of `file`.
    #[must_use]
    pub fn new(file: &File, len: u64) -> Self {
        Self {
            imp: imp::Residency::new(file, len),
        }
    }

    /// How many bytes from `offset` on (at most `max`) are in memory, counted
    /// as an unbroken run from `offset`. `0` means the first page is not —
    /// read it on the blocking pool.
    #[must_use]
    pub fn resident(&self, offset: u64, max: usize) -> usize {
        self.imp.resident(offset, max)
    }
}

/// Read up to `buf.len()` bytes of `file` at `offset` — blocking only if the
/// data is not in memory, so call it on the shard only for what
/// [`Residency::resident`] reported.
///
/// # Errors
/// The read's I/O error.
pub fn read_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<usize> {
    #[cfg(unix)]
    return std::os::unix::fs::FileExt::read_at(file, buf, offset);
    #[cfg(windows)]
    return std::os::windows::fs::FileExt::seek_read(file, buf, offset);
}

/// Send up to `len` bytes of `file` from `offset` to the non-blocking socket
/// `socket` without copying them through user space (`sendfile`). Returns the
/// bytes sent; [`WouldBlock`](io::ErrorKind::WouldBlock) when the socket's
/// buffer is full; [`Unsupported`](io::ErrorKind::Unsupported) where the
/// platform has no such call (send from a buffer instead).
///
/// The file side is read from the page cache: send only what
/// [`Residency::resident`] reported, or the call waits for the disk.
///
/// # Errors
/// The send's I/O error, `WouldBlock`, or `Unsupported`.
#[cfg(unix)]
pub fn send_file(socket: std::os::fd::RawFd, file: &File, offset: u64, len: usize) -> io::Result<usize> {
    imp::send_file(socket, file, offset, len)
}

/// A kernel pipe used to move bytes between a socket and a file without
/// copying them through user space (`splice`, Linux). Holds up to
/// [`capacity`](Self::capacity) bytes.
#[cfg(target_os = "linux")]
pub struct SplicePipe {
    read: std::os::fd::OwnedFd,
    write: std::os::fd::OwnedFd,
    capacity: usize,
}

#[cfg(target_os = "linux")]
impl SplicePipe {
    /// A pipe holding up to `want` bytes — the kernel may grant less (an
    /// unprivileged process is capped at `/proc/sys/fs/pipe-max-size`, 1 MiB
    /// by default); [`capacity`](Self::capacity) says what it got.
    ///
    /// # Errors
    /// The pipe could not be created.
    pub fn new(want: usize) -> io::Result<Self> {
        use std::os::fd::{FromRawFd, OwnedFd};
        let mut fds = [0; 2];
        // SAFETY: `fds` has room for the two descriptors pipe2 writes.
        if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) } != 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: both descriptors were just created and are owned only here.
        let (read, write) = unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) };
        let want = libc::c_int::try_from(want).unwrap_or(libc::c_int::MAX);
        // SAFETY: fcntl on an owned pipe fd; failure just leaves the default size.
        let granted = unsafe {
            libc::fcntl(fds[1], libc::F_SETPIPE_SZ, want);
            libc::fcntl(fds[1], libc::F_GETPIPE_SZ)
        };
        let capacity = usize::try_from(granted).unwrap_or(64 * 1024).max(4096);
        Ok(Self { read, write, capacity })
    }

    /// How many bytes the pipe holds when full.
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Write `data` into the pipe (bytes a socket already delivered to user
    /// space, ahead of what is spliced after them). Non-blocking: `WouldBlock`
    /// when the pipe is full; otherwise how much it took.
    ///
    /// # Errors
    /// The write's error.
    pub fn fill_from(&self, data: &[u8]) -> io::Result<usize> {
        use std::os::fd::AsRawFd;
        loop {
            // SAFETY: `data` is readable for its length; the fd is our open pipe.
            let n = unsafe { libc::write(self.write.as_raw_fd(), data.as_ptr().cast(), data.len()) };
            if let Ok(n) = usize::try_from(n) {
                return Ok(n);
            }
            let e = io::Error::last_os_error();
            if e.kind() != io::ErrorKind::Interrupted {
                return Err(e);
            }
        }
    }

    /// The write end, for splicing a socket into the pipe.
    #[must_use]
    pub fn write_fd(&self) -> std::os::fd::RawFd {
        use std::os::fd::AsRawFd;
        self.write.as_raw_fd()
    }

    /// Move exactly `len` bytes, already in the pipe, into `file` at
    /// `offset`. Blocking (the file side may wait for the disk): run it on
    /// the blocking pool.
    ///
    /// # Errors
    /// The splice's I/O error, or `UnexpectedEof` if the pipe held less.
    pub fn drain_to_file(&self, file: &File, mut offset: u64, mut len: usize) -> io::Result<()> {
        use std::os::fd::AsRawFd;
        while len > 0 {
            let mut off = libc::loff_t::try_from(offset).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
            // SAFETY: both fds are open; `off` is a live local the call updates.
            let n = unsafe {
                libc::splice(self.read.as_raw_fd(), std::ptr::null_mut(), file.as_raw_fd(), &mut off, len, libc::SPLICE_F_MOVE)
            };
            if n < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(err);
            }
            if n == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            #[allow(clippy::cast_sign_loss)] // checked positive
            let n = n as usize;
            len -= n;
            offset += n as u64;
        }
        Ok(())
    }
}

/// What one [`splice_from_socket`] did.
#[cfg(target_os = "linux")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpliceStep {
    /// This many bytes moved from the socket into the pipe.
    Moved(usize),
    /// The peer closed its side: no more bytes will come.
    End,
    /// The socket has bytes but the pipe takes no more: drain the pipe.
    ///
    /// A pipe holds a fixed number of *buffers* (one per page of its
    /// capacity), and a splice from TCP puts each received segment's data in
    /// a buffer of its own however small it is. So a pipe can be full long
    /// before it holds its capacity in bytes — with many small segments, after
    /// a few kilobytes. Waiting for the socket then would wait forever: its
    /// data is already there, and no new readiness will come.
    PipeFull,
}

/// Move up to `len` bytes from the non-blocking socket `socket` into `pipe`
/// without copying them through user space.
/// [`WouldBlock`](io::ErrorKind::WouldBlock): the socket has nothing to read
/// yet — wait for it to become readable. A full pipe is
/// [`SpliceStep::PipeFull`], not `WouldBlock`: telling the two apart is what
/// keeps a reader from waiting on a socket that will not signal again.
///
/// # Errors
/// The splice's I/O error, or `WouldBlock`.
#[cfg(target_os = "linux")]
pub fn splice_from_socket(socket: std::os::fd::RawFd, pipe: &SplicePipe, len: usize) -> io::Result<SpliceStep> {
    // EAGAIN from an empty socket, then bytes arriving before the peek, would
    // read as a full pipe: so a peek that finds bytes is followed by one more
    // splice, and only an EAGAIN with bytes known to be waiting (they do not
    // go away) is a full pipe.
    let mut peeked = false;
    loop {
        // SAFETY: both fds are open; no offsets (a socket and a pipe have none).
        let n = unsafe {
            libc::splice(socket, std::ptr::null_mut(), pipe.write_fd(), std::ptr::null_mut(), len, libc::SPLICE_F_MOVE | libc::SPLICE_F_NONBLOCK)
        };
        if n > 0 {
            #[allow(clippy::cast_sign_loss)] // checked positive
            return Ok(SpliceStep::Moved(n as usize));
        }
        if n == 0 {
            return Ok(SpliceStep::End);
        }
        let err = io::Error::last_os_error();
        match err.raw_os_error() {
            Some(libc::EINTR) => continue,
            // Either side may be the one that cannot go on: ask the socket.
            Some(libc::EAGAIN) if peeked => return Ok(SpliceStep::PipeFull),
            Some(libc::EAGAIN) => {
                socket_has_bytes(socket)?;
                peeked = true;
            }
            _ => return Err(err),
        }
    }
}

/// Whether `file` is the only open description of its file: nothing else in
/// this process or any other has it open, `mmap`s included. Asked of the kernel
/// by taking a write lease, which it grants only then, and releasing it at once.
/// `Ok(false)` when another holder exists; an error where leases are not
/// available (some filesystems, `fs.leases-enable = 0`) — treat that as "not
/// known to be alone".
///
/// # Errors
/// The `fcntl` error when the lease is refused for a reason other than another
/// open description.
#[cfg(target_os = "linux")]
pub fn is_sole_open(file: &File) -> io::Result<bool> {
    use std::os::fd::AsRawFd;
    let fd = file.as_raw_fd();
    // SAFETY: `fd` is open for the duration of the call.
    if unsafe { libc::fcntl(fd, libc::F_SETLEASE, libc::F_WRLCK) } == 0 {
        // SAFETY: as above; dropping the lease we just took.
        unsafe { libc::fcntl(fd, libc::F_SETLEASE, libc::F_UNLCK) };
        return Ok(true);
    }
    let err = io::Error::last_os_error();
    match err.raw_os_error() {
        Some(libc::EAGAIN | libc::EBUSY) => Ok(false),
        _ => Err(err),
    }
}

/// Rename `from` to `to` unless something already exists at `to`
/// (`renameat2` with `RENAME_NOREPLACE`): a name taken in the meantime, by
/// anyone, is an [`AlreadyExists`](io::ErrorKind::AlreadyExists) error rather
/// than replaced.
///
/// # Errors
/// The rename's error.
#[cfg(target_os = "linux")]
pub fn rename_no_replace(from: &std::path::Path, to: &std::path::Path) -> io::Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let c = |p: &std::path::Path| std::ffi::CString::new(p.as_os_str().as_bytes()).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput));
    let (from, to) = (c(from)?, c(to)?);
    // SAFETY: both paths are NUL-terminated and live across the call.
    let r = unsafe { libc::syscall(libc::SYS_renameat2, libc::AT_FDCWD, from.as_ptr(), libc::AT_FDCWD, to.as_ptr(), libc::RENAME_NOREPLACE) };
    if r == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// `Ok` if `socket` has bytes to read (or has reached its end), `WouldBlock`
/// if it has none yet. Reads nothing: a one-byte peek.
#[cfg(target_os = "linux")]
fn socket_has_bytes(socket: std::os::fd::RawFd) -> io::Result<()> {
    let mut byte = 0u8;
    loop {
        // SAFETY: `socket` is open; one byte of stack is the buffer.
        let n = unsafe { libc::recv(socket, std::ptr::addr_of_mut!(byte).cast(), 1, libc::MSG_PEEK | libc::MSG_DONTWAIT) };
        if n >= 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        match err.raw_os_error() {
            Some(libc::EINTR) => continue,
            Some(libc::EAGAIN) => return Err(io::ErrorKind::WouldBlock.into()),
            _ => return Err(err),
        }
    }
}

#[cfg(unix)]
mod imp {
    use std::fs::File;
    use std::io;
    use std::os::fd::AsRawFd;

    fn page_size() -> usize {
        static PAGE: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
        // SAFETY: sysconf has no preconditions.
        *PAGE.get_or_init(|| usize::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).unwrap_or(4096).max(1))
    }

    pub(super) enum Residency {
        /// tmpfs / ramfs: the file *is* memory.
        Always { len: u64 },
        /// A read-only shared mapping, never touched — only asked about.
        Mapped { addr: *mut libc::c_void, len: usize },
        /// Cannot tell: treat everything as cold.
        Unknown,
    }

    // SAFETY: the mapping is never dereferenced, only passed to `mincore`
    // and `munmap`; sharing or moving the address between threads is fine.
    unsafe impl Send for Residency {}
    unsafe impl Sync for Residency {}

    #[cfg(target_os = "linux")]
    fn in_memory_fs(file: &File) -> bool {
        const TMPFS_MAGIC: i64 = 0x0102_1994;
        const RAMFS_MAGIC: i64 = 0x8584_58f6;
        // SAFETY: `st` is a plain C struct the call fills; the fd is open.
        let mut st: libc::statfs = unsafe { std::mem::zeroed() };
        if unsafe { libc::fstatfs(file.as_raw_fd(), &mut st) } != 0 {
            return false;
        }
        #[allow(clippy::unnecessary_cast, clippy::cast_lossless)]
        let kind = st.f_type as i64;
        kind == TMPFS_MAGIC || kind == RAMFS_MAGIC
    }

    #[cfg(not(target_os = "linux"))]
    fn in_memory_fs(_file: &File) -> bool {
        false
    }

    impl Residency {
        pub(super) fn new(file: &File, len: u64) -> Self {
            if len == 0 {
                return Self::Unknown;
            }
            if in_memory_fs(file) {
                return Self::Always { len };
            }
            let Ok(map_len) = usize::try_from(len) else {
                return Self::Unknown;
            };
            // SAFETY: a fresh read-only shared mapping of an open fd; the
            // result is checked, and the mapping is only ever passed to
            // `mincore`/`munmap` — never read, so a later truncation of the
            // file cannot fault us.
            let addr = unsafe {
                libc::mmap(std::ptr::null_mut(), map_len, libc::PROT_READ, libc::MAP_SHARED, file.as_raw_fd(), 0)
            };
            if addr == libc::MAP_FAILED {
                Self::Unknown
            } else {
                Self::Mapped { addr, len: map_len }
            }
        }

        pub(super) fn resident(&self, offset: u64, max: usize) -> usize {
            match *self {
                Self::Unknown => 0,
                Self::Always { len } => usize::try_from(len.saturating_sub(offset)).unwrap_or(usize::MAX).min(max),
                Self::Mapped { addr, len } => {
                    let Ok(offset) = usize::try_from(offset) else { return 0 };
                    if offset >= len || max == 0 {
                        return 0;
                    }
                    let end = len.min(offset.saturating_add(max));
                    let page = page_size();
                    let first = offset / page * page;
                    let pages = (end - first).div_ceil(page);
                    let mut vec = vec![0u8; pages];
                    // SAFETY: [first, first + pages*page) lies within the
                    // mapping (rounded up to its last page, which the kernel
                    // maps whole); `vec` holds one byte per page.
                    let rc = unsafe { libc::mincore(addr.cast::<u8>().add(first).cast(), end - first, vec.as_mut_ptr().cast()) };
                    if rc != 0 {
                        return 0;
                    }
                    let hot = vec.iter().take_while(|b| **b & 1 == 1).count();
                    (first + hot * page).min(end).saturating_sub(offset)
                }
            }
        }
    }

    impl Drop for Residency {
        fn drop(&mut self) {
            if let Self::Mapped { addr, len } = *self {
                // SAFETY: the mapping this value created, unmapped once.
                unsafe { libc::munmap(addr, len) };
            }
        }
    }

    #[cfg(target_os = "linux")]
    pub(super) fn send_file(socket: std::os::fd::RawFd, file: &File, offset: u64, len: usize) -> io::Result<usize> {
        let Ok(mut off) = libc::off_t::try_from(offset) else {
            return Err(io::ErrorKind::InvalidInput.into());
        };
        loop {
            // SAFETY: both fds are open; `off` is a live local the call updates.
            let n = unsafe { libc::sendfile(socket, file.as_raw_fd(), &mut off, len) };
            if n >= 0 {
                #[allow(clippy::cast_sign_loss)] // checked non-negative
                return Ok(n as usize);
            }
            let err = io::Error::last_os_error();
            match err.raw_os_error() {
                Some(libc::EINTR) => continue,
                Some(libc::EAGAIN) => return Err(io::ErrorKind::WouldBlock.into()),
                Some(libc::EINVAL | libc::ENOSYS) => return Err(io::ErrorKind::Unsupported.into()),
                _ => return Err(err),
            }
        }
    }

    #[cfg(any(target_os = "macos", target_os = "ios", target_os = "freebsd"))]
    pub(super) fn send_file(socket: std::os::fd::RawFd, file: &File, offset: u64, len: usize) -> io::Result<usize> {
        let Ok(off) = libc::off_t::try_from(offset) else {
            return Err(io::ErrorKind::InvalidInput.into());
        };
        loop {
            let mut sent = libc::off_t::try_from(len).unwrap_or(libc::off_t::MAX);
            // SAFETY: both fds are open; `sent` is a live local the call
            // reads (bytes wanted) and writes (bytes sent); no header/trailer.
            #[cfg(any(target_os = "macos", target_os = "ios"))]
            let rc = unsafe { libc::sendfile(file.as_raw_fd(), socket, off, &mut sent, std::ptr::null_mut(), 0) };
            #[cfg(target_os = "freebsd")]
            let rc = unsafe {
                let mut out: libc::off_t = 0;
                let rc = libc::sendfile(file.as_raw_fd(), socket, off, len, std::ptr::null_mut(), &mut out, 0);
                sent = out;
                rc
            };
            #[allow(clippy::cast_sign_loss)] // `sent` is a byte count, never negative
            let sent = sent.max(0) as usize;
            if rc == 0 {
                return Ok(sent);
            }
            let err = io::Error::last_os_error();
            match err.raw_os_error() {
                // A non-blocking socket that took part of it reports EAGAIN
                // *and* the count it took.
                Some(libc::EAGAIN) if sent > 0 => return Ok(sent),
                Some(libc::EAGAIN) => return Err(io::ErrorKind::WouldBlock.into()),
                Some(libc::EINTR) if sent > 0 => return Ok(sent),
                Some(libc::EINTR) => continue,
                Some(libc::ENOTSOCK | libc::EOPNOTSUPP | libc::EINVAL) => return Err(io::ErrorKind::Unsupported.into()),
                _ => return Err(err),
            }
        }
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "ios", target_os = "freebsd")))]
    pub(super) fn send_file(_socket: std::os::fd::RawFd, _file: &File, _offset: u64, _len: usize) -> io::Result<usize> {
        Err(io::ErrorKind::Unsupported.into())
    }
}

#[cfg(not(unix))]
mod imp {
    use std::fs::File;

    /// No residency query here yet (Windows): every read goes to the pool.
    pub(super) struct Residency;

    impl Residency {
        pub(super) fn new(_file: &File, _len: u64) -> Self {
            Self
        }

        pub(super) fn resident(&self, _offset: u64, _max: usize) -> usize {
            0
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn file_with(name: &str, data: &[u8]) -> (std::path::PathBuf, File) {
        let path = std::env::temp_dir().join(format!("rt-core-fs-{name}-{}", std::process::id()));
        std::fs::File::create(&path).unwrap().write_all(data).unwrap();
        let file = File::open(&path).unwrap();
        (path, file)
    }

    /// A file just written is in the page cache, so it reports resident —
    /// within its length, from any offset, never past the end.
    #[test]
    fn a_freshly_written_file_is_resident_within_its_length() {
        let data: Vec<u8> = (0..300_000u32).map(|i| (i % 251) as u8).collect();
        let (path, file) = file_with("resident", &data);
        let r = Residency::new(&file, data.len() as u64);
        if cfg!(unix) {
            assert_eq!(r.resident(0, 100_000), 100_000);
            assert_eq!(r.resident(5, 1_000), 1_000, "an unaligned offset");
            assert_eq!(r.resident(299_000, 100_000), 1_000, "clipped at the end");
            assert_eq!(r.resident(300_000, 10), 0, "past the end");
            let mut buf = vec![0u8; 1000];
            assert_eq!(read_at(&file, &mut buf, 5).unwrap(), 1000);
            assert_eq!(&buf[..], &data[5..1005]);
        } else {
            assert_eq!(r.resident(0, 100_000), 0);
        }
        std::fs::remove_file(&path).ok();
    }

    /// Pages the kernel has dropped are not resident, and the run stops at the
    /// first cold page. (Evicted with `POSIX_FADV_DONTNEED` over the whole
    /// file: with large folios, advice over part of a folio drops nothing.)
    #[cfg(target_os = "linux")]
    #[test]
    fn an_evicted_file_is_cold_and_a_read_warms_only_its_range() {
        use std::os::fd::AsRawFd;
        let data = vec![7u8; 1 << 20];
        let (path, file) = file_with("evict", &data);
        file.sync_all().unwrap();
        let r = Residency::new(&file, data.len() as u64);
        if matches!(r.imp, imp::Residency::Always { .. }) {
            std::fs::remove_file(&path).ok();
            return; // temp dir on tmpfs: nothing can be evicted
        }
        assert_eq!(r.resident(0, 1 << 20), 1 << 20);
        // SAFETY: plain advice on an open fd.
        unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        assert_eq!(r.resident(0, 1 << 20), 0, "evicted, yet reported in memory");
        let mut one = [0u8; 1];
        read_at(&file, &mut one, 0).unwrap();
        let warm = r.resident(0, 1 << 20);
        assert!(warm > 0 && warm < 1 << 20, "a 1-byte read warmed {warm} bytes");
        std::fs::remove_file(&path).ok();
    }

    /// Bytes go socket → pipe → file at the right offset, untouched; an
    /// empty socket says `WouldBlock`, a closed one `0`.
    #[cfg(target_os = "linux")]
    #[test]
    fn splice_moves_socket_bytes_into_a_file() {
        use std::io::Write as _;
        use std::os::fd::AsRawFd;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut tx = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (rx, _) = listener.accept().unwrap();
        rx.set_nonblocking(true).unwrap();
        let pipe = SplicePipe::new(1 << 20).unwrap();
        assert!(pipe.capacity() >= 4096);
        let err = splice_from_socket(rx.as_raw_fd(), &pipe, pipe.capacity()).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock, "an empty socket: wait for it");
        let data: Vec<u8> = (0..50_000u32).map(|i| (i % 249) as u8).collect();
        tx.write_all(&data).unwrap();
        drop(tx);
        let (path, _) = file_with("splice", b"");
        let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        let mut moved = 0;
        loop {
            match splice_from_socket(rx.as_raw_fd(), &pipe, pipe.capacity().min(data.len() + 1 - moved)) {
                Ok(SpliceStep::End) => break,
                Ok(SpliceStep::Moved(n)) => {
                    pipe.drain_to_file(&file, 10 + moved as u64, n).unwrap();
                    moved += n;
                }
                Ok(SpliceStep::PipeFull) => panic!("drained after every move: never full"),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => std::thread::sleep(std::time::Duration::from_millis(5)),
                Err(e) => panic!("{e}"),
            }
        }
        assert_eq!(moved, data.len());
        let written = std::fs::read(&path).unwrap();
        assert_eq!(&written[10..], &data[..]);
        std::fs::remove_file(&path).ok();
    }

    /// The bug this guards against: a one-buffer pipe takes one TCP segment's
    /// data, and the next splice fails with EAGAIN although the socket has
    /// more. That must read as `PipeFull` (drain, then go on), never as
    /// `WouldBlock` (wait for a readiness the socket will not send again).
    #[cfg(target_os = "linux")]
    #[test]
    fn a_pipe_full_of_small_segments_is_told_apart_from_an_empty_socket() {
        use std::io::Write as _;
        use std::os::fd::AsRawFd;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut tx = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        tx.set_nodelay(true).unwrap();
        let (rx, _) = listener.accept().unwrap();
        rx.set_nonblocking(true).unwrap();
        // The smallest pipe the kernel makes: one page, one buffer.
        let pipe = SplicePipe::new(1).unwrap();
        // One segment, spliced: the pipe's only buffer now holds it.
        tx.write_all(b"0123456789").unwrap();
        let mut first = Err(io::ErrorKind::WouldBlock.into());
        for _ in 0..100 {
            first = splice_from_socket(rx.as_raw_fd(), &pipe, pipe.capacity());
            if !matches!(&first, Err(e) if e.kind() == io::ErrorKind::WouldBlock) {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert_eq!(first.unwrap(), SpliceStep::Moved(10));
        // A second segment arrives after the first was taken, so TCP cannot
        // merge them: the socket has bytes, the pipe has no free buffer.
        tx.write_all(b"abcdefghij").unwrap();
        let mut b = [0u8; 1];
        for _ in 0..100 {
            if rx.peek(&mut b).is_ok() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        let second = splice_from_socket(rx.as_raw_fd(), &pipe, pipe.capacity());
        assert!(matches!(second, Ok(SpliceStep::PipeFull)), "bytes in the socket, none taken: {second:?}");
        // Drained, the pipe takes the rest.
        let mut out = vec![0u8; 10];
        let mut read = 0;
        while read < 10 {
            // SAFETY: the pipe's read end is open; `out` has room.
            let n = unsafe { libc::read(pipe.read.as_raw_fd(), out[read..].as_mut_ptr().cast(), 10 - read) };
            assert!(n > 0);
            read += n as usize;
        }
        assert_eq!(&out, b"0123456789");
        assert_eq!(splice_from_socket(rx.as_raw_fd(), &pipe, pipe.capacity()).unwrap(), SpliceStep::Moved(10));
        drop(tx);
    }

    /// `send_file` moves file bytes into a socket, from an offset, and says
    /// `WouldBlock` once the socket's buffer is full.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn send_file_moves_bytes_and_stops_at_a_full_socket() {
        use std::io::Read;
        use std::os::fd::AsRawFd;
        let data: Vec<u8> = (0..8_000_000u32).map(|i| (i % 253) as u8).collect();
        let (path, file) = file_with("sendfile", &data);
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let tx = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (mut rx, _) = listener.accept().unwrap();
        tx.set_nonblocking(true).unwrap();
        let mut offset = 100u64;
        let mut full = false;
        while offset < data.len() as u64 {
            match send_file(tx.as_raw_fd(), &file, offset, data.len() - offset as usize) {
                Ok(n) => offset += n as u64,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    full = true;
                    break;
                }
                Err(e) => panic!("{e}"),
            }
        }
        assert!(full, "8 MB never filled the socket buffer");
        let mut got = vec![0u8; usize::try_from(offset - 100).unwrap()];
        rx.read_exact(&mut got).unwrap();
        assert!(got == data[100..usize::try_from(offset).unwrap()], "bytes differ");
        std::fs::remove_file(&path).ok();
    }
}
