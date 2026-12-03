//! File reads a shard may do itself — when they cannot block.
//!
//! A shard must never wait on a disk: every other connection on it would wait
//! too. That is why file I/O goes through [`spawn_blocking`](crate::spawn_blocking).
//! But a file that is already in the page cache costs a `memcpy` to read, and
//! sending each such read to the blocking pool and back cost more than the read
//! (measured: the per-chunk hop was most of the gap to axum/actix on downloads).
//!
//! [`read_at_nowait`] reads only if the data is cached and says
//! [`WouldBlock`](io::ErrorKind::WouldBlock) otherwise, so the caller can read
//! cached data in place and send only the cold reads to the pool. On Linux this
//! is `preadv2(RWF_NOWAIT)` (kernel 4.14+); elsewhere, and on kernels or file
//! systems without it, it always says `WouldBlock` and every read takes the
//! pool — the old behaviour, never a blocking read on the shard.

use std::fs::File;
use std::io;

/// Read from `file` at `offset` into `buf` — only what is already in memory.
///
/// `Ok(0)` is end of file. `Ok(n)` may be short when only part of the range
/// is cached. `Err` of kind [`WouldBlock`](io::ErrorKind::WouldBlock) means
/// nothing could be read without waiting for the disk (or that the platform
/// cannot tell): read it on the blocking pool instead.
pub fn read_at_nowait(file: &File, buf: &mut [u8], offset: u64) -> io::Result<usize> {
    imp::read_at_nowait(file, buf, offset)
}

#[cfg(target_os = "linux")]
mod imp {
    use std::fs::File;
    use std::io;
    use std::os::fd::AsRawFd;
    use std::sync::atomic::{AtomicBool, Ordering};

    /// Cleared the first time the kernel or file system rejects `RWF_NOWAIT`,
    /// so an unsupported setup pays for the failed call once, not per read.
    static SUPPORTED: AtomicBool = AtomicBool::new(true);

    pub(super) fn read_at_nowait(file: &File, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if !SUPPORTED.load(Ordering::Relaxed) {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let Ok(offset) = libc::off_t::try_from(offset) else {
            return Err(io::ErrorKind::WouldBlock.into());
        };
        let iov = libc::iovec {
            iov_base: buf.as_mut_ptr().cast(),
            iov_len: buf.len(),
        };
        loop {
            // SAFETY: `iov` points at `buf`, which is live and writable for
            // `buf.len()` bytes for the whole call; the fd is open (borrowed
            // from `file`).
            let n = unsafe { libc::preadv2(file.as_raw_fd(), &iov, 1, offset, libc::RWF_NOWAIT) };
            if n >= 0 {
                #[allow(clippy::cast_sign_loss)] // checked non-negative just above
                return Ok(n as usize);
            }
            let err = io::Error::last_os_error();
            match err.raw_os_error() {
                Some(libc::EINTR) => continue,
                Some(libc::EAGAIN) => return Err(io::ErrorKind::WouldBlock.into()),
                // Kernel older than 4.14, or a file system without NOWAIT reads.
                Some(libc::EOPNOTSUPP | libc::EINVAL | libc::ENOSYS) => {
                    SUPPORTED.store(false, Ordering::Relaxed);
                    return Err(io::ErrorKind::WouldBlock.into());
                }
                _ => return Err(err),
            }
        }
    }
}

#[cfg(not(target_os = "linux"))]
mod imp {
    use std::fs::File;
    use std::io;

    pub(super) fn read_at_nowait(_file: &File, _buf: &mut [u8], _offset: u64) -> io::Result<usize> {
        Err(io::ErrorKind::WouldBlock.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    /// A file just written is in the page cache: on Linux it reads in place,
    /// whole and at the right offsets; elsewhere the call defers to the pool.
    #[test]
    fn cached_data_reads_in_place_or_defers_never_blocks() {
        let path = std::env::temp_dir().join(format!("rt-core-nowait-{}", std::process::id()));
        let data: Vec<u8> = (0..200_000u32).map(|i| (i % 251) as u8).collect();
        std::fs::File::create(&path).unwrap().write_all(&data).unwrap();
        let file = File::open(&path).unwrap();
        let mut buf = vec![0u8; 70_000];
        match read_at_nowait(&file, &mut buf, 100_000) {
            #[cfg(not(target_os = "linux"))]
            Ok(n) => panic!("only Linux reads in place, yet {n} bytes came back"),
            #[cfg(target_os = "linux")]
            Ok(n) => {
                assert!(n > 0 && n <= buf.len());
                assert_eq!(&buf[..n], &data[100_000..100_000 + n]);
                // Past the end: EOF, not an error.
                assert_eq!(read_at_nowait(&file, &mut buf, data.len() as u64).unwrap(), 0);
            }
            Err(e) => assert_eq!(e.kind(), io::ErrorKind::WouldBlock, "{e}"),
        }
        std::fs::remove_file(&path).ok();
    }
}
