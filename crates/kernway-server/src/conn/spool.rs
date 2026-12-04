//! Writing request bodies to disk without stalling the shard or copying twice.
//!
//! [`PoolWriter`] runs each file write on the blocking pool *while the
//! connection reads the next chunk from the socket*, trading buffers back and
//! forth instead of copying. [`spool_form`] splits a large
//! `multipart/form-data` body as it arrives and writes each file part straight
//! to its own temp file — written once, not spooled whole, read back and
//! written again.

use std::fs::File;
use std::io::{self, Write as _};

use kernway_core::error::StatusCode;
use kernway_core::request::{FormPart, FormPartBody, SpooledBody};

use super::h1::{create_spool_file, grow_spool, new_spool, read_body, spool_failed, spool_full, BodyFailure};
use super::{ConnConfig, Transport};
use crate::limits::BodyClock;
use crate::multipart::{MultipartError, Splitter, Step};

type PoolWrite = (File, Vec<u8>, io::Result<()>);

/// Appends to a file on the blocking pool, one write in flight at a time, so
/// the caller can fill its next buffer while the last one is written.
pub(crate) struct PoolWriter {
    idle: Option<File>,
    pending: Option<rt_core::Blocking<PoolWrite>>,
}

impl PoolWriter {
    pub(crate) fn new(file: File) -> Self {
        Self { idle: Some(file), pending: None }
    }

    /// Start writing `buf[..len]` and return a buffer to fill next: the one the
    /// previous write used, once that write has finished (its length kept, so
    /// it can be read into straight away). The first call returns an empty Vec.
    pub(crate) async fn write(&mut self, buf: Vec<u8>, len: usize) -> io::Result<Vec<u8>> {
        let (file, spare) = self.settle().await?;
        self.pending = Some(rt_core::spawn_blocking(move || {
            let mut file = file;
            let result = file.write_all(&buf[..len]);
            (file, buf, result)
        }));
        Ok(spare)
    }

    /// Wait for the write in flight, if any, and report its outcome.
    pub(crate) async fn finish(mut self) -> io::Result<()> {
        self.settle().await.map(drop)
    }

    /// Wait for the write in flight, then hand the file back.
    #[cfg(target_os = "linux")]
    pub(crate) async fn into_file(mut self) -> io::Result<File> {
        self.settle().await.map(|(file, _)| file)
    }

    async fn settle(&mut self) -> io::Result<(File, Vec<u8>)> {
        match self.pending.take() {
            Some(write) => {
                let (file, buf, result) = write
                    .await
                    .ok_or_else(|| io::Error::other("blocking pool unavailable"))?;
                result.map(|()| (file, buf))
            }
            None => self
                .idle
                .take()
                .map(|file| (file, Vec::new()))
                .ok_or_else(|| io::Error::other("writer already failed")),
        }
    }
}

/// A file part being written.
struct OpenPart {
    meta: (String, Option<String>, Option<String>),
    spool: SpooledBody,
    writer: PoolWriter,
    /// Bytes gathered for the next write (written when it reaches `chunk`).
    pending: Vec<u8>,
    /// A buffer to read into next, when the last read buffer went to the
    /// writer whole (see `Step::Data` in [`spool_form`]).
    spare: Vec<u8>,
}

/// The part the splitter is inside.
enum Current {
    None,
    Field((String, Option<String>, Option<String>), Vec<u8>),
    File(Box<OpenPart>),
}

fn malformed(e: &MultipartError) -> BodyFailure {
    BodyFailure::Refuse(StatusCode::BAD_REQUEST, e.to_string())
}

fn too_large(what: &str) -> BodyFailure {
    BodyFailure::Refuse(StatusCode::PAYLOAD_TOO_LARGE, what.into())
}

/// Read a `multipart/form-data` body of `content_length` bytes that starts at
/// `head_end` in `buf`, splitting it into parts as it arrives: form fields stay
/// in memory (together at most `max_inmemory_body`), file parts are written to
/// their own temp files. Leaves any pipelined bytes after the body in `buf`.
pub(crate) async fn spool_form<T: Transport>(
    stream: &mut T,
    buf: &mut Vec<u8>,
    head_end: usize,
    content_length: usize,
    boundary: &str,
    conn: &ConnConfig,
) -> Result<Vec<FormPart>, BodyFailure> {
    let chunk = conn.file_chunk.max(8 * 1024);
    let mut splitter = Splitter::new(boundary.as_bytes());
    let mut parts = Vec::new();
    let mut current = Current::None;
    let mut field_bytes = 0usize;

    // `input` holds body bytes not yet split; it starts with what came with the head.
    let from_buf = content_length.min(buf.len() - head_end);
    let mut input = buf[head_end..head_end + from_buf].to_vec();
    *buf = buf.split_off(head_end + from_buf);
    let mut read = from_buf;
    let mut clock = BodyClock::start(&conn.limits);

    loop {
        match splitter.step(&mut input).map_err(|e| malformed(&e))? {
            Step::NeedMore => {
                if read == content_length {
                    return Err(malformed(&MultipartError::Malformed("body ended inside the form")));
                }
                let at = input.len();
                input.resize(at + chunk, 0);
                let n = read_body(stream, &mut input[at..], conn.keep_alive.idle_timeout, &mut clock).await?;
                let take = (content_length - read).min(n);
                if n > take {
                    buf.extend_from_slice(&input[at + take..at + n]);
                }
                input.truncate(at + take);
                read += take;
            }
            Step::PartStart(meta) => {
                current = if meta.1.is_some() {
                    let spool = new_spool(conn);
                    let file = create_spool_file(&spool).await.map_err(|e| spool_failed(&e))?;
                    Current::File(Box::new(OpenPart {
                        meta,
                        spool,
                        writer: PoolWriter::new(file),
                        pending: Vec::with_capacity(chunk),
                        spare: Vec::with_capacity(chunk),
                    }))
                } else {
                    Current::Field(meta, Vec::new())
                };
            }
            Step::Data(n) => {
                match &mut current {
                    Current::Field(_, body) => {
                        field_bytes += n;
                        if field_bytes > conn.upload.max_inmemory_body {
                            return Err(too_large("form fields exceed the in-memory limit"));
                        }
                        body.extend_from_slice(&input[..n]);
                    }
                    Current::File(part) => {
                        if !grow_spool(&mut part.spool, n as u64) {
                            return Err(spool_full());
                        }
                        part.spool.len += n as u64;
                        if part.pending.is_empty() && n >= chunk / 2 {
                            // Most of the read buffer is file data: write it from
                            // where it was read instead of copying it into
                            // `pending`. Only the unsplit tail (shorter than the
                            // delimiter, unless a part ends here) moves.
                            let mut next = std::mem::take(&mut part.spare);
                            next.clear();
                            next.extend_from_slice(&input[n..]);
                            let full = std::mem::replace(&mut input, next);
                            part.spare = part.writer.write(full, n).await.map_err(|e| spool_failed(&e))?;
                            continue;
                        }
                        part.pending.extend_from_slice(&input[..n]);
                        if part.pending.len() >= chunk {
                            let full = std::mem::take(&mut part.pending);
                            let len = full.len();
                            let mut spare = part.writer.write(full, len).await.map_err(|e| spool_failed(&e))?;
                            spare.clear();
                            part.pending = spare;
                        }
                    }
                    Current::None => unreachable!("data outside a part"),
                }
                input.drain(..n);
            }
            Step::PartEnd => match std::mem::replace(&mut current, Current::None) {
                Current::Field((name, filename, content_type), body) => parts.push(FormPart {
                    name,
                    filename,
                    content_type,
                    body: FormPartBody::Memory(body),
                }),
                Current::File(part) => {
                    let OpenPart { meta, spool, mut writer, pending, .. } = *part;
                    if !pending.is_empty() {
                        let len = pending.len();
                        writer.write(pending, len).await.map_err(|e| spool_failed(&e))?;
                    }
                    writer.finish().await.map_err(|e| spool_failed(&e))?;
                    let (name, filename, content_type) = meta;
                    parts.push(FormPart {
                        name,
                        filename,
                        content_type,
                        body: FormPartBody::Spooled(spool),
                    });
                }
                Current::None => unreachable!("a part ended that never started"),
            },
            Step::Done => break,
        }
    }

    // The epilogue after the closing delimiter is read and ignored.
    let mut scratch = vec![0u8; chunk.min(64 * 1024)];
    while read < content_length {
        let n = read_body(stream, &mut scratch, conn.keep_alive.idle_timeout, &mut clock).await?;
        let take = (content_length - read).min(n);
        if n > take {
            buf.extend_from_slice(&scratch[take..n]);
        }
        read += take;
    }
    Ok(parts)
}

/// What [`splice_body`] did.
#[cfg(target_os = "linux")]
pub(crate) enum Spliced {
    /// The body is in the file.
    Done,
    /// This transport cannot splice; nothing was read. The file comes back.
    Unsupported(File),
}

/// The Linux upload path: socket → pipe on the shard (non-blocking, no copy
/// through user space), pipe → file on the blocking pool, two pipes so the
/// shard fills one while the pool drains the other. A pool job only ever
/// drains bytes already in a pipe, so a slow client never holds a pool thread.
#[cfg(target_os = "linux")]
pub(crate) async fn splice_body<T: Transport>(
    stream: &mut T,
    file: File,
    offset: u64,
    mut left: usize,
    conn: &ConnConfig,
    clock: &mut BodyClock,
) -> Result<Spliced, BodyFailure> {
    use rt_core::fs::{SplicePipe, SpliceStep};
    use std::sync::Arc;

    let Some((a, b)) = pipes::take() else {
        return Ok(Spliced::Unsupported(file));
    };
    let file = Arc::new(file);
    let cap = a.capacity().min(b.capacity());
    let mut filling = Some(a);
    let mut spare = Some(b);
    let mut pending: Option<rt_core::Blocking<(SplicePipe, io::Result<()>)>> = None;
    let mut filled = 0usize;
    let mut drain_at = offset;
    let mut first = true;
    loop {
        // The pipe has bytes but takes no more (see `SpliceStep::PipeFull`):
        // drain it now rather than wait for room that only draining makes.
        let mut pipe_full = false;
        if left > 0 && filled < cap {
            let pipe = filling.as_ref().expect("a pipe is always filling");
            let want = (cap - filled).min(left);
            match rt_core::timeout(conn.keep_alive.idle_timeout, stream.splice_into(pipe, want)).await {
                Err(_) => return Err(super::h1::too_slow()),
                Ok(Ok(None)) if first => {
                    drop(filling);
                    let file = Arc::try_unwrap(file).map_err(|_| spool_failed(&io::Error::other("file still shared")))?;
                    return Ok(Spliced::Unsupported(file));
                }
                Ok(Ok(Some(SpliceStep::Moved(n)))) => {
                    if !clock.record(n) {
                        return Err(super::h1::too_slow());
                    }
                    filled += n;
                    left -= n;
                }
                // An empty pipe always has room: nothing to drain, try again.
                Ok(Ok(Some(SpliceStep::PipeFull))) => pipe_full = filled > 0,
                Ok(Ok(_) | Err(_)) => return Err(BodyFailure::Gone),
            }
            first = false;
        }
        if filled == cap || pipe_full || (left == 0 && filled > 0) {
            if let Some(job) = pending.take() {
                let (pipe, result) = job.await.ok_or_else(|| spool_failed(&io::Error::other("blocking pool unavailable")))?;
                result.map_err(|e| spool_failed(&e))?;
                spare = Some(pipe);
            }
            let pipe = filling.take().expect("a pipe is always filling");
            let (file, at, len) = (Arc::clone(&file), drain_at, filled);
            pending = Some(rt_core::spawn_blocking(move || {
                let result = pipe.drain_to_file(&file, at, len);
                (pipe, result)
            }));
            drain_at += filled as u64;
            filled = 0;
            filling = spare.take();
            // A fast client keeps the socket readable, so this loop could run
            // through a whole multi-megabyte body without ever waiting: let
            // the shard's other connections run between pipes.
            YieldNow(false).await;
        }
        if left == 0 && filled == 0 {
            break;
        }
    }
    if let Some(job) = pending.take() {
        let (pipe, result) = job.await.ok_or_else(|| spool_failed(&io::Error::other("blocking pool unavailable")))?;
        result.map_err(|e| spool_failed(&e))?;
        spare = Some(pipe);
    }
    // Both drained: empty, so the next upload on this shard can use them.
    if let (Some(a), Some(b)) = (filling, spare) {
        pipes::give_back(a, b);
    }
    Ok(Spliced::Done)
}

/// Splice pipes, kept per shard and reused.
///
/// A pipe's buffers count against a per-user limit
/// (`/proc/sys/fs/pipe-user-pages-soft`, 64 MiB by default) for any process
/// without `CAP_SYS_RESOURCE` — an ordinary user, and root in a default
/// container. Past it the kernel hands out pipes of two pages whatever was
/// asked, and a body spliced through 8 KiB at a time crawls: measured, 64
/// uploads on two shards left some connections seconds per request. So a
/// pipe pair smaller than [`MIN_PIPE_BYTES`] is not used (the body is read
/// into buffers instead, which is fair at any load), and pairs are reused
/// rather than made and dropped per upload — which also saves six syscalls
/// an upload.
#[cfg(target_os = "linux")]
mod pipes {
    use rt_core::fs::SplicePipe;
    use std::cell::RefCell;

    /// Smaller than this, splicing loses to reading into buffers (measured:
    /// 64 KiB pipes 8.3 GB/s, buffers 8.7, 256 KiB pipes 12.6).
    pub(super) const MIN_PIPE_BYTES: usize = 256 * 1024;
    /// Pairs a shard keeps between uploads.
    const KEEP: usize = 8;

    thread_local! {
        static FREE: RefCell<Vec<(SplicePipe, SplicePipe)>> = const { RefCell::new(Vec::new()) };
    }

    /// A pair of empty pipes of at least [`MIN_PIPE_BYTES`], or `None`.
    pub(super) fn take() -> Option<(SplicePipe, SplicePipe)> {
        if let Some(pair) = FREE.with(|free| free.borrow_mut().pop()) {
            return Some(pair);
        }
        let a = SplicePipe::new(super::PIPE_BYTES).ok()?;
        let b = SplicePipe::new(super::PIPE_BYTES).ok()?;
        (a.capacity().min(b.capacity()) >= MIN_PIPE_BYTES).then_some((a, b))
    }

    /// Return a pair, both empty, for the next upload.
    pub(super) fn give_back(a: SplicePipe, b: SplicePipe) {
        FREE.with(|free| {
            let mut free = free.borrow_mut();
            if free.len() < KEEP {
                free.push((a, b));
            }
        });
    }

    #[cfg(test)]
    pub(super) fn kept() -> usize {
        FREE.with(|free| free.borrow().len())
    }
}

/// Gives the shard to its other tasks once, then resumes.
#[cfg(target_os = "linux")]
struct YieldNow(bool);

#[cfg(target_os = "linux")]
impl std::future::Future for YieldNow {
    type Output = ();
    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<()> {
        if self.0 {
            return std::task::Poll::Ready(());
        }
        self.0 = true;
        cx.waker().wake_by_ref();
        std::task::Poll::Pending
    }
}

/// Bytes one splice pipe holds: the most an unprivileged process may ask
/// for by default (`/proc/sys/fs/pipe-max-size`).
#[cfg(target_os = "linux")]
const PIPE_BYTES: usize = 1024 * 1024;

#[cfg(all(test, target_os = "linux"))]
mod pipe_tests {
    use super::pipes;

    #[test]
    fn a_pair_is_big_enough_and_reused_not_remade() {
        let (a, b) = pipes::take().expect("this test runs under the pipe limit");
        assert!(a.capacity() >= pipes::MIN_PIPE_BYTES && b.capacity() >= pipes::MIN_PIPE_BYTES);
        let fds = (a.write_fd(), b.write_fd());
        let before = pipes::kept();
        pipes::give_back(a, b);
        assert_eq!(pipes::kept(), before + 1);
        let (a, b) = pipes::take().unwrap();
        assert_eq!((a.write_fd(), b.write_fd()), fds, "the same pipes come back");
        assert_eq!(pipes::kept(), before);
    }
}
