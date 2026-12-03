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
                    let OpenPart { meta, spool, mut writer, pending } = *part;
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
