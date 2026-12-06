//! Recycling upload spool files on Linux, safely.
//!
//! A fresh temp file per upload costs the kernel more than the copy it saves:
//! every page of it is newly allocated and zeroed, and invalidated again when
//! the file is unlinked (measured: a fifth to a quarter of an upload's server
//! time on the CI runners). A file whose pages are kept and overwritten by the
//! next upload skips both.
//!
//! Reusing a file is only safe if nothing from the request that owned it can
//! still reach it — a handler may have handed the path to a background task, or
//! kept a descriptor open. So a file is taken back only when all of this holds,
//! and is unlinked as before otherwise:
//!
//! 1. It is renamed to a fresh name of its own first (never replacing one): a
//!    path anyone kept now leads nowhere.
//! 2. It is still a plain file of one link (no hard link was made to it), owner
//!    only, not over [`MAX_LEN`].
//! 3. The kernel grants a write lease on it, which it does only when no other
//!    open description of the file exists, in any process — a descriptor or an
//!    `mmap` kept by the handler means no lease, and no reuse.
//!
//! A recycled file is cut to the new upload's length before any byte is written
//! and handed to a handler only after every byte of it has been overwritten
//! (a failed upload never reaches a handler), so nothing of an earlier upload
//! is ever readable through a new one. It stays 0600 throughout.
//!
//! Kept files go on counting against the server's spool budget
//! (`max_spool_bytes_total`): the pool never lets uploads take more disk than
//! that, and an upload that would be refused for want of budget empties the
//! pool and tries again instead. At most [`MAX_FILES`] files are kept; the
//! server removes its directory's files when it stops. A process killed
//! outright leaves them behind, as it leaves the spool files of uploads in
//! flight.

use kernway_core::request::SpoolLease;
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

/// Files the process keeps for reuse, all upload directories together.
pub(crate) const MAX_FILES: usize = 16;
/// A file larger than this is unlinked rather than kept.
pub(crate) const MAX_LEN: u64 = 64 * 1024 * 1024;

/// A kept file, its name, and the spool budget its bytes still hold; the file
/// is removed when dropped unless checked out.
struct Kept {
    path: Option<PathBuf>,
    file: Option<File>,
    _lease: Option<SpoolLease>,
}

impl Kept {
    fn in_dir(&self, dir: &Path) -> bool {
        self.path.as_deref().and_then(Path::parent) == Some(dir)
    }
}

impl Drop for Kept {
    fn drop(&mut self) {
        if let Some(path) = &self.path {
            let _ = std::fs::remove_file(path);
        }
    }
}

// One pool for every shard: a lock taken once per upload of many kilobytes,
// and a file freed on any shard can be reused, or evicted, from any other.
static POOL: Mutex<Vec<Kept>> = Mutex::new(Vec::new());

fn pool() -> std::sync::MutexGuard<'static, Vec<Kept>> {
    POOL.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A kept file from `dest`'s directory renamed to `dest` and cut to `len`, its
/// cursor at the start — or `None` (nothing kept there, or the move failed:
/// create a fresh file). The file's share of the spool budget is released: the
/// new upload claims its own as bytes arrive.
pub(crate) fn checkout(dest: &Path, len: u64) -> Option<File> {
    use std::io::Seek as _;
    let dir = dest.parent()?;
    loop {
        let mut kept = {
            let mut pool = pool();
            let at = pool.iter().rposition(|k| k.in_dir(dir))?;
            pool.swap_remove(at)
        };
        let from = kept.path.clone()?;
        if rt_core::fs::rename_no_replace(&from, dest).is_err() {
            continue; // `kept` drops here and its file is removed
        }
        kept.path = None; // it lives at `dest` now, owned by the new upload
        let mut file = kept.file.take()?;
        if file.set_len(len).is_ok() && file.rewind().is_ok() {
            return Some(file);
        }
        let _ = std::fs::remove_file(dest);
    }
}

/// Take the spool file at `path` back for reuse, if that is safe (see the
/// module docs), keeping `lease` with it so the file still counts against the
/// spool budget. `true` when `path` was dealt with (kept, or found unsafe and
/// removed); `false` to have the caller remove it as usual.
pub(crate) fn recycle(path: &Path, lease: Option<SpoolLease>) -> bool {
    if pool().len() >= MAX_FILES {
        return false;
    }
    let Some(dir) = path.parent() else { return false };
    let name = dir.join(fresh_name());
    // 1. Off the path anyone may have kept. Gone already (persisted): done.
    if let Err(e) = rt_core::fs::rename_no_replace(path, &name) {
        return e.kind() == io::ErrorKind::NotFound;
    }
    let safe = |at: &Path| -> io::Result<Option<File>> {
        use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _};
        let file = std::fs::OpenOptions::new().read(true).write(true).custom_flags(O_NOFOLLOW).open(at)?;
        let meta = file.metadata()?;
        // 2. A plain owner-only file with no other name, not over the size kept.
        if !meta.is_file() || meta.nlink() != 1 || meta.len() > MAX_LEN || meta.mode() & 0o077 != 0 {
            return Ok(None);
        }
        // 3. No other open description anywhere.
        Ok(rt_core::fs::is_sole_open(&file)?.then_some(file))
    };
    let file = safe(&name).ok().flatten();
    let kept = Kept { path: Some(name), file, _lease: lease };
    if kept.file.is_some() {
        let mut pool = pool();
        if pool.len() < MAX_FILES {
            pool.push(kept);
            return true;
        }
    }
    // Not safe, or the pool filled meanwhile: `kept` drops, removing the file.
    true
}

/// Remove every file kept in `dir`, returning their share of the spool budget.
/// `true` if there was any: an upload refused for want of budget may try again.
pub(crate) fn evict(dir: &Path) -> bool {
    let gone: Vec<Kept> = {
        let mut pool = pool();
        let (gone, keep) = std::mem::take(&mut *pool).into_iter().partition(|k| k.in_dir(dir));
        *pool = keep;
        gone
    };
    !gone.is_empty()
}

fn fresh_name() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!(
        "kernway-pool-{}-{nanos}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

/// `O_NOFOLLOW` on Linux x86-64 and aarch64.
const O_NOFOLLOW: i32 = 0o400_000;

#[cfg(test)]
mod tests {
    use super::*;
    use kernway_core::request::SpoolBudget;
    use std::io::{Read as _, Write as _};

    // Each test has a directory of its own, and the pool hands files out by
    // directory, so tests running at once never see each other's files.
    fn dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("kw-pool-test-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn upload(dir: &Path, name: &str, body: &[u8]) -> PathBuf {
        let p = dir.join(name);
        crate::conn::h1::create_private(&p).unwrap().write_all(body).unwrap();
        p
    }

    fn done(d: &Path) {
        evict(d);
        std::fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn a_file_nobody_holds_is_reused_cut_to_the_new_length() {
        let d = dir("reuse");
        let first = upload(&d, "a.tmp", &[7u8; 4096]);
        assert!(recycle(&first, None));
        assert!(!first.exists(), "the old path leads nowhere");
        let next = d.join("b.tmp");
        let mut file = checkout(&next, 10).expect("the file is reused");
        assert_eq!(std::fs::metadata(&next).unwrap().len(), 10, "cut before anything is written");
        file.write_all(b"0123456789").unwrap();
        assert_eq!(std::fs::read(&next).unwrap(), b"0123456789");
        assert!(checkout(&d.join("c.tmp"), 1).is_none(), "handed out once");
        done(&d);
    }

    #[test]
    fn a_file_is_reused_only_in_its_own_directory() {
        let (a, b) = (dir("own-a"), dir("own-b"));
        assert!(recycle(&upload(&a, "x.tmp", b"x"), None));
        assert!(checkout(&b.join("y.tmp"), 1).is_none());
        assert!(checkout(&a.join("y.tmp"), 1).is_some());
        done(&a);
        done(&b);
    }

    #[test]
    fn a_descriptor_the_handler_kept_means_no_reuse() {
        let d = dir("fd");
        let first = upload(&d, "a.tmp", b"secret of request one");
        let mut kept_by_handler = File::open(&first).unwrap();
        assert!(recycle(&first, None));
        assert!(checkout(&d.join("b.tmp"), 3).is_none(), "nothing was kept");
        let mut seen = String::new();
        kept_by_handler.read_to_string(&mut seen).unwrap();
        assert_eq!(seen, "secret of request one");
        assert_eq!(std::fs::read_dir(&d).unwrap().count(), 0, "and the file was removed");
        done(&d);
    }

    #[test]
    fn a_hard_link_means_no_reuse() {
        let d = dir("link");
        let first = upload(&d, "a.tmp", b"one");
        std::fs::hard_link(&first, d.join("kept-by-handler")).unwrap();
        assert!(recycle(&first, None));
        assert!(checkout(&d.join("b.tmp"), 3).is_none());
        assert_eq!(std::fs::read(d.join("kept-by-handler")).unwrap(), b"one");
        done(&d);
    }

    #[test]
    fn a_persisted_file_is_left_alone() {
        let d = dir("persisted");
        let first = upload(&d, "a.tmp", b"keep");
        std::fs::rename(&first, d.join("saved")).unwrap();
        assert!(recycle(&first, None), "nothing to do: the path is gone");
        assert_eq!(std::fs::read(d.join("saved")).unwrap(), b"keep");
        assert!(checkout(&d.join("b.tmp"), 1).is_none());
        done(&d);
    }

    #[test]
    fn a_kept_file_holds_its_budget_until_reused_or_evicted() {
        let d = dir("budget");
        let budget = SpoolBudget::new(1000);
        let mut lease = budget.lease();
        assert!(lease.try_grow(600));
        assert!(recycle(&upload(&d, "a.tmp", &[1; 600]), Some(lease)));
        assert_eq!(budget.used(), 600, "kept, still counted");
        assert!(checkout(&d.join("b.tmp"), 600).is_some());
        assert_eq!(budget.used(), 0, "reused: the new upload claims its own");
        std::fs::remove_file(d.join("b.tmp")).unwrap();

        let mut lease = budget.lease();
        assert!(lease.try_grow(600));
        assert!(recycle(&upload(&d, "c.tmp", &[1; 600]), Some(lease)));
        assert!(evict(&d));
        assert_eq!(budget.used(), 0);
        assert_eq!(std::fs::read_dir(&d).unwrap().count(), 0);
        assert!(!evict(&d), "nothing left to free");
        done(&d);
    }

    #[test]
    fn the_pool_is_bounded() {
        let d = dir("bounded");
        for i in 0..MAX_FILES + 3 {
            let p = upload(&d, &format!("{i}.tmp"), b"x");
            if !recycle(&p, None) {
                std::fs::remove_file(&p).unwrap();
            }
        }
        assert!(std::fs::read_dir(&d).unwrap().count() <= MAX_FILES);
        done(&d);
    }
}
