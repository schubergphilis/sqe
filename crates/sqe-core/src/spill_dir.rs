//! Spill directory preparation shared by the coordinator and the worker (#757).
//!
//! DataFusion's `DiskManager` writes spill files 0600, but inside a
//! `datafusion-XXXX` directory created with the process umask, under the
//! configured `spill_dir`. The default `spill_dir` lives in shared `/tmp`, and
//! several SQE processes on one host may share it, so:
//!
//! - the root is made owner-only (0700), and refused when another user owns it;
//! - each process gets its own `sqe-<pid>-<nonce>` subdirectory (0700) that it
//!   guards with an exclusive lock on `<subdir>/.lock`, held for the life of
//!   the process. DataFusion is pointed at the subdirectory, not the root;
//! - at startup, `sqe-*` subdirectories whose lock can be taken belong to dead
//!   processes and are removed. A locked one belongs to a live sibling and is
//!   left alone, however long it has been idle;
//! - legacy `datafusion-*` directories directly in the root (left by older
//!   versions, which had no lock) are removed after [`SPILL_ORPHAN_TTL`].
//!
//! A sweeper keeps the lock it took until the directory is gone, and a process
//! that loses a creation race (its new subdirectory swept before it could lock
//! it) retries under a fresh name.

use std::fs::{File, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, SystemTime};

use tracing::{info, warn};

/// Age after which a legacy `datafusion-*` directory in the spill root counts
/// as orphaned. Only used for directories without a lock file: those written
/// by versions before the per-process subdirectory. A live DataFusion
/// directory's mtime moves whenever it creates or removes a spill file, so
/// this must stay far above any query's lifetime.
pub const SPILL_ORPHAN_TTL: Duration = Duration::from_secs(24 * 60 * 60);

/// Directory name prefix DataFusion's `DiskManager` uses for its own spill
/// directory (legacy layout).
const DATAFUSION_DIR_PREFIX: &str = "datafusion-";
/// Prefix of the per-process subdirectory this module creates.
const PROCESS_DIR_PREFIX: &str = "sqe-";
/// Lock file inside a per-process subdirectory.
const LOCK_FILE: &str = ".lock";

/// Process-lifetime lock files. Dropping a `File` releases its lock, so the
/// handles are parked here and never removed.
static HELD_LOCKS: Mutex<Vec<File>> = Mutex::new(Vec::new());

static NEXT_SUFFIX: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// What the orphan sweep did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SweepReport {
    /// Orphaned directories removed.
    pub removed: usize,
    /// Orphaned directories that could not be removed (logged at `warn!`).
    pub failed: usize,
}

/// A prepared spill directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedSpillDir {
    /// This process's private, locked subdirectory: pass it to
    /// `with_temp_file_path`.
    pub path: PathBuf,
    /// The startup orphan sweep of the root.
    pub sweep: SweepReport,
}

/// Create `root` if missing, make it owner-only (0700 on unix), create and
/// lock this process's `sqe-<pid>-<nonce>` subdirectory, and sweep orphans
/// (see the module docs). `legacy_ttl` applies to lock-less directories only.
///
/// On unix a root owned by another user is an error and is left untouched: it
/// could be a pre-planted path in a shared `/tmp`.
pub fn prepare_spill_dir(root: &Path, legacy_ttl: Duration) -> anyhow::Result<PreparedSpillDir> {
    std::fs::create_dir_all(root)
        .map_err(|e| anyhow::anyhow!("failed to create spill_dir '{}': {e}", root.display()))?;
    #[cfg(unix)]
    secure_dir(root)?;

    // A process starting at the same moment may sweep our subdirectory
    // between its creation and our lock; it then holds the lock or has removed
    // the directory, so retry under a fresh name.
    let mut attempt = 1;
    let (path, lock) = loop {
        match create_process_dir(root) {
            Ok(created) => break created,
            Err(e) if attempt < 5 => {
                warn!(error = %e, attempt, "retrying spill subdirectory creation");
                attempt += 1;
            }
            Err(e) => return Err(e),
        }
    };
    HELD_LOCKS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .push(lock);

    let own_name = path.file_name().map(|n| n.to_os_string());
    let sweep = sweep_orphans(root, own_name.as_deref(), legacy_ttl);
    Ok(PreparedSpillDir { path, sweep })
}

fn unique_suffix() -> String {
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    // The counter keeps names unique across threads of one process when the
    // clock is coarse (several runtimes are built concurrently in tests).
    let seq = NEXT_SUFFIX.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!("{}-{nanos:x}-{seq}", std::process::id())
}

/// Create a new owner-only subdirectory of `root` and lock its `.lock` file.
fn create_process_dir(root: &Path) -> anyhow::Result<(PathBuf, File)> {
    let path = root.join(format!("{PROCESS_DIR_PREFIX}{}", unique_suffix()));
    // `create_dir`, not `create_dir_all`: the name must be new.
    std::fs::create_dir(&path).map_err(|e| {
        anyhow::anyhow!(
            "failed to create spill subdirectory '{}': {e}",
            path.display()
        )
    })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700))
            .map_err(|e| anyhow::anyhow!("failed to set '{}' to 0700: {e}", path.display()))?;
    }
    let lock_path = path.join(LOCK_FILE);
    let lock = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&lock_path)
        .map_err(|e| anyhow::anyhow!("failed to create '{}': {e}", lock_path.display()))?;
    lock.try_lock()
        .map_err(|e| anyhow::anyhow!("failed to lock '{}': {e}", lock_path.display()))?;
    // A sweeper may have claimed, removed and released the directory between
    // the `create_new` and our lock; the lock then succeeds on an unlinked
    // file. Only a lock file still at its path is ours to keep.
    if !lock_is_at_path(&lock, &lock_path) {
        anyhow::bail!(
            "spill subdirectory '{}' was removed while it was being locked",
            path.display()
        );
    }
    Ok((path, lock))
}

/// Whether `file` is still the file at `path` (not unlinked or replaced).
fn lock_is_at_path(file: &File, path: &Path) -> bool {
    let (Ok(held), Ok(at_path)) = (file.metadata(), std::fs::symlink_metadata(path)) else {
        return false;
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        held.dev() == at_path.dev() && held.ino() == at_path.ino()
    }
    #[cfg(not(unix))]
    {
        let _ = held;
        at_path.is_file()
    }
}

/// The uid that owns a file this process creates in `dir`, i.e. the effective
/// uid, learned without a libc dependency. `create_new` (O_EXCL) fails on any
/// existing entry and never follows a symlink, so a name planted by another
/// user in a shared directory cannot redirect the open. Any error is `None`.
#[cfg(unix)]
fn probe_uid(dir: &Path, name: &str) -> Option<u32> {
    use std::os::unix::fs::MetadataExt;

    let probe = dir.join(name);
    let uid = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&probe)
        .and_then(|f| f.metadata())
        .ok()
        .map(|m| m.uid());
    if uid.is_some() {
        let _ = std::fs::remove_file(&probe);
    }
    uid
}

#[cfg(unix)]
fn secure_dir(dir: &Path) -> anyhow::Result<()> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    // `create_dir_all` follows a symlink to a directory; judge the target.
    let meta = std::fs::metadata(dir)
        .map_err(|e| anyhow::anyhow!("failed to stat spill_dir '{}': {e}", dir.display()))?;
    // A directory this process cannot create a file in, or whose owner differs
    // from ours, is someone else's.
    let probe = probe_uid(dir, &format!(".sqe-owner-probe-{}", unique_suffix()));
    if probe != Some(meta.uid()) {
        anyhow::bail!(
            "spill_dir '{}' is owned by another user (uid {}); refusing to use it",
            dir.display(),
            meta.uid()
        );
    }
    if meta.permissions().mode() & 0o777 != 0o700 {
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700)).map_err(|e| {
            anyhow::anyhow!("failed to set spill_dir '{}' to 0700: {e}", dir.display())
        })?;
    }
    Ok(())
}

/// Whether the directory is older than `ttl` by mtime.
fn older_than(meta: &std::fs::Metadata, now: SystemTime, ttl: Duration) -> bool {
    meta.modified()
        .ok()
        .and_then(|m| now.duration_since(m).ok())
        .is_some_and(|age| age > ttl)
}

/// Try to claim `dir` as an orphan by taking its lock. The outer `None` means
/// there is no lock file (or it cannot be opened); `Some(None)` means a live
/// process holds it (or the lock state is unknown); `Some(Some(file))` is the
/// claim, which the caller keeps until the directory is removed so that a
/// starting process cannot lock it halfway through the removal.
fn claim_orphan(dir: &Path) -> Option<Option<File>> {
    let file = OpenOptions::new()
        .read(true)
        .open(dir.join(LOCK_FILE))
        .ok()?;
    match file.try_lock() {
        Ok(()) => Some(Some(file)),
        Err(TryLockError::WouldBlock | TryLockError::Error(_)) => Some(None),
    }
}

fn sweep_orphans(
    root: &Path,
    own_name: Option<&std::ffi::OsStr>,
    legacy_ttl: Duration,
) -> SweepReport {
    let mut report = SweepReport::default();
    let entries = match std::fs::read_dir(root) {
        Ok(entries) => entries,
        Err(e) => {
            warn!(path = %root.display(), error = %e, "cannot list spill_dir for orphan sweep");
            return report;
        }
    };
    let now = SystemTime::now();
    for entry in entries.flatten() {
        let name = entry.file_name();
        if Some(name.as_os_str()) == own_name {
            continue;
        }
        let name_str = name.to_string_lossy();
        let is_process_dir = name_str.starts_with(PROCESS_DIR_PREFIX);
        let is_legacy_dir = name_str.starts_with(DATAFUSION_DIR_PREFIX);
        if !is_process_dir && !is_legacy_dir {
            continue;
        }
        let path = entry.path();
        // `symlink_metadata`: never follow a link out of the spill root.
        let meta = match std::fs::symlink_metadata(&path) {
            Ok(m) => m,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => {
                warn!(path = %path.display(), error = %e, "cannot stat spill orphan candidate");
                report.failed += 1;
                continue;
            }
        };
        if !meta.is_dir() {
            continue;
        }
        // A per-process directory is orphaned when its lock is free. Without
        // a lock file (legacy layout, or a sibling mid-creation) fall back to
        // the mtime rule.
        let claim = match is_process_dir.then(|| claim_orphan(&path)).flatten() {
            Some(Some(claim)) => Some(claim),
            Some(None) => continue,
            None if older_than(&meta, now, legacy_ttl) => None,
            None => continue,
        };
        let removed = std::fs::remove_dir_all(&path);
        drop(claim);
        match removed {
            Ok(()) => report.removed += 1,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                warn!(path = %path.display(), error = %e, "failed to remove orphaned spill directory");
                report.failed += 1;
            }
        }
    }
    if report.removed > 0 {
        info!(
            path = %root.display(),
            removed = report.removed,
            "removed orphaned spill directories"
        );
    }
    report
}

#[cfg(test)]
mod tests {
    use super::*;

    fn backdate(path: &Path, age: Duration) {
        let f = std::fs::File::open(path).expect("open dir");
        f.set_times(std::fs::FileTimes::new().set_modified(SystemTime::now() - age))
            .expect("set mtime");
    }

    // #757
    // A missing root is created 0700, a pre-existing 0755 root is tightened, and the per-process subdirectory is 0700 under it.
    #[cfg(unix)]
    #[test]
    fn spill_dir_is_created_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        let tmp = tempfile::tempdir().unwrap();

        let fresh = tmp.path().join("a").join("spill");
        let prepared = prepare_spill_dir(&fresh, SPILL_ORPHAN_TTL).unwrap();
        assert_eq!(mode(&fresh), 0o700, "fresh root");
        assert_eq!(mode(&prepared.path), 0o700, "process subdir");
        assert_eq!(prepared.path.parent().unwrap(), fresh);

        let existing = tmp.path().join("existing");
        std::fs::create_dir(&existing).unwrap();
        std::fs::set_permissions(&existing, std::fs::Permissions::from_mode(0o755)).unwrap();
        prepare_spill_dir(&existing, SPILL_ORPHAN_TTL).unwrap();
        assert_eq!(mode(&existing), 0o700, "existing root");
    }

    // #757
    // Backdated legacy `datafusion-*` dirs are swept by TTL; fresh, wrong-prefix and symlinked entries survive.
    #[test]
    fn orphaned_datafusion_dirs_past_the_ttl_are_removed() {
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let spill = root.path().join("spill");
        std::fs::create_dir(&spill).unwrap();
        let age = Duration::from_secs(48 * 60 * 60);

        let old = spill.join("datafusion-old");
        std::fs::create_dir(&old).unwrap();
        std::fs::write(old.join("spill.arrow"), b"x").unwrap();
        backdate(&old, age);
        let fresh = spill.join("datafusion-new");
        std::fs::create_dir(&fresh).unwrap();
        let wrong = spill.join("keep-me-old");
        std::fs::create_dir(&wrong).unwrap();
        backdate(&wrong, age);
        #[cfg(unix)]
        std::os::unix::fs::symlink(outside.path(), spill.join("datafusion-link")).unwrap();

        let prepared = prepare_spill_dir(&spill, SPILL_ORPHAN_TTL).unwrap();

        assert_eq!(prepared.sweep.removed, 1);
        assert!(!old.exists());
        assert!(fresh.exists());
        assert!(wrong.exists());
        #[cfg(unix)]
        assert!(spill.join("datafusion-link").symlink_metadata().is_ok());
        assert!(outside.path().exists());
    }

    // #757
    // A `sqe-*` dir whose `.lock` is held by a live file is kept however old; one with a free lock is removed even when fresh.
    #[test]
    fn locked_process_dirs_survive_and_unlocked_ones_are_swept() {
        let tmp = tempfile::tempdir().unwrap();
        let spill = tmp.path().join("spill");
        std::fs::create_dir(&spill).unwrap();

        let live = spill.join("sqe-1-live");
        std::fs::create_dir(&live).unwrap();
        let held = File::create(live.join(LOCK_FILE)).unwrap();
        held.try_lock().unwrap();
        backdate(&live, Duration::from_secs(10 * 24 * 60 * 60));

        let dead = spill.join("sqe-2-dead");
        std::fs::create_dir(&dead).unwrap();
        File::create(dead.join(LOCK_FILE)).unwrap();
        std::fs::write(dead.join("spill.arrow"), b"x").unwrap();

        let prepared = prepare_spill_dir(&spill, SPILL_ORPHAN_TTL).unwrap();

        assert!(live.exists(), "live sibling's dir must survive");
        assert!(!dead.exists(), "dead process's dir must be removed");
        assert_eq!(prepared.sweep.removed, 1);
        assert!(prepared.path.exists(), "own dir must survive its own sweep");
        drop(held);
    }

    // #757
    // A planted symlink at the owner-probe path is never opened or truncated: the target file stays intact.
    #[cfg(unix)]
    #[test]
    fn owner_probe_does_not_follow_a_planted_symlink() {
        let tmp = tempfile::tempdir().unwrap();
        let victim = tmp.path().join("victim");
        std::fs::write(&victim, b"precious").unwrap();
        let dir = tmp.path().join("shared");
        std::fs::create_dir(&dir).unwrap();
        std::os::unix::fs::symlink(&victim, dir.join(".sqe-owner-probe-x")).unwrap();

        assert_eq!(probe_uid(&dir, ".sqe-owner-probe-x"), None);
        assert_eq!(std::fs::read(&victim).unwrap(), b"precious");
    }

    // #757
    // A lock taken on a file a sweeper already unlinked or replaced is not ours: creation must retry.
    #[test]
    fn a_lock_on_an_unlinked_file_is_rejected() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join(LOCK_FILE);
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();
        assert!(lock_is_at_path(&file, &path));

        std::fs::remove_file(&path).unwrap();
        assert!(!lock_is_at_path(&file, &path), "unlinked");

        std::fs::write(&path, b"").unwrap();
        #[cfg(unix)]
        assert!(!lock_is_at_path(&file, &path), "replaced by another file");
    }
}
