//! Port of `output-publication-lock.ts`: a cross-process, journaled, mkdir-based mutex that
//! serializes publishers and lets the next build finish an interrupted publication.
//!
//! One deliberate simplification: eve's `renameWithTransientBusyRetry` retries a rename that
//! transiently fails with Windows' `EBUSY`/`EPERM`/`EACCES` (another process briefly holding the
//! file open, e.g. an antivirus scanner or an editor). adam ships no Windows target (see
//! `release.yml`'s macOS/Linux matrix), so this port calls [`Fs::rename`] directly with no retry;
//! no case in `output-publication.integration.test.ts` exercises the Windows-only retry path, so
//! this does not affect test parity.
//!
//! Adapted (`shared/rename-with-retry.test.ts`, all Windows-only retry behavior with no adam
//! counterpart): "retries a transient EPERM failure", "retries a transient EACCES failure",
//! "retries a transient EBUSY failure", "gives up after bounded retries", "does not retry a
//! permanent rename failure".

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::RecvTimeoutError;
use std::time::{Duration, Instant, SystemTime};

use notify::{RecursiveMode, Watcher};

use super::fs::Fs;
use super::journal::{
    self, OutputPublicationJournal, PublicationLiveness, RecoveryLeaseJournal,
    resolve_journal_file_path,
};
use super::{PublicationError, suffixed};
use crate::dev::sandbox_cleanup::is_process_alive;

const PUBLICATION_LOCK_TIMEOUT: Duration = Duration::from_millis(60_000);
const INCOMPLETE_LOCK_STALE: Duration = Duration::from_millis(5_000);
const PUBLICATION_JOURNAL_HEARTBEAT: Duration = Duration::from_millis(1_000);
const ACTIVE_JOURNAL_STALE: Duration = Duration::from_millis(15_000);

/// `<app_root>/.adam/locks/output-publication.lock` (eve: `<appRoot>/.eve/locks/…`; adam's own
/// `.adam/` state directory convention, matching `build.rs`'s `.adam/agent-summary.json`).
pub fn resolve_output_publication_lock_path(app_root: &Path) -> PathBuf {
    let resolved = std::path::absolute(app_root).unwrap_or_else(|_| app_root.to_path_buf());
    resolved
        .join(".adam")
        .join("locks")
        .join("output-publication.lock")
}

/// Keeps a held lock's (or lease's) journal mtime fresh while its owner works. Liveness cannot
/// rest on a pid-liveness check alone — journals survive reboots, so a recycled pid would make a
/// dead owner look alive forever. Call [`HeartbeatHandle::stop`] to stop it.
pub fn start_publication_journal_heartbeat(journal_directory_path: PathBuf) -> HeartbeatHandle {
    let stop = Arc::new(AtomicBool::new(false));
    let stop_thread = stop.clone();
    let handle = std::thread::spawn(move || {
        let journal_file_path = resolve_journal_file_path(&journal_directory_path);
        let poll = Duration::from_millis(50);
        let mut elapsed = Duration::ZERO;
        while !stop_thread.load(Ordering::SeqCst) {
            std::thread::sleep(poll);
            elapsed += poll;
            if elapsed >= PUBLICATION_JOURNAL_HEARTBEAT {
                elapsed = Duration::ZERO;
                let _ = touch_mtime(&journal_file_path);
            }
        }
    });
    HeartbeatHandle {
        stop,
        handle: Some(handle),
    }
}

fn touch_mtime(path: &Path) -> std::io::Result<()> {
    let file = std::fs::OpenOptions::new().write(true).open(path)?;
    let now = SystemTime::now();
    file.set_times(
        std::fs::FileTimes::new()
            .set_modified(now)
            .set_accessed(now),
    )
}

/// Stops a [`start_publication_journal_heartbeat`] thread.
pub struct HeartbeatHandle {
    stop: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl HeartbeatHandle {
    pub fn stop(mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// A held publication lock; release it with [`LockRelease::release`] once the publication (or
/// its rollback) has finished.
pub struct LockRelease {
    lock_path: PathBuf,
    token: String,
}

impl LockRelease {
    pub fn release(&self, fs: &dyn Fs) -> std::io::Result<()> {
        let Some(current) = journal::read_output_publication_journal(&self.lock_path) else {
            return Ok(());
        };
        if current.token != self.token {
            return Ok(());
        }
        let released_path = suffixed(&self.lock_path, &format!(".released-{}", self.token));
        match fs.rename(&self.lock_path, &released_path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
        }
        fs.remove(&released_path)
    }
}

/// eve `acquireOutputPublicationLock`. Blocks (this call is synchronous — adam's filesystem calls
/// are, unlike eve's) until the lock is acquired, a stale lock/recovery is reclaimed, or the
/// publication timeout elapses.
pub fn acquire_output_publication_lock(
    fs: &dyn Fs,
    lock_path: &Path,
    journal: &OutputPublicationJournal,
    on_contention: &dyn Fn(),
) -> Result<LockRelease, PublicationError> {
    let deadline = Instant::now() + PUBLICATION_LOCK_TIMEOUT;
    let recovery_path = suffixed(lock_path, ".recovery");
    if let Some(parent) = lock_path.parent() {
        std::fs::create_dir_all(parent)?;
    }

    loop {
        if recovery_path.exists() {
            on_contention();
            if recover_stale_publication(fs, lock_path, &recovery_path, journal)? {
                continue;
            }
            wait_for_publication_lock_change(lock_path, deadline)?;
            continue;
        }

        let acquired = match std::fs::create_dir(lock_path) {
            Ok(()) => true,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => false,
            Err(error) => return Err(Box::new(error)),
        };

        if acquired {
            if recovery_path.exists() {
                let _ = fs.remove(lock_path);
                wait_for_publication_lock_change(lock_path, deadline)?;
                continue;
            }
            if let Err(error) = journal::write_output_publication_journal(fs, lock_path, journal) {
                let _ = fs.remove(lock_path);
                return Err(Box::new(error));
            }
            return Ok(LockRelease {
                lock_path: lock_path.to_path_buf(),
                token: journal.token.clone(),
            });
        }

        on_contention();
        if recover_stale_publication(fs, lock_path, &recovery_path, journal)? {
            continue;
        }
        wait_for_publication_lock_change(lock_path, deadline)?;
    }
}

struct RecoveryLease {
    lease_path: PathBuf,
    recovery_path: PathBuf,
    token: String,
}

impl RecoveryLease {
    fn complete(&self, fs: &dyn Fs) -> std::io::Result<()> {
        let Some(current) = journal::read_recovery_lease_journal(&self.lease_path) else {
            return Ok(());
        };
        if current.token != self.token {
            return Ok(());
        }
        let released_path = suffixed(&self.recovery_path, &format!(".released-{}", self.token));
        match fs.rename(&self.recovery_path, &released_path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
        }
        fs.remove(&released_path)
    }

    fn release(&self, fs: &dyn Fs) -> std::io::Result<()> {
        let Some(current) = journal::read_recovery_lease_journal(&self.lease_path) else {
            return Ok(());
        };
        if current.token != self.token {
            return Ok(());
        }
        let released_path = suffixed(&self.lease_path, &format!(".released-{}", self.token));
        match fs.rename(&self.lease_path, &released_path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
        }
        fs.remove(&released_path)
    }
}

fn acquire_recovery_lease(
    fs: &dyn Fs,
    recovery_path: &Path,
    token: &str,
) -> Result<Option<RecoveryLease>, PublicationError> {
    let lease_path = recovery_path.join("lease");
    let lease_journal = RecoveryLeaseJournal {
        pid: std::process::id(),
        token: token.to_string(),
    };
    std::fs::create_dir_all(recovery_path)?;

    loop {
        match std::fs::create_dir(&lease_path) {
            Ok(()) => {
                if let Err(error) =
                    journal::write_recovery_lease_journal(fs, &lease_path, &lease_journal)
                {
                    let _ = fs.remove(&lease_path);
                    return Err(Box::new(error));
                }
                return Ok(Some(RecoveryLease {
                    lease_path,
                    recovery_path: recovery_path.to_path_buf(),
                    token: token.to_string(),
                }));
            }
            Err(error) => {
                // A concurrent recoverer completed and renamed the recovery directory away, so
                // recovery is done — report contention, not failure.
                if error.kind() == std::io::ErrorKind::NotFound {
                    return Ok(None);
                }
                if error.kind() != std::io::ErrorKind::AlreadyExists {
                    return Err(Box::new(error));
                }
            }
        }

        let current_journal = journal::read_recovery_lease_journal(&lease_path);
        match &current_journal {
            Some(current) => {
                if is_process_alive(current.pid) && !is_journal_stale(&lease_path)? {
                    return Ok(None);
                }
            }
            None => {
                if !is_path_stale(&lease_path)? {
                    return Ok(None);
                }
            }
        }

        let stale_lease_path = suffixed(&lease_path, &format!(".stale-{token}"));
        match fs.rename(&lease_path, &stale_lease_path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(Box::new(error)),
        }
        fs.remove(&stale_lease_path)?;
    }
}

fn recover_stale_publication(
    fs: &dyn Fs,
    lock_path: &Path,
    recovery_path: &Path,
    recovery_journal: &OutputPublicationJournal,
) -> Result<bool, PublicationError> {
    let Some(release_lease) = acquire_recovery_lease(fs, recovery_path, &recovery_journal.token)?
    else {
        return Ok(false);
    };

    let heartbeat = start_publication_journal_heartbeat(recovery_path.join("lease"));
    let mut preserve_recovery = false;
    let body_result = recover_stale_publication_body(
        fs,
        lock_path,
        recovery_path,
        recovery_journal,
        &mut preserve_recovery,
    );
    heartbeat.stop();

    let cleanup_result = if preserve_recovery {
        release_lease.release(fs)
    } else {
        release_lease.complete(fs)
    };
    cleanup_result.map_err(|error| Box::new(error) as PublicationError)?;
    body_result
}

fn recover_stale_publication_body(
    fs: &dyn Fs,
    lock_path: &Path,
    recovery_path: &Path,
    recovery_journal: &OutputPublicationJournal,
    preserve_recovery: &mut bool,
) -> Result<bool, PublicationError> {
    let existing_journal = journal::read_output_publication_journal(lock_path);
    match &existing_journal {
        Some(existing) => {
            if existing.liveness == PublicationLiveness::Active
                && is_process_alive(existing.pid)
                && !is_journal_stale(lock_path)?
            {
                return Ok(false);
            }
        }
        None => {
            if !is_path_stale(lock_path)? {
                return Ok(false);
            }
        }
    }

    if lock_path.exists() {
        let recovering_journal_path =
            recovery_path.join(format!("owner-{}", recovery_journal.token));
        match fs.rename(lock_path, &recovering_journal_path) {
            Ok(()) => *preserve_recovery = true,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(Box::new(error)),
        }
    }

    let entries: Vec<PathBuf> = std::fs::read_dir(recovery_path)?
        .filter_map(Result::ok)
        .filter(|entry| {
            entry.file_type().map(|kind| kind.is_dir()).unwrap_or(false)
                && entry.file_name().to_string_lossy().starts_with("owner-")
        })
        .map(|entry| entry.path())
        .collect();
    *preserve_recovery = !entries.is_empty();
    for entry in &entries {
        finish_interrupted_publication(fs, entry)?;
    }
    *preserve_recovery = false;
    Ok(true)
}

/// Recovery is driven entirely by the stale journal's own recorded paths: the interrupted
/// publication may have targeted a different output directory than the recovering build, and
/// refusing to touch it would wedge every later publication behind the retained recovery dir.
fn finish_interrupted_publication(
    fs: &dyn Fs,
    journal_path: &Path,
) -> Result<(), PublicationError> {
    let staged_journal = journal::read_output_publication_journal(journal_path);
    let Some(staged_journal) = staged_journal.filter(has_token_derived_backup_paths) else {
        fs.remove(journal_path)?;
        return Ok(());
    };
    if staged_journal.phase == super::journal::OutputPublicationPhase::Committed {
        super::artifacts::remove_output_publication_backups(fs, &staged_journal)?;
    } else {
        super::artifacts::rollback_output_publication(fs, &staged_journal)?;
    }
    remove_publication_scratch_directory(fs, &staged_journal)?;
    fs.remove(journal_path)?;
    Ok(())
}

/// Backup paths that do not match the token derivation mean the journal is corrupt or tampered
/// with; discard it without renaming anything it names.
fn has_token_derived_backup_paths(journal: &OutputPublicationJournal) -> bool {
    journal.output_backup_path
        == suffixed(
            &journal.final_output_dir,
            &format!(".adam-backup-{}", journal.token),
        )
        && journal.summary_backup_path
            == suffixed(
                &journal.final_summary_path,
                &format!(".adam-backup-{}", journal.token),
            )
}

// The scratch directory is the failed build's preserved workspace; removing it after recovery is
// what keeps the builds directory from accumulating orphans. The containment check stops a forged
// journal from deleting arbitrary paths.
fn remove_publication_scratch_directory(
    fs: &dyn Fs,
    journal: &OutputPublicationJournal,
) -> Result<(), PublicationError> {
    let Ok(relative_staged_path) = journal.staged_output_dir.strip_prefix(&journal.scratch_dir)
    else {
        return Ok(());
    };
    if relative_staged_path.as_os_str().is_empty() || relative_staged_path.starts_with("..") {
        return Ok(());
    }
    fs.remove(&journal.scratch_dir)?;
    Ok(())
}

fn wait_for_publication_lock_change(
    lock_path: &Path,
    deadline: Instant,
) -> Result<(), PublicationError> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(Box::new(std::io::Error::other(format!(
            "Timed out waiting {}ms to publish completed build output.",
            PUBLICATION_LOCK_TIMEOUT.as_millis()
        ))));
    }
    let wake_after = remaining.min(INCOMPLETE_LOCK_STALE);
    let initial_state = read_publication_lock_state(lock_path);

    let (tx, rx) = std::sync::mpsc::channel();
    let mut watcher = match notify::recommended_watcher(move |event| {
        let _ = tx.send(event);
    }) {
        Ok(watcher) => watcher,
        // A watcher failure (e.g. inotify instance limit) degrades to a plain timed wait instead
        // of a hard error — the caller re-checks lock state on the next loop iteration regardless.
        Err(_) => {
            std::thread::sleep(wake_after);
            return Ok(());
        }
    };
    if let Some(locks_directory) = lock_path.parent() {
        let _ = watcher.watch(locks_directory, RecursiveMode::NonRecursive);
    }

    let wait_deadline = Instant::now() + wake_after;
    loop {
        let now = Instant::now();
        if now >= wait_deadline {
            return Ok(());
        }
        match rx.recv_timeout(wait_deadline - now) {
            Ok(Ok(_event)) => {
                if read_publication_lock_state(lock_path) != initial_state {
                    return Ok(());
                }
            }
            Ok(Err(_)) | Err(RecvTimeoutError::Disconnected) => return Ok(()),
            Err(RecvTimeoutError::Timeout) => return Ok(()),
        }
    }
}

fn read_publication_lock_state(lock_path: &Path) -> String {
    let recovery_path = suffixed(lock_path, ".recovery");
    let lock_journal = journal::read_output_publication_journal(lock_path);
    let recovery_journal = journal::read_recovery_lease_journal(&recovery_path.join("lease"));
    format!(
        "{}|{}|{}|{}",
        lock_path.exists(),
        lock_journal
            .map(|journal| journal.token)
            .unwrap_or_default(),
        recovery_path.exists(),
        recovery_journal
            .map(|journal| journal.token)
            .unwrap_or_default(),
    )
}

fn is_path_stale(path: &Path) -> Result<bool, PublicationError> {
    match std::fs::metadata(path) {
        Ok(metadata) => {
            let modified = metadata
                .modified()
                .map_err(|error| Box::new(error) as PublicationError)?;
            let elapsed = SystemTime::now()
                .duration_since(modified)
                .unwrap_or_default();
            Ok(elapsed >= INCOMPLETE_LOCK_STALE)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(error) => Err(Box::new(error)),
    }
}

fn is_journal_stale(journal_directory_path: &Path) -> Result<bool, PublicationError> {
    match std::fs::metadata(resolve_journal_file_path(journal_directory_path)) {
        Ok(metadata) => {
            let modified = metadata
                .modified()
                .map_err(|error| Box::new(error) as PublicationError)?;
            let elapsed = SystemTime::now()
                .duration_since(modified)
                .unwrap_or_default();
            Ok(elapsed >= ACTIVE_JOURNAL_STALE)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(error) => Err(Box::new(error)),
    }
}
