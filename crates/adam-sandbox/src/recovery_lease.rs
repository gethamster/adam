//! Cross-process recovery lease and journal heartbeat
//! (`internal/application/output-publication-lock.ts`'s `acquireRecoveryLease` and
//! `startPublicationJournalHeartbeat`; only those two generic primitives, not the whole
//! output-publication lock).
//!
//! `adam-cli/src/output_publication/lock.rs` already ports the same eve file for output
//! publication, but `adam-cli` depends on `adam-sandbox` (not the other way), so this module
//! cannot reuse that port without an inverted, cross-cutting dependency. This is a second,
//! narrower port of the same two functions, scoped to what `development_lazy_prewarm` in
//! `adam-runtime` needs: a durable "who is preparing this generation" lease.
//!
//! Reuses [`PrewarmLockClock`] (from [`crate::template_prewarm_lock`]) for clock/sleep
//! injection, like that sibling generic mkdir-based lock — `clippy.toml`'s `disallowed-methods`
//! bans raw `SystemTime::now`/`tokio::time::sleep` workspace-wide, not just in workflow bodies.
//! One deliberate deviation from eve and from `adam-cli`'s port: the staleness thresholds and the
//! heartbeat interval are parameters ([`RecoveryLeaseTiming`]) instead of hardcoded constants, so
//! tests can exercise heartbeat-keeps-a-lease-fresh and staleness-recovery scenarios with
//! millisecond real sleeps instead of eve's real 15s/60s windows.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime};

use serde::{Deserialize, Serialize};
use tokio::task::JoinHandle;

use crate::template_prewarm_lock::PrewarmLockClock;

/// Staleness thresholds and heartbeat cadence for [`acquire_recovery_lease`] and
/// [`start_publication_journal_heartbeat`]. [`RecoveryLeaseTiming::default`] matches eve's
/// hardcoded constants.
#[derive(Clone, Copy, Debug)]
pub struct RecoveryLeaseTiming {
    /// How often a live heartbeat re-touches the journal's mtime.
    pub heartbeat_interval: Duration,
    /// A lease directory with no readable journal is stale once its own mtime is at least this
    /// old (`INCOMPLETE_LOCK_STALE_MS`).
    pub incomplete_lock_stale: Duration,
    /// A lease with a readable journal is stale once the journal's mtime is at least this old
    /// (`ACTIVE_JOURNAL_STALE_MS`).
    pub active_journal_stale: Duration,
}

impl Default for RecoveryLeaseTiming {
    fn default() -> Self {
        Self {
            heartbeat_interval: Duration::from_millis(1_000),
            incomplete_lock_stale: Duration::from_millis(5_000),
            active_journal_stale: Duration::from_millis(15_000),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct RecoveryLeaseJournal {
    pid: u32,
    token: String,
}

fn resolve_journal_file_path(journal_directory_path: &Path) -> PathBuf {
    journal_directory_path.join("owner.json")
}

fn suffixed(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(suffix);
    path.with_file_name(name)
}

async fn write_journal(path: &Path, journal: &RecoveryLeaseJournal) -> std::io::Result<()> {
    let file_path = resolve_journal_file_path(path);
    let body = format!("{}\n", serde_json::to_string_pretty(journal)?);
    let temp_path = suffixed(&file_path, ".tmp");
    tokio::fs::write(&temp_path, body).await?;
    tokio::fs::rename(&temp_path, &file_path).await
}

async fn read_journal(path: &Path) -> Option<RecoveryLeaseJournal> {
    let bytes = tokio::fs::read(resolve_journal_file_path(path))
        .await
        .ok()?;
    serde_json::from_slice(&bytes).ok()
}

async fn is_path_stale(
    path: &Path,
    threshold: Duration,
    clock: &dyn PrewarmLockClock,
) -> std::io::Result<bool> {
    match tokio::fs::metadata(path).await {
        Ok(metadata) => Ok(is_metadata_stale(&metadata, threshold, clock)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(error) => Err(error),
    }
}

async fn is_journal_stale(
    journal_directory_path: &Path,
    threshold: Duration,
    clock: &dyn PrewarmLockClock,
) -> std::io::Result<bool> {
    match tokio::fs::metadata(resolve_journal_file_path(journal_directory_path)).await {
        Ok(metadata) => Ok(is_metadata_stale(&metadata, threshold, clock)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(error) => Err(error),
    }
}

fn is_metadata_stale(
    metadata: &std::fs::Metadata,
    threshold: Duration,
    clock: &dyn PrewarmLockClock,
) -> bool {
    let modified = metadata.modified().unwrap_or(SystemTime::UNIX_EPOCH);
    clock.now().duration_since(modified).unwrap_or_default() >= threshold
}

#[cfg(unix)]
fn is_process_alive(pid: u32) -> bool {
    let Ok(pid) = libc::pid_t::try_from(pid) else {
        return false;
    };
    // SAFETY: signal 0 performs only the existence/permission check; no signal is sent.
    if unsafe { libc::kill(pid, 0) } == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

#[cfg(not(unix))]
fn is_process_alive(_pid: u32) -> bool {
    true
}

/// A held recovery lease. Call [`RecoveryLease::complete`] once the recovering work is fully
/// done, or [`RecoveryLease::release`] to give it up while preserving the recovery directory for
/// other owners still working inside it.
pub struct RecoveryLease {
    lease_path: PathBuf,
    recovery_path: PathBuf,
    token: String,
}

impl RecoveryLease {
    /// The directory a live heartbeat should keep touching
    /// (`startPublicationJournalHeartbeat(join(lockPath, "lease"))`).
    pub fn lease_path(&self) -> &Path {
        &self.lease_path
    }

    /// Fully releases the lease and removes the recovery directory it lives under.
    pub async fn complete(&self) -> std::io::Result<()> {
        let Some(current) = read_journal(&self.lease_path).await else {
            return Ok(());
        };
        if current.token != self.token {
            return Ok(());
        }
        let released_path = suffixed(&self.recovery_path, &format!(".released-{}", self.token));
        match tokio::fs::rename(&self.recovery_path, &released_path).await {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
        }
        tokio::fs::remove_dir_all(&released_path).await
    }

    /// Releases just the lease directory, preserving the recovery directory around it.
    pub async fn release(&self) -> std::io::Result<()> {
        let Some(current) = read_journal(&self.lease_path).await else {
            return Ok(());
        };
        if current.token != self.token {
            return Ok(());
        }
        let released_path = suffixed(&self.lease_path, &format!(".released-{}", self.token));
        match tokio::fs::rename(&self.lease_path, &released_path).await {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
        }
        tokio::fs::remove_dir_all(&released_path).await
    }
}

/// Acquires an exclusive recovery lease under `recovery_path`, reclaiming a stale one left by a
/// crashed owner. Returns `None` when another live owner holds it (contention, not failure).
pub async fn acquire_recovery_lease(
    recovery_path: &Path,
    token: &str,
    timing: &RecoveryLeaseTiming,
    clock: &dyn PrewarmLockClock,
) -> std::io::Result<Option<RecoveryLease>> {
    let lease_path = recovery_path.join("lease");
    let journal = RecoveryLeaseJournal {
        pid: std::process::id(),
        token: token.to_string(),
    };
    tokio::fs::create_dir_all(recovery_path).await?;

    loop {
        match tokio::fs::create_dir(&lease_path).await {
            Ok(()) => {
                if let Err(error) = write_journal(&lease_path, &journal).await {
                    let _ = tokio::fs::remove_dir_all(&lease_path).await;
                    return Err(error);
                }
                return Ok(Some(RecoveryLease {
                    lease_path,
                    recovery_path: recovery_path.to_path_buf(),
                    token: token.to_string(),
                }));
            }
            Err(error) => {
                // A concurrent recoverer completed and renamed the recovery directory away, so
                // recovery is already done — report contention, not failure.
                if error.kind() == std::io::ErrorKind::NotFound {
                    return Ok(None);
                }
                if error.kind() != std::io::ErrorKind::AlreadyExists {
                    return Err(error);
                }
            }
        }

        let current_journal = read_journal(&lease_path).await;
        match &current_journal {
            Some(current) => {
                if is_process_alive(current.pid)
                    && !is_journal_stale(&lease_path, timing.active_journal_stale, clock).await?
                {
                    return Ok(None);
                }
            }
            None => {
                if !is_path_stale(&lease_path, timing.incomplete_lock_stale, clock).await? {
                    return Ok(None);
                }
            }
        }

        let stale_lease_path = suffixed(&lease_path, &format!(".stale-{token}"));
        match tokio::fs::rename(&lease_path, &stale_lease_path).await {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        }
        tokio::fs::remove_dir_all(&stale_lease_path).await?;
    }
}

/// Stops a [`start_publication_journal_heartbeat`] task.
pub struct HeartbeatHandle {
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl HeartbeatHandle {
    /// Stops the heartbeat and waits for its task to exit.
    pub async fn stop(mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.handle.take() {
            let _ = handle.await;
        }
    }
}

/// Keeps a held lease's journal mtime fresh while its owner works. Liveness cannot rest on a
/// pid-liveness check alone: journals survive reboots, so a recycled pid would make a dead owner
/// look alive forever.
pub fn start_publication_journal_heartbeat(
    journal_directory_path: PathBuf,
    interval: Duration,
    clock: Arc<dyn PrewarmLockClock + Send + Sync>,
) -> HeartbeatHandle {
    let stop = Arc::new(AtomicBool::new(false));
    let stop_task = stop.clone();
    let handle = tokio::spawn(async move {
        let journal_file_path = resolve_journal_file_path(&journal_directory_path);
        while !stop_task.load(Ordering::SeqCst) {
            clock.sleep(interval).await;
            let now = clock.now();
            let _ = filetime_touch(&journal_file_path, now);
        }
    });
    HeartbeatHandle {
        stop,
        handle: Some(handle),
    }
}

fn filetime_touch(path: &Path, time: SystemTime) -> std::io::Result<()> {
    let file_time = filetime::FileTime::from_system_time(time);
    filetime::set_file_mtime(path, file_time)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::template_prewarm_lock::TokioPrewarmLockClock;

    fn fast_timing() -> RecoveryLeaseTiming {
        RecoveryLeaseTiming {
            heartbeat_interval: Duration::from_millis(15),
            incomplete_lock_stale: Duration::from_millis(40),
            active_journal_stale: Duration::from_millis(40),
        }
    }

    #[tokio::test]
    async fn acquires_and_completes_a_lease() {
        let dir = tempfile::tempdir().unwrap();
        let recovery_path = dir.path().join("recovery");
        let clock = TokioPrewarmLockClock;
        let lease = acquire_recovery_lease(&recovery_path, "token-a", &fast_timing(), &clock)
            .await
            .unwrap()
            .unwrap();
        assert!(lease.lease_path().exists());
        lease.complete().await.unwrap();
        assert!(!recovery_path.exists());
    }

    #[tokio::test]
    async fn reports_contention_for_a_live_owner() {
        let dir = tempfile::tempdir().unwrap();
        let recovery_path = dir.path().join("recovery");
        let clock = TokioPrewarmLockClock;
        let _lease = acquire_recovery_lease(&recovery_path, "token-a", &fast_timing(), &clock)
            .await
            .unwrap()
            .unwrap();
        let contended = acquire_recovery_lease(&recovery_path, "token-b", &fast_timing(), &clock)
            .await
            .unwrap();
        assert!(contended.is_none());
    }

    #[tokio::test]
    async fn a_live_heartbeat_keeps_a_lease_from_going_stale() {
        let dir = tempfile::tempdir().unwrap();
        let recovery_path = dir.path().join("recovery");
        let timing = fast_timing();
        let clock = TokioPrewarmLockClock;
        let lease = acquire_recovery_lease(&recovery_path, "token-a", &timing, &clock)
            .await
            .unwrap()
            .unwrap();
        let heartbeat = start_publication_journal_heartbeat(
            lease.lease_path().to_path_buf(),
            timing.heartbeat_interval,
            Arc::new(clock),
        );

        // Outlast the staleness threshold several times over while the heartbeat keeps touching
        // the journal; a live heartbeat must stop the lease from ever looking stale.
        clock.sleep(timing.active_journal_stale * 4).await;
        let contended = acquire_recovery_lease(&recovery_path, "token-b", &timing, &clock)
            .await
            .unwrap();
        assert!(contended.is_none());

        heartbeat.stop().await;
        lease.complete().await.unwrap();
    }

    #[tokio::test]
    async fn recovers_a_lease_left_by_a_dead_pid() {
        // A real short-lived child, reaped before the assertion, so its pid is guaranteed dead
        // (unlike a hardcoded pid, which could collide with a live process on a busy machine).
        let mut child = std::process::Command::new("true")
            .spawn()
            .expect("spawn a short-lived child");
        let dead_pid = child.id();
        child.wait().expect("reap the short-lived child");

        let dir = tempfile::tempdir().unwrap();
        let recovery_path = dir.path().join("recovery");
        let lease_path = recovery_path.join("lease");
        tokio::fs::create_dir_all(&lease_path).await.unwrap();
        write_journal(
            &lease_path,
            &RecoveryLeaseJournal {
                pid: dead_pid,
                token: "dead-owner".into(),
            },
        )
        .await
        .unwrap();

        let clock = TokioPrewarmLockClock;
        let recovered = acquire_recovery_lease(&recovery_path, "token-b", &fast_timing(), &clock)
            .await
            .unwrap();
        assert!(recovered.is_some());
    }

    #[tokio::test]
    async fn recovers_an_abandoned_lease_with_no_journal() {
        let dir = tempfile::tempdir().unwrap();
        let recovery_path = dir.path().join("recovery");
        let lease_path = recovery_path.join("lease");
        tokio::fs::create_dir_all(&lease_path).await.unwrap();
        let timing = fast_timing();
        TokioPrewarmLockClock
            .sleep(timing.incomplete_lock_stale * 2)
            .await;

        let clock = TokioPrewarmLockClock;
        let recovered = acquire_recovery_lease(&recovery_path, "token-b", &timing, &clock)
            .await
            .unwrap();
        assert!(recovered.is_some());
    }
}
