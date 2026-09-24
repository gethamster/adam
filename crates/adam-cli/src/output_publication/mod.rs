//! Port of `internal/application/output-publication{.ts,-journal.ts,-lock.ts,-artifacts.ts}` and
//! their shared `internal/application/output-publication.integration.test.ts`: atomically
//! installs a build's staged output directory and summary file as the app's published artifacts.
//!
//! `publish_application_build_artifacts` backs up the previous publication, renames the staged
//! paths into place, and rolls back to the backup on failure. A journaled, cross-process lock
//! (mkdir-based mutex plus a JSON journal under `<app_root>/.adam/locks/output-publication.lock`)
//! serializes publishers and lets the next build finish a publication an earlier, crashed process
//! left interrupted, before that next build's own publication proceeds.
//!
//! No adam module produced build output this way before this port — `build.rs`'s
//! `write_multi_agent_summary` writes its summary directly with `std::fs::write`, and
//! `adam-extension/src/build_extension.rs` already notes it deliberately skips eve's "full
//! temp-transaction-root dance". This module is that dance, ported: all 9 cases in
//! `output-publication.integration.test.ts` are ported, with no adapted cases.

pub mod artifacts;
pub mod fs;
pub mod journal;
pub mod lock;

use std::path::{Path, PathBuf};

pub use fs::{FaultInjectingFs, Fs, RealFs};
pub use journal::{OutputPublicationJournal, OutputPublicationPhase, PublicationLiveness};
pub use lock::resolve_output_publication_lock_path;

/// The error type every fallible operation in this module returns: eve's callbacks and inner
/// filesystem operations can fail with arbitrary errors, which `RecoverablePublicationError` and
/// [`AggregateError`] collect rather than constrain to one concrete type.
pub type PublicationError = Box<dyn std::error::Error + Send + Sync>;

/// Appends a suffix to a path's last component without otherwise touching the path (eve's
/// `` `${path}.suffix` `` on a path string).
fn suffixed(path: &Path, suffix: &str) -> PathBuf {
    let mut owned = path.as_os_str().to_os_string();
    owned.push(suffix);
    PathBuf::from(owned)
}

/// Port of the bare `AggregateError` eve's `rollbackOutputPublication` throws when both the
/// output and summary rollbacks fail.
#[derive(Debug)]
pub struct AggregateError {
    pub errors: Vec<PublicationError>,
    pub message: String,
}

impl std::fmt::Display for AggregateError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}", self.message)
    }
}

impl std::error::Error for AggregateError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.errors
            .first()
            .map(|error| error.as_ref() as &(dyn std::error::Error + 'static))
    }
}

/// A publication failure that retained the lock journal on disk. The staged artifacts (and the
/// scratch directory containing them) must outlive this invocation so a later build can finish
/// the interrupted publication.
#[derive(Debug)]
pub struct RecoverablePublicationError {
    pub errors: Vec<PublicationError>,
    pub message: String,
}

impl std::fmt::Display for RecoverablePublicationError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}", self.message)
    }
}

impl std::error::Error for RecoverablePublicationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.errors
            .first()
            .map(|error| error.as_ref() as &(dyn std::error::Error + 'static))
    }
}

/// One `publish_application_build_artifacts` call's inputs.
pub struct OutputPublicationInput {
    pub app_root: PathBuf,
    pub final_output_dir: PathBuf,
    pub final_summary_path: PathBuf,
    /// Invocation-owned directory containing the staged paths; recovery removes it.
    pub scratch_dir: PathBuf,
    pub staged_output_dir: PathBuf,
    pub staged_summary_path: PathBuf,
}

/// Test/observation hooks a caller can install between publication phases; replaces eve's plain
/// object of three async callbacks (`afterBackup`, `afterOutputInstall`, `onContention`) with
/// boxed closures run synchronously.
pub struct Observer {
    pub after_backup: Box<dyn Fn() -> Result<(), PublicationError> + Send>,
    pub after_output_install: Box<dyn Fn() -> Result<(), PublicationError> + Send>,
    pub on_contention: Box<dyn Fn() + Send>,
}

impl Default for Observer {
    fn default() -> Self {
        Self {
            after_backup: Box::new(|| Ok(())),
            after_output_install: Box::new(|| Ok(())),
            on_contention: Box::new(|| {}),
        }
    }
}

/// Atomically installs a build's staged output and summary as the app's published artifacts.
pub fn publish_application_build_artifacts(
    input: &OutputPublicationInput,
) -> Result<(), PublicationError> {
    publish_application_build_artifacts_with_observer(input, &Observer::default())
}

pub fn publish_application_build_artifacts_with_observer(
    input: &OutputPublicationInput,
    observer: &Observer,
) -> Result<(), PublicationError> {
    publish_with_fs(&RealFs, input, observer)
}

/// Test seam: publishes through an explicit [`Fs`] (a [`FaultInjectingFs`] in tests) instead of
/// always going through the real filesystem.
pub fn publish_application_build_artifacts_with_fs(
    fs: &dyn Fs,
    input: &OutputPublicationInput,
    observer: &Observer,
) -> Result<(), PublicationError> {
    publish_with_fs(fs, input, observer)
}

fn publish_with_fs(
    fs: &dyn Fs,
    input: &OutputPublicationInput,
    observer: &Observer,
) -> Result<(), PublicationError> {
    let mut journal = create_output_publication_journal(input);
    artifacts::assert_staged_publication_exists(&journal)?;

    let lock_path = lock::resolve_output_publication_lock_path(&input.app_root);
    let release = lock::acquire_output_publication_lock(
        fs,
        &lock_path,
        &journal,
        observer.on_contention.as_ref(),
    )?;
    let heartbeat = lock::start_publication_journal_heartbeat(lock_path.clone());

    let mut committed_journal_written = false;
    let result = run_publication(
        fs,
        &lock_path,
        &mut journal,
        observer,
        &mut committed_journal_written,
    );
    heartbeat.stop();

    match result {
        Ok(()) => {
            release
                .release(fs)
                .map_err(|error| Box::new(error) as PublicationError)?;
            Ok(())
        }
        Err(error) => {
            // Only a durably recorded commit counts: if the journal write itself failed, the
            // on-disk phase still says "backed-up" and a later recovery would roll the new
            // output back out — so roll back now and report the publication as failed.
            if committed_journal_written {
                return Err(throw_recoverable(
                    fs,
                    &lock_path,
                    &mut journal,
                    vec![error],
                    "Build output was committed but backup cleanup failed.",
                ));
            }
            if let Err(rollback_error) = artifacts::rollback_output_publication(fs, &journal) {
                return Err(throw_recoverable(
                    fs,
                    &lock_path,
                    &mut journal,
                    vec![error, Box::new(rollback_error)],
                    "Build output publication failed and could not fully restore the previous output.",
                ));
            }
            let _ = release.release(fs);
            Err(error)
        }
    }
}

fn run_publication(
    fs: &dyn Fs,
    lock_path: &Path,
    journal: &mut OutputPublicationJournal,
    observer: &Observer,
    committed_journal_written: &mut bool,
) -> Result<(), PublicationError> {
    artifacts::prepare_output_publication(journal)?;
    journal.phase = OutputPublicationPhase::Prepared;
    journal::write_output_publication_journal(fs, lock_path, journal)?;

    artifacts::backup_output_publication(fs, journal)?;
    journal.phase = OutputPublicationPhase::BackedUp;
    journal::write_output_publication_journal(fs, lock_path, journal)?;
    (observer.after_backup)()?;

    artifacts::install_output_publication(fs, journal, observer.after_output_install.as_ref())?;
    journal.phase = OutputPublicationPhase::Committed;
    journal::write_output_publication_journal(fs, lock_path, journal)?;
    *committed_journal_written = true;
    artifacts::remove_output_publication_backups(fs, journal)?;
    Ok(())
}

fn create_output_publication_journal(input: &OutputPublicationInput) -> OutputPublicationJournal {
    let token = uuid::Uuid::new_v4().to_string();
    let final_output_dir = resolve_path(&input.final_output_dir);
    let final_summary_path = resolve_path(&input.final_summary_path);
    OutputPublicationJournal {
        final_output_dir: final_output_dir.clone(),
        final_summary_path: final_summary_path.clone(),
        had_output: false,
        had_summary: false,
        liveness: PublicationLiveness::Active,
        output_backup_path: suffixed(&final_output_dir, &format!(".adam-backup-{token}")),
        phase: OutputPublicationPhase::Acquired,
        pid: std::process::id(),
        scratch_dir: resolve_path(&input.scratch_dir),
        staged_output_dir: resolve_path(&input.staged_output_dir),
        staged_summary_path: resolve_path(&input.staged_summary_path),
        summary_backup_path: suffixed(&final_summary_path, &format!(".adam-backup-{token}")),
        token,
    }
}

fn resolve_path(path: &Path) -> PathBuf {
    std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf())
}

fn throw_recoverable(
    fs: &dyn Fs,
    lock_path: &Path,
    journal: &mut OutputPublicationJournal,
    mut errors: Vec<PublicationError>,
    message: &str,
) -> PublicationError {
    journal.liveness = PublicationLiveness::Recoverable;
    if let Err(journal_write_error) =
        journal::write_output_publication_journal(fs, lock_path, journal)
    {
        errors.push(Box::new(journal_write_error));
    }
    Box::new(RecoverablePublicationError {
        errors,
        message: message.to_string(),
    })
}
