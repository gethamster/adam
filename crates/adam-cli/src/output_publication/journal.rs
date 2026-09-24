//! Port of `output-publication-journal.ts`: the on-disk JSON record a publication lock or
//! recovery lease writes so its phase and liveness survive a crash.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use super::fs::Fs;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum OutputPublicationPhase {
    Acquired,
    Prepared,
    BackedUp,
    Committed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PublicationLiveness {
    Active,
    Recoverable,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OutputPublicationJournal {
    pub final_output_dir: PathBuf,
    pub final_summary_path: PathBuf,
    pub had_output: bool,
    pub had_summary: bool,
    pub liveness: PublicationLiveness,
    pub output_backup_path: PathBuf,
    pub phase: OutputPublicationPhase,
    pub pid: u32,
    pub scratch_dir: PathBuf,
    pub staged_output_dir: PathBuf,
    pub staged_summary_path: PathBuf,
    pub summary_backup_path: PathBuf,
    pub token: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecoveryLeaseJournal {
    pub pid: u32,
    pub token: String,
}

/// Resolves the journal file inside a lock or lease directory. Exposed so the lock module can
/// heartbeat the file's mtime while a publication or recovery is in flight.
pub fn resolve_journal_file_path(path: &Path) -> PathBuf {
    path.join("owner.json")
}

pub fn write_output_publication_journal(
    fs: &dyn Fs,
    lock_path: &Path,
    journal: &OutputPublicationJournal,
) -> std::io::Result<()> {
    write_journal(fs, lock_path, journal)
}

pub fn read_output_publication_journal(lock_path: &Path) -> Option<OutputPublicationJournal> {
    read_journal(lock_path)
}

pub fn write_recovery_lease_journal(
    fs: &dyn Fs,
    lease_path: &Path,
    journal: &RecoveryLeaseJournal,
) -> std::io::Result<()> {
    write_journal(fs, lease_path, journal)
}

pub fn read_recovery_lease_journal(lease_path: &Path) -> Option<RecoveryLeaseJournal> {
    read_journal(lease_path)
}

fn write_journal<T: Serialize>(fs: &dyn Fs, path: &Path, journal: &T) -> std::io::Result<()> {
    let mut body = serde_json::to_string_pretty(journal).map_err(std::io::Error::other)?;
    body.push('\n');
    fs.atomic_write(&resolve_journal_file_path(path), body.as_bytes())
}

fn read_journal<T: for<'de> Deserialize<'de>>(path: &Path) -> Option<T> {
    let text = std::fs::read_to_string(resolve_journal_file_path(path)).ok()?;
    serde_json::from_str(&text).ok()
}
