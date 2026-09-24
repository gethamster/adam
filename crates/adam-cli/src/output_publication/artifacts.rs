//! Port of `output-publication-artifacts.ts`: the rename/mkdir/remove sequences that stage,
//! back up, install and roll back one publication's output directory and summary file.

use std::path::Path;

use super::fs::Fs;
use super::journal::OutputPublicationJournal;
use super::{AggregateError, PublicationError};

pub fn assert_staged_publication_exists(journal: &OutputPublicationJournal) -> std::io::Result<()> {
    std::fs::metadata(&journal.staged_output_dir)?;
    std::fs::metadata(&journal.staged_summary_path)?;
    Ok(())
}

pub fn prepare_output_publication(journal: &mut OutputPublicationJournal) -> std::io::Result<()> {
    journal.had_output = journal.final_output_dir.exists();
    journal.had_summary = journal.final_summary_path.exists();
    if let Some(parent) = journal.final_output_dir.parent() {
        std::fs::create_dir_all(parent)?;
    }
    if let Some(parent) = journal.final_summary_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    Ok(())
}

pub fn backup_output_publication(
    fs: &dyn Fs,
    journal: &OutputPublicationJournal,
) -> std::io::Result<()> {
    if journal.had_output {
        fs.rename(&journal.final_output_dir, &journal.output_backup_path)?;
    }
    if journal.had_summary {
        fs.rename(&journal.final_summary_path, &journal.summary_backup_path)?;
    }
    Ok(())
}

pub fn install_output_publication(
    fs: &dyn Fs,
    journal: &OutputPublicationJournal,
    after_output_install: &dyn Fn() -> Result<(), PublicationError>,
) -> Result<(), PublicationError> {
    fs.rename(&journal.staged_output_dir, &journal.final_output_dir)?;
    after_output_install()?;
    fs.rename(&journal.staged_summary_path, &journal.final_summary_path)?;
    Ok(())
}

pub fn rollback_output_publication(
    fs: &dyn Fs,
    journal: &OutputPublicationJournal,
) -> Result<(), AggregateError> {
    let output_result = rollback_artifact(
        fs,
        &journal.output_backup_path,
        &journal.final_output_dir,
        journal.had_output,
        &journal.staged_output_dir,
    );
    let summary_result = rollback_artifact(
        fs,
        &journal.summary_backup_path,
        &journal.final_summary_path,
        journal.had_summary,
        &journal.staged_summary_path,
    );
    let failures: Vec<PublicationError> = [output_result, summary_result]
        .into_iter()
        .filter_map(Result::err)
        .collect();
    if !failures.is_empty() {
        return Err(AggregateError {
            errors: failures,
            message: "Failed to restore the previous build publication.".to_string(),
        });
    }
    Ok(())
}

/// Removes both backups. Both removals are always attempted, even if the first one fails, so a
/// fault injected into just one of them (a test seam) never leaks the other backup.
pub fn remove_output_publication_backups(
    fs: &dyn Fs,
    journal: &OutputPublicationJournal,
) -> std::io::Result<()> {
    let output_result = fs.remove(&journal.output_backup_path);
    let summary_result = fs.remove(&journal.summary_backup_path);
    output_result?;
    summary_result
}

fn rollback_artifact(
    fs: &dyn Fs,
    backup_path: &Path,
    final_path: &Path,
    had_previous: bool,
    staged_path: &Path,
) -> Result<(), PublicationError> {
    if backup_path.exists() {
        if !staged_path.exists() && final_path.exists() {
            if let Some(parent) = staged_path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            fs.rename(final_path, staged_path)?;
        } else {
            fs.remove(final_path)?;
        }
        fs.rename(backup_path, final_path)?;
        return Ok(());
    }

    if !had_previous && !staged_path.exists() && final_path.exists() {
        if let Some(parent) = staged_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        fs.rename(final_path, staged_path)?;
    }
    Ok(())
}
