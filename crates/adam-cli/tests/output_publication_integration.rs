//! Port of `internal/application/output-publication.integration.test.ts`: all 9 cases, using
//! `tempfile::tempdir()` per test in place of eve's `useTemporaryDirectories()`. No adapted
//! cases — the algorithm under test (atomic backup/stage/install/commit with a cross-process
//! recovery journal) is a generic filesystem algorithm, not JS/npm/Vercel-specific.
//!
//! Fault injection uses [`FaultInjectingFs`] in place of eve's `vi.mock` of
//! `#shared/atomic-write-file.js` and `node:fs/promises`' `rename`/`rm`.
#![allow(clippy::disallowed_methods)]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};

use adam_cli::output_publication::{
    self, FaultInjectingFs, Observer, OutputPublicationInput, RecoverablePublicationError,
    resolve_output_publication_lock_path,
};

struct StagedBuild {
    scratch_dir: PathBuf,
    staged_output_dir: PathBuf,
    staged_summary_path: PathBuf,
}

fn staged_build(app_root: &Path, build_name: &str) -> StagedBuild {
    let scratch_dir = app_root.join(".adam").join("builds").join(build_name);
    StagedBuild {
        staged_output_dir: scratch_dir.join("output"),
        staged_summary_path: scratch_dir.join("summary.json"),
        scratch_dir,
    }
}

fn write_publication(
    output_dir: &Path,
    output_marker: &str,
    summary_marker: &str,
    summary_path: &Path,
) {
    std::fs::create_dir_all(output_dir).unwrap();
    if let Some(parent) = summary_path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::write(output_dir.join("marker.txt"), format!("{output_marker}\n")).unwrap();
    std::fs::write(summary_path, format!("{summary_marker}\n")).unwrap();
}

fn expect_publication(
    output_dir: &Path,
    output_marker: &str,
    summary_marker: &str,
    summary_path: &Path,
) {
    assert_eq!(
        std::fs::read_to_string(output_dir.join("marker.txt")).unwrap(),
        format!("{output_marker}\n"),
        "output marker at {}",
        output_dir.display()
    );
    assert_eq!(
        std::fs::read_to_string(summary_path).unwrap(),
        format!("{summary_marker}\n"),
        "summary marker at {}",
        summary_path.display()
    );
}

fn expect_missing(path: &Path) {
    assert!(!path.exists(), "{} unexpectedly exists", path.display());
}

/// Hand-writes a `backed-up`-phase journal for an interrupted publication (eve
/// `interruptPublicationAfterBackup`): backs up a "last-good" publication, stages an
/// "interrupted" one, and writes the lock journal that would have been on disk had the process
/// crashed right after the backup phase.
fn interrupt_publication_after_backup(
    app_root: &Path,
    final_output_dir: &Path,
    final_summary_path: &Path,
    interrupted: &StagedBuild,
    pid: Option<u32>,
) {
    let token = "interrupted-owner";
    let output_backup_path = PathBuf::from(format!(
        "{}.adam-backup-{token}",
        final_output_dir.display()
    ));
    let summary_backup_path = PathBuf::from(format!(
        "{}.adam-backup-{token}",
        final_summary_path.display()
    ));
    write_publication(
        final_output_dir,
        "last-good",
        "last-good",
        final_summary_path,
    );
    write_publication(
        &interrupted.staged_output_dir,
        "interrupted",
        "interrupted",
        &interrupted.staged_summary_path,
    );
    std::fs::rename(final_output_dir, &output_backup_path).unwrap();
    std::fs::rename(final_summary_path, &summary_backup_path).unwrap();

    let lock_path = resolve_output_publication_lock_path(app_root);
    std::fs::create_dir_all(&lock_path).unwrap();
    let journal = serde_json::json!({
        "finalOutputDir": final_output_dir,
        "finalSummaryPath": final_summary_path,
        "hadOutput": true,
        "hadSummary": true,
        "liveness": "active",
        "outputBackupPath": output_backup_path,
        "phase": "backed-up",
        "pid": pid.unwrap_or(2_147_483_647),
        "scratchDir": interrupted.scratch_dir,
        "stagedOutputDir": interrupted.staged_output_dir,
        "stagedSummaryPath": interrupted.staged_summary_path,
        "summaryBackupPath": summary_backup_path,
        "token": token,
    });
    std::fs::write(
        lock_path.join("owner.json"),
        format!("{}\n", serde_json::to_string_pretty(&journal).unwrap()),
    )
    .unwrap();
}

fn input_for(
    app_root: &Path,
    final_output_dir: &Path,
    final_summary_path: &Path,
    build: &StagedBuild,
) -> OutputPublicationInput {
    OutputPublicationInput {
        app_root: app_root.to_path_buf(),
        final_output_dir: final_output_dir.to_path_buf(),
        final_summary_path: final_summary_path.to_path_buf(),
        scratch_dir: build.scratch_dir.clone(),
        staged_output_dir: build.staged_output_dir.clone(),
        staged_summary_path: build.staged_summary_path.clone(),
    }
}

#[test]
fn publishes_matching_output_and_summary() {
    let app_root = tempfile::tempdir().unwrap();
    let final_output_dir = app_root.path().join(".output");
    let final_summary_path = app_root.path().join(".adam").join("agent-summary.json");
    let next = staged_build(app_root.path(), "next");
    write_publication(
        &final_output_dir,
        "previous",
        "previous",
        &final_summary_path,
    );
    write_publication(
        &next.staged_output_dir,
        "next",
        "next",
        &next.staged_summary_path,
    );

    let input = input_for(
        app_root.path(),
        &final_output_dir,
        &final_summary_path,
        &next,
    );
    output_publication::publish_application_build_artifacts(&input).unwrap();

    expect_publication(&final_output_dir, "next", "next", &final_summary_path);
}

#[test]
fn restores_the_complete_last_good_publication_when_installation_fails() {
    let app_root = tempfile::tempdir().unwrap();
    let final_output_dir = app_root.path().join(".output");
    let final_summary_path = app_root.path().join(".adam").join("agent-summary.json");
    let failed = staged_build(app_root.path(), "failed");
    write_publication(
        &final_output_dir,
        "last-good",
        "last-good",
        &final_summary_path,
    );
    write_publication(
        &failed.staged_output_dir,
        "failed",
        "failed",
        &failed.staged_summary_path,
    );

    let input = input_for(
        app_root.path(),
        &final_output_dir,
        &final_summary_path,
        &failed,
    );
    let observer = Observer {
        after_backup: Box::new(|| Ok(())),
        after_output_install: Box::new(|| Err("injected publication failure".into())),
        on_contention: Box::new(|| {}),
    };
    let error =
        output_publication::publish_application_build_artifacts_with_observer(&input, &observer)
            .unwrap_err();
    assert_eq!(error.to_string(), "injected publication failure");

    expect_publication(
        &final_output_dir,
        "last-good",
        "last-good",
        &final_summary_path,
    );
    expect_publication(
        &failed.staged_output_dir,
        "failed",
        "failed",
        &failed.staged_summary_path,
    );
}

#[test]
fn rolls_back_when_the_committed_journal_record_cannot_be_written() {
    let app_root = tempfile::tempdir().unwrap();
    let final_output_dir = app_root.path().join(".output");
    let final_summary_path = app_root.path().join(".adam").join("agent-summary.json");
    let next = staged_build(app_root.path(), "next");
    write_publication(
        &final_output_dir,
        "last-good",
        "last-good",
        &final_summary_path,
    );
    write_publication(
        &next.staged_output_dir,
        "next",
        "next",
        &next.staged_summary_path,
    );
    let lock_path = resolve_output_publication_lock_path(app_root.path());
    let owner_json_path = lock_path.join("owner.json");

    let fault_fs = Arc::new(FaultInjectingFs::default());
    let fault_fs_for_observer = fault_fs.clone();
    let target_path = owner_json_path.clone();
    let input = input_for(
        app_root.path(),
        &final_output_dir,
        &final_summary_path,
        &next,
    );
    let observer = Observer {
        after_backup: Box::new(|| Ok(())),
        after_output_install: Box::new(move || {
            let target_path = target_path.clone();
            *fault_fs_for_observer.atomic_write.lock().unwrap() =
                Some(Box::new(move |path: &Path| {
                    if path != target_path {
                        return None;
                    }
                    Some(std::io::Error::other("injected committed journal failure"))
                }));
            Ok(())
        }),
        on_contention: Box::new(|| {}),
    };
    let error = output_publication::publish_application_build_artifacts_with_fs(
        fault_fs.as_ref(),
        &input,
        &observer,
    )
    .unwrap_err();
    assert_eq!(error.to_string(), "injected committed journal failure");

    expect_publication(
        &final_output_dir,
        "last-good",
        "last-good",
        &final_summary_path,
    );
    expect_publication(
        &next.staged_output_dir,
        "next",
        "next",
        &next.staged_summary_path,
    );
}

#[test]
fn keeps_the_publication_lock_owned_until_the_current_publisher_releases_it() {
    let app_root = tempfile::tempdir().unwrap();
    let app_root_path = app_root.path().to_path_buf();
    let final_output_dir = app_root_path.join(".output");
    let final_summary_path = app_root_path.join(".adam").join("agent-summary.json");
    let first = staged_build(&app_root_path, "first");
    let second = staged_build(&app_root_path, "second");
    write_publication(
        &first.staged_output_dir,
        "first",
        "first",
        &first.staged_summary_path,
    );
    write_publication(
        &second.staged_output_dir,
        "second",
        "second",
        &second.staged_summary_path,
    );

    let entered: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let (first_entered_tx, first_entered_rx) = mpsc::channel::<()>();
    let (release_first_tx, release_first_rx) = mpsc::channel::<()>();
    let (second_contention_tx, second_contention_rx) = mpsc::channel::<()>();

    let first_input = input_for(
        &app_root_path,
        &final_output_dir,
        &final_summary_path,
        &first,
    );
    let entered_for_first = entered.clone();
    let first_observer = Observer {
        after_backup: Box::new(move || {
            entered_for_first.lock().unwrap().push("first");
            let _ = first_entered_tx.send(());
            let _ = release_first_rx.recv();
            Ok(())
        }),
        after_output_install: Box::new(|| Ok(())),
        on_contention: Box::new(|| {}),
    };
    let first_handle = std::thread::spawn(move || {
        output_publication::publish_application_build_artifacts_with_observer(
            &first_input,
            &first_observer,
        )
    });

    first_entered_rx.recv().unwrap();

    let second_input = input_for(
        &app_root_path,
        &final_output_dir,
        &final_summary_path,
        &second,
    );
    let entered_for_second = entered.clone();
    let second_observer = Observer {
        after_backup: Box::new(move || {
            entered_for_second.lock().unwrap().push("second");
            Ok(())
        }),
        after_output_install: Box::new(|| Ok(())),
        on_contention: Box::new(move || {
            let _ = second_contention_tx.send(());
        }),
    };
    let second_handle = std::thread::spawn(move || {
        output_publication::publish_application_build_artifacts_with_observer(
            &second_input,
            &second_observer,
        )
    });

    second_contention_rx.recv().unwrap();
    assert_eq!(*entered.lock().unwrap(), vec!["first"]);
    release_first_tx.send(()).unwrap();

    first_handle.join().unwrap().unwrap();
    second_handle.join().unwrap().unwrap();

    assert_eq!(*entered.lock().unwrap(), vec!["first", "second"]);
    expect_publication(&final_output_dir, "second", "second", &final_summary_path);
}

#[test]
fn recovers_an_interrupted_publication_before_admitting_the_next_publisher() {
    let app_root = tempfile::tempdir().unwrap();
    let app_root_path = app_root.path().to_path_buf();
    let final_output_dir = app_root_path.join(".output");
    let final_summary_path = app_root_path.join(".adam").join("agent-summary.json");
    let interrupted = staged_build(&app_root_path, "interrupted");
    let next = staged_build(&app_root_path, "next");
    interrupt_publication_after_backup(
        &app_root_path,
        &final_output_dir,
        &final_summary_path,
        &interrupted,
        None,
    );
    write_publication(
        &next.staged_output_dir,
        "next",
        "next",
        &next.staged_summary_path,
    );

    let input = input_for(
        &app_root_path,
        &final_output_dir,
        &final_summary_path,
        &next,
    );
    let observer = Observer {
        after_backup: Box::new(|| Err("stop after recovery".into())),
        after_output_install: Box::new(|| Ok(())),
        on_contention: Box::new(|| {}),
    };
    let error =
        output_publication::publish_application_build_artifacts_with_observer(&input, &observer)
            .unwrap_err();
    assert_eq!(error.to_string(), "stop after recovery");

    expect_publication(
        &final_output_dir,
        "last-good",
        "last-good",
        &final_summary_path,
    );
    expect_missing(&interrupted.scratch_dir);
}

#[test]
fn recovers_an_interrupted_publication_whose_owner_pid_is_alive_but_whose_journal_went_stale() {
    let app_root = tempfile::tempdir().unwrap();
    let app_root_path = app_root.path().to_path_buf();
    let final_output_dir = app_root_path.join(".output");
    let final_summary_path = app_root_path.join(".adam").join("agent-summary.json");
    let interrupted = staged_build(&app_root_path, "interrupted");
    let next = staged_build(&app_root_path, "next");
    // The test's own live pid simulates pid reuse: the recorded owner is gone, but a liveness
    // check on this pid still succeeds.
    interrupt_publication_after_backup(
        &app_root_path,
        &final_output_dir,
        &final_summary_path,
        &interrupted,
        Some(std::process::id()),
    );
    let lock_path = resolve_output_publication_lock_path(&app_root_path);
    let journal_file_path = lock_path.join("owner.json");
    let stale_time = std::time::SystemTime::now() - std::time::Duration::from_secs(60);
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(&journal_file_path)
        .unwrap();
    file.set_times(
        std::fs::FileTimes::new()
            .set_modified(stale_time)
            .set_accessed(stale_time),
    )
    .unwrap();
    drop(file);
    write_publication(
        &next.staged_output_dir,
        "next",
        "next",
        &next.staged_summary_path,
    );

    let input = input_for(
        &app_root_path,
        &final_output_dir,
        &final_summary_path,
        &next,
    );
    output_publication::publish_application_build_artifacts(&input).unwrap();

    expect_publication(&final_output_dir, "next", "next", &final_summary_path);
}

#[test]
fn recovers_an_interrupted_publication_that_targeted_a_different_output_directory() {
    let app_root = tempfile::tempdir().unwrap();
    let app_root_path = app_root.path().to_path_buf();
    let other_output_dir = app_root_path.join(".other-output");
    let other_summary_path = app_root_path.join(".other").join("agent-summary.json");
    let final_output_dir = app_root_path.join(".output");
    let final_summary_path = app_root_path.join(".adam").join("agent-summary.json");
    let interrupted = staged_build(&app_root_path, "interrupted");
    let next = staged_build(&app_root_path, "next");
    interrupt_publication_after_backup(
        &app_root_path,
        &other_output_dir,
        &other_summary_path,
        &interrupted,
        None,
    );
    write_publication(
        &next.staged_output_dir,
        "next",
        "next",
        &next.staged_summary_path,
    );

    let input = input_for(
        &app_root_path,
        &final_output_dir,
        &final_summary_path,
        &next,
    );
    output_publication::publish_application_build_artifacts(&input).unwrap();

    expect_publication(&final_output_dir, "next", "next", &final_summary_path);
    expect_publication(
        &other_output_dir,
        "last-good",
        "last-good",
        &other_summary_path,
    );
    expect_missing(&interrupted.scratch_dir);
}

#[test]
fn retains_interrupted_publication_state_when_recovery_itself_fails() {
    let app_root = tempfile::tempdir().unwrap();
    let app_root_path = app_root.path().to_path_buf();
    let final_output_dir = app_root_path.join(".output");
    let final_summary_path = app_root_path.join(".adam").join("agent-summary.json");
    let interrupted = staged_build(&app_root_path, "interrupted");
    let first = staged_build(&app_root_path, "first");
    let retry = staged_build(&app_root_path, "retry");
    interrupt_publication_after_backup(
        &app_root_path,
        &final_output_dir,
        &final_summary_path,
        &interrupted,
        None,
    );
    write_publication(
        &first.staged_output_dir,
        "first",
        "first",
        &first.staged_summary_path,
    );
    write_publication(
        &retry.staged_output_dir,
        "retry",
        "retry",
        &retry.staged_summary_path,
    );

    let fault_fs = Arc::new(FaultInjectingFs::default());
    let backup_target = final_output_dir.clone();
    let fired = Arc::new(AtomicBool::new(false));
    let fired_for_fault = fired.clone();
    *fault_fs.rename.lock().unwrap() = Some(Box::new(move |from: &Path, to: &Path| {
        let backup_prefix = format!("{}.adam-backup-", backup_target.display());
        if to != backup_target || !from.to_string_lossy().starts_with(&backup_prefix) {
            return None;
        }
        if fired_for_fault.swap(true, Ordering::SeqCst) {
            return None;
        }
        Some(std::io::Error::other("injected recovery failure"))
    }));

    let first_input = input_for(
        &app_root_path,
        &final_output_dir,
        &final_summary_path,
        &first,
    );
    let error = output_publication::publish_application_build_artifacts_with_fs(
        fault_fs.as_ref(),
        &first_input,
        &Observer::default(),
    )
    .unwrap_err();
    let aggregate = error
        .downcast_ref::<output_publication::AggregateError>()
        .expect("expected the raw rollback aggregate error, not a recoverable-publication error");
    assert_eq!(
        aggregate.message,
        "Failed to restore the previous build publication."
    );
    assert_eq!(aggregate.errors.len(), 1);
    assert_eq!(aggregate.errors[0].to_string(), "injected recovery failure");

    let retry_input = input_for(
        &app_root_path,
        &final_output_dir,
        &final_summary_path,
        &retry,
    );
    let retry_observer = Observer {
        after_backup: Box::new(|| Err("stop after recovery retry".into())),
        after_output_install: Box::new(|| Ok(())),
        on_contention: Box::new(|| {}),
    };
    let retry_error = output_publication::publish_application_build_artifacts_with_fs(
        fault_fs.as_ref(),
        &retry_input,
        &retry_observer,
    )
    .unwrap_err();
    assert_eq!(retry_error.to_string(), "stop after recovery retry");

    expect_publication(
        &final_output_dir,
        "last-good",
        "last-good",
        &final_summary_path,
    );
}

#[test]
fn retains_a_recoverable_lock_when_committed_backup_cleanup_fails() {
    let app_root = tempfile::tempdir().unwrap();
    let app_root_path = app_root.path().to_path_buf();
    let final_output_dir = app_root_path.join(".output");
    let final_summary_path = app_root_path.join(".adam").join("agent-summary.json");
    let next = staged_build(&app_root_path, "next");
    write_publication(
        &final_output_dir,
        "last-good",
        "last-good",
        &final_summary_path,
    );
    write_publication(
        &next.staged_output_dir,
        "next",
        "next",
        &next.staged_summary_path,
    );

    let fault_fs = Arc::new(FaultInjectingFs::default());
    let backup_prefix = format!("{}.adam-backup-", final_output_dir.display());
    let fired = Arc::new(AtomicBool::new(false));
    let fired_for_fault = fired.clone();
    *fault_fs.remove.lock().unwrap() = Some(Box::new(move |path: &Path| {
        if !path.to_string_lossy().starts_with(&backup_prefix) {
            return None;
        }
        if fired_for_fault.swap(true, Ordering::SeqCst) {
            return None;
        }
        Some(std::io::Error::other("injected backup cleanup failure"))
    }));

    let input = input_for(
        &app_root_path,
        &final_output_dir,
        &final_summary_path,
        &next,
    );
    let error = output_publication::publish_application_build_artifacts_with_fs(
        fault_fs.as_ref(),
        &input,
        &Observer::default(),
    )
    .unwrap_err();
    let recoverable = error
        .downcast_ref::<RecoverablePublicationError>()
        .expect("expected a recoverable publication error");
    assert_eq!(
        recoverable.message,
        "Build output was committed but backup cleanup failed."
    );
    assert_eq!(recoverable.errors.len(), 1);
    assert_eq!(
        recoverable.errors[0].to_string(),
        "injected backup cleanup failure"
    );

    expect_publication(&final_output_dir, "next", "next", &final_summary_path);
    let lock_path = resolve_output_publication_lock_path(&app_root_path);
    let owner_json = std::fs::read_to_string(lock_path.join("owner.json")).unwrap();
    assert!(owner_json.contains("\"phase\": \"committed\""));

    let recovered = staged_build(&app_root_path, "recovered");
    write_publication(
        &recovered.staged_output_dir,
        "recovered",
        "recovered",
        &recovered.staged_summary_path,
    );
    let recovered_input = input_for(
        &app_root_path,
        &final_output_dir,
        &final_summary_path,
        &recovered,
    );
    output_publication::publish_application_build_artifacts_with_fs(
        fault_fs.as_ref(),
        &recovered_input,
        &Observer::default(),
    )
    .unwrap();

    expect_publication(
        &final_output_dir,
        "recovered",
        "recovered",
        &final_summary_path,
    );
}
