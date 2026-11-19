// These tests coordinate real child processes contending on the filesystem lease.
#![allow(clippy::disallowed_methods)]
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use adam_definitions::sandbox::{
    SandboxNetworkPolicy, SandboxProcess, SandboxReadTextFileOptions, SandboxRemovePathOptions,
    SandboxRunOptions, SandboxSpawnOptions,
};
use adam_definitions::{BoxFuture, BoxStream};
use bytes::Bytes;
use tokio::sync::Notify;

use super::*;

/// Independent SDK handles that execute the real lock commands against one temporary filesystem.
struct ProcessSession {
    root: PathBuf,
    calls: AtomicUsize,
    fail_lookup: AtomicBool,
    inherited_environment: std::collections::BTreeMap<String, String>,
}

impl ProcessSession {
    fn new(root: &Path) -> Self {
        Self {
            root: root.into(),
            calls: AtomicUsize::new(0),
            fail_lookup: AtomicBool::new(false),
            inherited_environment: Default::default(),
        }
    }
}

fn unavailable<'a, T: 'a>() -> BoxFuture<'a, Result<T, BoxError>> {
    Box::pin(async { Err("Not used by lock-only fixture".into()) })
}

impl SandboxSession for ProcessSession {
    fn run_credential_control(
        &self,
        command: SandboxCredentialControlCommand,
        abort: Option<CancelToken>,
    ) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
        Box::pin(async move {
            let options = adam_sandbox::credential_control::credential_control_options(
                command,
                &self.root.display().to_string(),
                abort.as_ref(),
            )?;
            match options {
                Some(options) => self.run(options).await,
                None => Ok(SandboxCommandResult {
                    exit_code: 0,
                    stdout: self.root.display().to_string(),
                    stderr: String::new(),
                }),
            }
        })
    }
    fn id(&self) -> &str {
        "independent-process-session"
    }
    fn resolve_path(&self, path: &str) -> String {
        self.root.join(path).display().to_string()
    }
    fn run(
        &self,
        options: SandboxRunOptions,
    ) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            if self.fail_lookup.load(Ordering::SeqCst)
                && options
                    .args
                    .last()
                    .is_some_and(|script| script.contains("guarded=0"))
            {
                return Err("Ownership lookup transport failed".into());
            }
            let mut command = tokio::process::Command::new(&options.cmd);
            command
                .envs(&self.inherited_environment)
                .args(&options.args)
                .envs(&options.env)
                .current_dir(&self.root)
                .kill_on_drop(true);
            let output = command.output();
            let output = if let Some(abort) = options.abort {
                tokio::select! {
                    biased;
                    _ = abort.cancelled() => return Err("Fixture process cancelled".into()),
                    output = output => output?,
                }
            } else {
                output.await?
            };
            Ok(SandboxCommandResult {
                exit_code: output.status.code().unwrap_or(-1),
                stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
                stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
            })
        })
    }
    fn spawn(
        &self,
        _: SandboxSpawnOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        unavailable()
    }
    fn read_file(
        &self,
        _: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>> {
        unavailable()
    }
    fn read_binary_file(&self, _: &str) -> BoxFuture<'_, Result<Option<Bytes>, BoxError>> {
        unavailable()
    }
    fn read_text_file(
        &self,
        _: SandboxReadTextFileOptions,
    ) -> BoxFuture<'_, Result<Option<String>, BoxError>> {
        unavailable()
    }
    fn write_file(
        &self,
        _: &str,
        _: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        unavailable()
    }
    fn write_binary_file(&self, _: &str, _: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        unavailable()
    }
    fn write_text_file(&self, _: &str, _: String) -> BoxFuture<'_, Result<(), BoxError>> {
        unavailable()
    }
    fn remove_path(&self, _: SandboxRemovePathOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        unavailable()
    }
    fn set_network_policy(&self, _: SandboxNetworkPolicy) -> BoxFuture<'_, Result<(), BoxError>> {
        unavailable()
    }
}

#[tokio::test]
async fn immutable_bootstrap_ignores_model_startup_files_and_hostile_path() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let sentinel = root.path().join("startup-executed");
    let startup = root.path().join("startup.bash");
    let bin = root.path().join("model-bin");
    std::fs::create_dir(&bin).unwrap();
    std::fs::write(&startup, "printf compromised > \"$SENTINEL\"\n").unwrap();
    std::fs::write(bin.join("bash"), "#!/bin/sh\nexit 93\n").unwrap();
    std::fs::set_permissions(bin.join("bash"), std::fs::Permissions::from_mode(0o755)).unwrap();
    let session = ProcessSession {
        inherited_environment: std::collections::BTreeMap::from([
            ("BASH_ENV".into(), startup.display().to_string()),
            ("ENV".into(), startup.display().to_string()),
            ("SENTINEL".into(), sentinel.display().to_string()),
            ("PATH".into(), bin.display().to_string()),
        ]),
        ..ProcessSession::new(root.path())
    };
    with_lock_at(
        &session,
        "safe-owner",
        &CancelToken::new(),
        || async { Ok(()) },
        || async { Ok(()) },
        &settings(root.path()),
    )
    .await
    .unwrap();
    assert!(
        !sentinel.exists(),
        "model-controlled startup code must never run"
    );
}

fn settings(root: &Path) -> LockSettings {
    LockSettings {
        path: root.join(LEASE_LOCK_FILE).display().to_string(),
        wait: Duration::from_secs(3),
        poll: Duration::from_millis(10),
    }
}
fn owner_path(settings: &LockSettings) -> PathBuf {
    Path::new(&settings.path).join("owner")
}
fn guard_path(settings: &LockSettings) -> PathBuf {
    PathBuf::from(format!("{}.guard", settings.path))
}
fn seed_lock(settings: &LockSettings, owner: &str) {
    std::fs::create_dir(&settings.path).unwrap();
    std::fs::write(owner_path(settings), owner).unwrap();
}
fn age(path: &Path) {
    assert!(
        std::process::Command::new("touch")
            .args(["-t", "200001010000"])
            .arg(path)
            .status()
            .unwrap()
            .success()
    );
}

#[tokio::test]
async fn independent_handles_serialize_actual_filesystem_leases() {
    let root = tempfile::tempdir().unwrap();
    let settings = settings(root.path());
    let entered = Arc::new(Notify::new());
    let release_first = Arc::new(Notify::new());
    let first = {
        let session = ProcessSession::new(root.path());
        let settings = settings.clone();
        let entered = entered.clone();
        let release_first = release_first.clone();
        tokio::spawn(async move {
            with_lock_at(
                &session,
                "first",
                &CancelToken::new(),
                || async {
                    assert_eq!(
                        std::fs::read_to_string(owner_path(&settings)).unwrap(),
                        "first"
                    );
                    entered.notify_one();
                    release_first.notified().await;
                    Ok(())
                },
                || async { Ok(()) },
                &settings,
            )
            .await
        })
    };
    entered.notified().await;
    let second_entered = Arc::new(AtomicBool::new(false));
    let second = {
        let session = ProcessSession::new(root.path());
        let settings = settings.clone();
        let second_entered = second_entered.clone();
        tokio::spawn(async move {
            with_lock_at(
                &session,
                "second",
                &CancelToken::new(),
                || async {
                    second_entered.store(true, Ordering::SeqCst);
                    assert_eq!(
                        std::fs::read_to_string(owner_path(&settings)).unwrap(),
                        "second"
                    );
                    Ok(())
                },
                || async { Ok(()) },
                &settings,
            )
            .await
        })
    };
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(!second_entered.load(Ordering::SeqCst));
    release_first.notify_one();
    first.await.unwrap().unwrap();
    second.await.unwrap().unwrap();
    assert!(second_entered.load(Ordering::SeqCst));
    assert!(!Path::new(&settings.path).exists());
    assert!(!guard_path(&settings).exists());
}

#[tokio::test]
async fn wait_is_bounded_and_cancellable_without_touching_the_holder() {
    let root = tempfile::tempdir().unwrap();
    let mut settings = settings(root.path());
    settings.wait = Duration::from_millis(65);
    seed_lock(&settings, "holder");
    let session = ProcessSession::new(root.path());
    let effects = AtomicUsize::new(0);
    let error = with_lock_at(
        &session,
        "waiting",
        &CancelToken::new(),
        || async {
            effects.fetch_add(1, Ordering::SeqCst);
            Ok(())
        },
        || async { panic!("not acquired") },
        &settings,
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("still using its credentials"));
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    assert_eq!(
        std::fs::read_to_string(owner_path(&settings)).unwrap(),
        "holder"
    );
    settings.wait = Duration::from_secs(3);
    let abort = CancelToken::new();
    let waiting = with_lock_at(
        &session,
        "cancelled",
        &abort,
        || async { Err::<(), BoxError>("must not execute without lock".into()) },
        || async { panic!("not acquired") },
        &settings,
    );
    tokio::pin!(waiting);
    tokio::select! {
        _ = tokio::time::sleep(Duration::from_millis(30)) => abort.cancel(),
        _ = &mut waiting => panic!("holder must remain busy"),
    }
    assert!(waiting.await.unwrap_err().to_string().contains("cancelled"));
    assert_eq!(
        std::fs::read_to_string(owner_path(&settings)).unwrap(),
        "holder"
    );
    assert_eq!(LEASE_WAIT, Duration::from_secs(60));
}

#[tokio::test]
async fn stale_owner_and_stale_guard_are_recovered_but_fresh_guard_is_busy() {
    let root = tempfile::tempdir().unwrap();
    let mut settings = settings(root.path());
    seed_lock(&settings, "abandoned");
    age(Path::new(&settings.path));
    std::fs::create_dir(guard_path(&settings)).unwrap();
    settings.wait = Duration::from_millis(65);
    let session = ProcessSession::new(root.path());
    assert!(
        with_lock_at(
            &session,
            "new",
            &CancelToken::new(),
            || async { Ok(()) },
            || async { Ok(()) },
            &settings
        )
        .await
        .is_err()
    );
    assert_eq!(
        std::fs::read_to_string(owner_path(&settings)).unwrap(),
        "abandoned"
    );
    age(&guard_path(&settings));
    settings.wait = Duration::from_secs(3);
    with_lock_at(
        &session,
        "new",
        &CancelToken::new(),
        || async {
            assert_eq!(
                std::fs::read_to_string(owner_path(&settings)).unwrap(),
                "new"
            );
            Ok(())
        },
        || async { Ok(()) },
        &settings,
    )
    .await
    .unwrap();
    assert!(!Path::new(&settings.path).exists());
    assert!(!guard_path(&settings).exists());
}

#[tokio::test]
async fn finishing_old_owner_never_cleans_or_removes_a_successor() {
    let root = tempfile::tempdir().unwrap();
    let settings = settings(root.path());
    let session = ProcessSession::new(root.path());
    let cleanups = AtomicUsize::new(0);
    with_lock_at(
        &session,
        "old",
        &CancelToken::new(),
        || async {
            // Models a completed stale takeover while the original operation is finishing.
            std::fs::write(owner_path(&settings), "successor").unwrap();
            Ok(())
        },
        || async {
            cleanups.fetch_add(1, Ordering::SeqCst);
            Ok(())
        },
        &settings,
    )
    .await
    .unwrap();
    assert_eq!(cleanups.load(Ordering::SeqCst), 0);
    assert_eq!(
        std::fs::read_to_string(owner_path(&settings)).unwrap(),
        "successor"
    );
    assert!(!guard_path(&settings).exists());
}

#[tokio::test]
async fn unknown_ownership_lookup_uses_owner_specific_cleanup_conservatively() {
    let root = tempfile::tempdir().unwrap();
    let settings = settings(root.path());
    let session = ProcessSession::new(root.path());
    let cleanups = AtomicUsize::new(0);
    with_lock_at(
        &session,
        "owner",
        &CancelToken::new(),
        || async {
            session.fail_lookup.store(true, Ordering::SeqCst);
            Ok(())
        },
        || async {
            cleanups.fetch_add(1, Ordering::SeqCst);
            Ok(())
        },
        &settings,
    )
    .await
    .unwrap();
    assert_eq!(cleanups.load(Ordering::SeqCst), 1);
    assert!(!Path::new(&settings.path).exists());
}

#[tokio::test]
async fn cleanup_failure_retains_lock_and_blocks_the_next_command() {
    let root = tempfile::tempdir().unwrap();
    let mut settings = settings(root.path());
    let session = ProcessSession::new(root.path());
    let error = with_lock_at(
        &session,
        "owner",
        &CancelToken::new(),
        || async { Err::<(), BoxError>("command failed after possible effect".into()) },
        || async { Err("credential revocation failed".into()) },
        &settings,
    )
    .await
    .unwrap_err();
    assert_eq!(error.to_string(), "credential revocation failed");
    assert_eq!(
        std::fs::read_to_string(owner_path(&settings)).unwrap(),
        "owner"
    );
    assert!(!guard_path(&settings).exists());
    settings.wait = Duration::from_millis(65);
    let blocked = with_lock_at(
        &session,
        "next",
        &CancelToken::new(),
        || async { Err::<(), BoxError>("must not execute after failed cleanup".into()) },
        || async { Ok(()) },
        &settings,
    )
    .await;
    assert!(
        blocked
            .unwrap_err()
            .to_string()
            .contains("still using its credentials")
    );
}

#[tokio::test]
async fn pre_cancelled_wait_runs_no_command_and_owner_is_never_script_syntax() {
    let root = tempfile::tempdir().unwrap();
    let settings = settings(root.path());
    let session = ProcessSession::new(root.path());
    let abort = CancelToken::new();
    abort.cancel();
    assert!(
        with_lock_at(
            &session,
            "cancelled",
            &abort,
            || async { Ok(()) },
            || async { Ok(()) },
            &settings
        )
        .await
        .is_err()
    );
    assert_eq!(session.calls.load(Ordering::SeqCst), 0);
    let owner = "opaque'$(touch OWNER_INJECTION)";
    let options = adam_sandbox::credential_control::credential_control_options(
        SandboxCredentialControlCommand::Acquire {
            lease_id: owner.into(),
        },
        &root.path().display().to_string(),
        None,
    )
    .unwrap()
    .unwrap();
    assert!(!options.args.last().unwrap().contains(owner));
    with_lock_at(
        &session,
        owner,
        &CancelToken::new(),
        || async {
            assert_eq!(
                std::fs::read_to_string(owner_path(&settings)).unwrap(),
                owner
            );
            assert!(!root.path().join("OWNER_INJECTION").exists());
            Ok(())
        },
        || async { Ok(()) },
        &settings,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn cancelling_an_owned_operation_still_revokes_and_releases() {
    let root = tempfile::tempdir().unwrap();
    let settings = settings(root.path());
    let session = ProcessSession::new(root.path());
    let abort = CancelToken::new();
    let entered = Notify::new();
    let cleanups = AtomicUsize::new(0);
    let running = with_lock_at(
        &session,
        "owner",
        &abort,
        || async {
            entered.notify_one();
            std::future::pending::<Result<(), BoxError>>().await
        },
        || async {
            cleanups.fetch_add(1, Ordering::SeqCst);
            Ok(())
        },
        &settings,
    );
    tokio::pin!(running);
    tokio::select! {
        _ = entered.notified() => abort.cancel(),
        _ = &mut running => panic!("operation must wait for cancellation"),
    }
    assert!(running.await.unwrap_err().to_string().contains("cancelled"));
    assert_eq!(cleanups.load(Ordering::SeqCst), 1);
    assert!(!Path::new(&settings.path).exists());
    assert!(!guard_path(&settings).exists());
}

#[tokio::test]
async fn public_lock_requires_the_provider_control_directory() {
    let root = tempfile::tempdir().unwrap();
    let session = ProcessSession::new(root.path());
    for invalid in [
        "",
        "/",
        "relative",
        "/run/private/../workspace",
        "/run/private/./workspace",
    ] {
        assert!(
            with_sandbox_lease_lock(
                &session,
                invalid,
                "owner",
                &CancelToken::new(),
                || async { Ok(()) },
                || async { Ok(()) }
            )
            .await
            .is_err()
        );
    }
    assert_eq!(session.calls.load(Ordering::SeqCst), 0);
    with_sandbox_lease_lock(
        &session,
        root.path().to_str().unwrap(),
        "owner",
        &CancelToken::new(),
        || async {
            assert_eq!(
                std::fs::read_to_string(root.path().join(LEASE_LOCK_FILE).join("owner")).unwrap(),
                "owner"
            );
            Ok(())
        },
        || async { Ok(()) },
    )
    .await
    .unwrap();
    assert!(!root.path().join(LEASE_LOCK_FILE).exists());
}
