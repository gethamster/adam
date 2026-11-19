//! Credential serialization shared by every session that uses the same sandbox filesystem.
//!
//! This is distinct from the provider's generation/ownership lease. The directory lock lives
//! inside the sandbox so independently constructed handles and contributor processes contend.

use std::future::Future;
use std::time::Duration;

use adam_definitions::BoxError;
use adam_definitions::context::CancelToken;
use adam_definitions::sandbox::{
    SandboxCommandResult, SandboxCredentialControlCommand, SandboxSession,
};

pub use adam_definitions::sandbox::CREDENTIAL_LEASE_LOCK_FILE as LEASE_LOCK_FILE;
pub const LEASE_WAIT: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(250);
const BUSY_EXIT_CODE: i32 = 75;

#[derive(Clone)]
struct LockSettings {
    path: String,
    wait: Duration,
    poll: Duration,
}

impl LockSettings {
    fn for_control_path(control_path: &str) -> Result<Self, BoxError> {
        // These are Unix paths inside the remote sandbox, even when the SDK runs on Windows.
        let path = control_path.trim_end_matches('/');
        if !path.starts_with('/')
            || path.is_empty()
            || path.chars().any(char::is_control)
            || path.split('/').any(|part| matches!(part, "." | ".."))
        {
            return Err(
                "GitHub credentials require a provider-attested private control directory.".into(),
            );
        }
        Ok(Self {
            path: format!("{}/{}", control_path.trim_end_matches('/'), LEASE_LOCK_FILE),
            wait: LEASE_WAIT,
            poll: POLL,
        })
    }
}

/// Runs one credential operation while holding the sandbox-wide Git lock.
///
/// `control_path` must come from the provider's isolated credential-command handle. Ordinary
/// sandbox `/tmp` or workspace paths do not establish protected cross-process authority.
/// `owner` is an independent opaque lock identity, never the credential or its placeholder.
/// `cleanup` must remove only this owner's credential overlay: after an unknown ownership
/// lookup it is invoked conservatively, while a positively identified successor is preserved.
/// Cleanup failure retains the owner directory and prevents immediate admission of a new
/// command. The caller must await this function to completion even after turn cancellation.
pub async fn with_sandbox_lease_lock<T, F, Fut, C, Cleanup>(
    sandbox: &dyn SandboxSession,
    control_path: &str,
    owner: &str,
    abort: &CancelToken,
    run: F,
    cleanup: C,
) -> Result<T, BoxError>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<T, BoxError>>,
    C: FnOnce() -> Cleanup,
    Cleanup: Future<Output = Result<(), BoxError>>,
{
    let settings = LockSettings::for_control_path(control_path)?;
    with_lock_at(sandbox, owner, abort, run, cleanup, &settings).await
}

async fn with_lock_at<T, F, Fut, C, Cleanup>(
    sandbox: &dyn SandboxSession,
    owner: &str,
    abort: &CancelToken,
    run: F,
    cleanup: C,
    settings: &LockSettings,
) -> Result<T, BoxError>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<T, BoxError>>,
    C: FnOnce() -> Cleanup,
    Cleanup: Future<Output = Result<(), BoxError>>,
{
    if owner.is_empty() || owner.len() > 256 || owner.chars().any(char::is_control) {
        return Err("Invalid GitHub credential lock owner.".into());
    }
    acquire(sandbox, owner, abort, settings).await?;
    let result = tokio::select! {
        biased;
        _ = abort.cancelled() => Err("GitHub credential operation was cancelled.".into()),
        result = run() => result,
    };
    release(sandbox, owner, cleanup, settings).await?;
    result
}

// This is bounded live filesystem contention, outside durable workflow execution.
#[allow(clippy::disallowed_methods)]
async fn acquire(
    sandbox: &dyn SandboxSession,
    owner: &str,
    abort: &CancelToken,
    settings: &LockSettings,
) -> Result<(), BoxError> {
    if abort.is_cancelled() {
        return Err("GitHub credential lock wait was cancelled.".into());
    }
    let proof = tokio::select! {
        biased;
        _ = abort.cancelled() => return Err("GitHub credential lock wait was cancelled.".into()),
        proof = sandbox.run_credential_control(SandboxCredentialControlCommand::Probe, Some(abort.clone())) => proof?,
    };
    if proof.exit_code != 0
        || settings.path != format!("{}/{LEASE_LOCK_FILE}", proof.stdout.trim_end_matches('/'))
    {
        return Err("Credential control path does not match this provider handle.".into());
    }
    let deadline = tokio::time::Instant::now() + settings.wait;
    loop {
        if abort.is_cancelled() {
            return Err("GitHub credential lock wait was cancelled.".into());
        }
        let attempt = sandbox.run_credential_control(
            SandboxCredentialControlCommand::Acquire {
                lease_id: owner.into(),
            },
            Some(abort.clone()),
        );
        let result = tokio::select! {
            biased;
            _ = abort.cancelled() => return Err("GitHub credential lock wait was cancelled.".into()),
            result = attempt => result?,
            _ = tokio::time::sleep_until(deadline) => return Err(wait_timeout()),
        };
        match result.exit_code {
            0 => return Ok(()),
            BUSY_EXIT_CODE => {}
            _ => return Err("Could not lock this sandbox's GitHub credentials.".into()),
        }
        tokio::select! {
            biased;
            _ = abort.cancelled() => return Err("GitHub credential lock wait was cancelled.".into()),
            _ = tokio::time::sleep_until(deadline) => return Err(wait_timeout()),
            _ = tokio::time::sleep(settings.poll) => {},
        }
    }
}

fn wait_timeout() -> BoxError {
    "Another GitHub command in this sandbox is still using its credentials. Try again shortly."
        .into()
}

#[derive(Clone, Copy)]
struct ReleaseState {
    guarded: bool,
    held: Option<bool>,
    fresh: bool,
}

fn release_state(result: &SandboxCommandResult) -> Option<ReleaseState> {
    if result.exit_code != 0 {
        return None;
    }
    let fields: Vec<_> = result.stdout.split_whitespace().collect();
    let [guarded, held, fresh] = fields.as_slice() else {
        return None;
    };
    if !matches!(*guarded, "0" | "1")
        || !matches!(*fresh, "0" | "1")
        || !matches!(*held, "0" | "1" | "unknown")
    {
        return None;
    }
    Some(ReleaseState {
        guarded: *guarded == "1",
        held: match *held {
            "1" => Some(true),
            "0" => Some(false),
            _ => None,
        },
        fresh: *fresh == "1",
    })
}

async fn release<C, Cleanup>(
    sandbox: &dyn SandboxSession,
    owner: &str,
    cleanup: C,
    _settings: &LockSettings,
) -> Result<(), BoxError>
where
    C: FnOnce() -> Cleanup,
    Cleanup: Future<Output = Result<(), BoxError>>,
{
    let state = sandbox
        .run_credential_control(
            SandboxCredentialControlCommand::BeginRelease {
                lease_id: owner.into(),
            },
            None,
        )
        .await
        .ok()
        .and_then(|result| release_state(&result));
    if state.is_some_and(|state| !state.guarded && !state.fresh && state.held.is_some()) {
        return Ok(());
    }
    let cleanup_result = if state.is_none_or(|state| state.held != Some(false)) {
        cleanup().await
    } else {
        Ok(())
    };
    let finished = sandbox
        .run_credential_control(
            SandboxCredentialControlCommand::FinishRelease {
                lease_id: owner.into(),
                guarded: state.is_some_and(|s| s.guarded),
                cleanup_confirmed: cleanup_result.is_ok(),
            },
            None,
        )
        .await;
    cleanup_result?;
    match finished {
        Ok(result) if result.exit_code == 0 => Ok(()),
        _ => Err("Could not release this sandbox's GitHub credential lock.".into()),
    }
}

#[cfg(all(test, unix))]
#[path = "credential_lock_tests.rs"]
mod tests;
