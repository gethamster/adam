//! Credential serialization shared by every session that uses the same sandbox filesystem.
//!
//! This is distinct from the provider's generation/ownership lease. The directory lock lives
//! inside the sandbox so independently constructed handles and contributor processes contend.

use std::future::Future;
use std::time::Duration;

use adam_definitions::BoxError;
use adam_definitions::context::CancelToken;
use adam_definitions::sandbox::{SandboxCommandResult, SandboxRunOptions, SandboxSession};

pub const LEASE_LOCK_FILE: &str = "github-lease.lock";
pub const LEASE_WAIT: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(250);
const BUSY_EXIT_CODE: i32 = 75;
const STALE_SECONDS: u64 = 600;
const GUARD_STALE_SECONDS: u64 = 60;
const RELEASE_FRESH_SECONDS: u64 = STALE_SECONDS - 60;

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
    let deadline = tokio::time::Instant::now() + settings.wait;
    loop {
        if abort.is_cancelled() {
            return Err("GitHub credential lock wait was cancelled.".into());
        }
        let attempt = sandbox.run(command(acquire_command(), owner, settings, Some(abort)));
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
    held: bool,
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
    if !fields.iter().all(|field| matches!(*field, "0" | "1")) {
        return None;
    }
    Some(ReleaseState {
        guarded: *guarded == "1",
        held: *held == "1",
        fresh: *fresh == "1",
    })
}

async fn release<C, Cleanup>(
    sandbox: &dyn SandboxSession,
    owner: &str,
    cleanup: C,
    settings: &LockSettings,
) -> Result<(), BoxError>
where
    C: FnOnce() -> Cleanup,
    Cleanup: Future<Output = Result<(), BoxError>>,
{
    let state = sandbox
        .run(command(begin_release_command(), owner, settings, None))
        .await
        .ok()
        .and_then(|result| release_state(&result));
    if state.is_some_and(|state| !state.guarded && !state.fresh) {
        return Ok(());
    }
    let cleanup_result = if state.is_none_or(|state| state.held) {
        cleanup().await
    } else {
        Ok(())
    };
    let mut finish = command(finish_release_command(), owner, settings, None);
    finish.env.insert(
        "ADAM_GITHUB_LOCK_GUARDED".into(),
        if state.is_some_and(|s| s.guarded) {
            "1"
        } else {
            "0"
        }
        .into(),
    );
    finish.env.insert(
        "ADAM_GITHUB_LOCK_CLEAN".into(),
        if cleanup_result.is_ok() { "1" } else { "0" }.into(),
    );
    let finished = sandbox.run(finish).await;
    cleanup_result?;
    match finished {
        Ok(result) if result.exit_code == 0 => Ok(()),
        _ => Err("Could not release this sandbox's GitHub credential lock.".into()),
    }
}

fn command(
    script: String,
    owner: &str,
    settings: &LockSettings,
    abort: Option<&CancelToken>,
) -> SandboxRunOptions {
    let mut options = SandboxRunOptions {
        cmd: "/bin/bash".into(),
        args: vec![
            "--noprofile".into(),
            "--norc".into(),
            "-p".into(),
            "-c".into(),
            script,
        ],
        env: std::collections::BTreeMap::from([
            ("PATH".into(), "/usr/bin:/bin".into()),
            ("BASH_ENV".into(), "/dev/null".into()),
            ("ENV".into(), "/dev/null".into()),
            ("LD_PRELOAD".into(), String::new()),
            ("LD_LIBRARY_PATH".into(), String::new()),
        ]),
        ..Default::default()
    };
    // The logging wrapper records command text, not environment values. Never embed the
    // owner in the script, and never use a credential placeholder as the lock identity.
    options
        .env
        .insert("ADAM_GITHUB_LOCK_PATH".into(), settings.path.clone());
    options.env.insert(
        "ADAM_GITHUB_GUARD_PATH".into(),
        format!("{}.guard", settings.path),
    );
    options
        .env
        .insert("ADAM_GITHUB_LOCK_OWNER".into(), owner.into());
    options.abort = abort.cloned();
    options.timeout_ms = Some(5_000);
    options
}

const AGE: &str = r#"age() {
  now=$(date +%s) || return 1
  modified=$(stat -c %Y -- "$1" 2>/dev/null || stat -f %m "$1" 2>/dev/null || printf '%s' "$now")
  case "$modified" in ''|*[!0-9]*) modified=$now ;; esac
  if [ "$now" -ge "$modified" ]; then printf '%s' "$((now - modified))"; else printf '0'; fi
}
lock=$ADAM_GITHUB_LOCK_PATH
guard=$ADAM_GITHUB_GUARD_PATH
owner=$ADAM_GITHUB_LOCK_OWNER
umask 077
"#;

fn acquire_command() -> String {
    format!(
        r#"{AGE}
if mkdir "$lock" 2>/dev/null; then
  if printf '%s' "$owner" > "$lock/owner"; then exit 0; fi
  rmdir "$lock" 2>/dev/null
  exit 1
fi
[ "$(age "$lock")" -ge {STALE_SECONDS} ] || exit {BUSY_EXIT_CODE}
if ! mkdir "$guard" 2>/dev/null; then
  [ "$(age "$guard")" -ge {GUARD_STALE_SECONDS} ] && rmdir "$guard" 2>/dev/null
  exit {BUSY_EXIT_CODE}
fi
[ "$(age "$lock")" -ge {STALE_SECONDS} ] && rm -rf "$lock"
status={BUSY_EXIT_CODE}
if mkdir "$lock" 2>/dev/null; then
  if printf '%s' "$owner" > "$lock/owner"; then status=0; else status=1; fi
fi
rmdir "$guard" 2>/dev/null
exit "$status"
"#
    )
}

fn begin_release_command() -> String {
    format!(
        r#"{AGE}
guarded=0
for _ in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20; do
  if mkdir "$guard" 2>/dev/null; then guarded=1; break; fi
  [ "$(age "$guard")" -ge {GUARD_STALE_SECONDS} ] && rmdir "$guard" 2>/dev/null
  sleep 0.1
done
fresh=0
[ "$(age "$lock")" -lt {RELEASE_FRESH_SECONDS} ] && fresh=1
held=0
[ "$(cat "$lock/owner" 2>/dev/null)" = "$owner" ] && held=1
printf '%s %s %s' "$guarded" "$held" "$fresh"
"#
    )
}

fn finish_release_command() -> String {
    r#"lock=$ADAM_GITHUB_LOCK_PATH
guard=$ADAM_GITHUB_GUARD_PATH
owner=$ADAM_GITHUB_LOCK_OWNER
status=0
if [ "$ADAM_GITHUB_LOCK_CLEAN" = 1 ] && [ "$(cat "$lock/owner" 2>/dev/null)" = "$owner" ]; then
  rm -rf "$lock" || status=1
fi
if [ "$ADAM_GITHUB_LOCK_GUARDED" = 1 ]; then rmdir "$guard" 2>/dev/null || status=1; fi
exit "$status"
"#
    .into()
}

#[cfg(all(test, unix))]
#[path = "credential_lock_tests.rs"]
mod tests;
