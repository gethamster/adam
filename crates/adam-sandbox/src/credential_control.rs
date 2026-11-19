//! Fixed credential-control programs shared by providers and the Git lease algorithm.
//! This builder selects code; it grants no access. Providers must bind the directory to the
//! exact native credential-command handle before executing an action.
use adam_definitions::{
    BoxError,
    context::CancelToken,
    sandbox::{SandboxCredentialControlCommand, SandboxRunOptions},
};

pub use adam_definitions::sandbox::CREDENTIAL_LEASE_LOCK_FILE as LEASE_LOCK_FILE;
const BUSY_EXIT_CODE: i32 = 75;
const STALE_SECONDS: u64 = 600;
const GUARD_STALE_SECONDS: u64 = 60;
const RELEASE_FRESH_SECONDS: u64 = STALE_SECONDS - 60;

pub fn credential_control_options(
    command: SandboxCredentialControlCommand,
    control_root: &str,
    abort: Option<&CancelToken>,
) -> Result<Option<SandboxRunOptions>, BoxError> {
    let (script, owner, flags) = match command {
        SandboxCredentialControlCommand::Probe => return Ok(None),
        SandboxCredentialControlCommand::Acquire { lease_id } => {
            (acquire_command(), lease_id, None)
        }
        SandboxCredentialControlCommand::BeginRelease { lease_id } => {
            (begin_release_command(), lease_id, None)
        }
        SandboxCredentialControlCommand::FinishRelease {
            lease_id,
            guarded,
            cleanup_confirmed,
        } => (
            finish_release_command(),
            lease_id,
            Some((guarded, cleanup_confirmed)),
        ),
    };
    if owner.is_empty() || owner.len() > 256 || owner.chars().any(char::is_control) {
        return Err("Invalid GitHub credential lock owner.".into());
    }
    if !control_root.starts_with('/')
        || control_root == "/"
        || control_root.chars().any(char::is_control)
        || control_root
            .split('/')
            .any(|part| matches!(part, "." | ".."))
    {
        return Err("Credential control requires an attested private directory.".into());
    }
    let path = format!("{}/{LEASE_LOCK_FILE}", control_root.trim_end_matches('/'));
    let mut options = command_options(script, &owner, &path, abort);
    if let Some((guarded, clean)) = flags {
        options.env.insert(
            "ADAM_GITHUB_LOCK_GUARDED".into(),
            if guarded { "1" } else { "0" }.into(),
        );
        options.env.insert(
            "ADAM_GITHUB_LOCK_CLEAN".into(),
            if clean { "1" } else { "0" }.into(),
        );
    }
    Ok(Some(options))
}

fn command_options(
    script: String,
    owner: &str,
    path: &str,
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
        .insert("ADAM_GITHUB_LOCK_PATH".into(), path.to_string());
    options
        .env
        .insert("ADAM_GITHUB_GUARD_PATH".into(), format!("{path}.guard"));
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
held=unknown
if observed=$(cat "$lock/owner" 2>/dev/null); then
  held=0
  [ "$observed" = "$owner" ] && held=1
fi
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
