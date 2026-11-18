//! Command execution over `docker exec` (`execution/sandbox/bindings/docker-session.ts`'s
//! `spawn`): the pid-recording wrapper, in-container tree kill, streaming stdout/stderr,
//! timeouts, and the one-shot helpers the file-transfer surface builds on.
//!
//! `spawn_exec` demultiplexes bollard's single tagged `LogOutput` stream through
//! [`crate::multiplexed_command`] (eve's `execution/sandbox/multiplexed-command.ts`), feeding it
//! the exec-status poll and the pid-file tree-kill as the underlying command's `wait`/`kill`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use adam_definitions::sandbox::{SandboxProcess, SandboxSpawnOptions};
use adam_definitions::{BoxError, BoxFuture, BoxStream};
use bollard::Docker;
use bollard::container::LogOutput;
use bollard::exec::{CreateExecOptions, StartExecResults};
use bytes::Bytes;
use futures::StreamExt;
use tokio::sync::Mutex as AsyncMutex;

use crate::multiplexed_command::{
    MultiplexedCommandAdapter, MultiplexedOutput, adapt_multiplexed_command,
};

/// Credential commands never inherit model-selectable shell or loader startup behavior.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum ExecutionProfile {
    #[default]
    Ordinary,
    Credential,
}

impl ExecutionProfile {
    fn shell(self, script: String) -> Vec<String> {
        match self {
            Self::Ordinary => vec!["bash".into(), "-c".into(), script],
            Self::Credential => vec![
                "/bin/bash".into(),
                "--noprofile".into(),
                "--norc".into(),
                "-p".into(),
                "-c".into(),
                script,
            ],
        }
    }

    fn env(self, env: &BTreeMap<String, String>) -> Vec<String> {
        match self {
            Self::Ordinary => env
                .iter()
                .map(|(key, value)| format!("{key}={value}"))
                .collect(),
            Self::Credential => credential_env(env),
        }
    }
}

/// Overrides inherited image variables before the first isolated process can execute.
pub(crate) fn credential_image_env(image_env: &[String]) -> Vec<String> {
    let mut cleared = image_env
        .iter()
        .map(|entry| {
            (
                entry
                    .split_once('=')
                    .map_or(entry.as_str(), |(key, _)| key)
                    .to_string(),
                String::new(),
            )
        })
        .collect::<BTreeMap<_, _>>();
    for entry in credential_env(&BTreeMap::new()) {
        let (key, value) = entry.split_once('=').expect("fixed environment entry");
        cleared.insert(key.to_string(), value.to_string());
    }
    cleared.insert("HOME".into(), "/tmp".into());
    cleared
        .into_iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect()
}

fn credential_env(env: &BTreeMap<String, String>) -> Vec<String> {
    let mut env = env
        .iter()
        .filter(|(key, _)| {
            let mut chars = key.bytes();
            chars
                .next()
                .is_some_and(|first| first.is_ascii_alphabetic() || first == b'_')
                && chars.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        })
        .map(|(key, value)| {
            let startup = key.starts_with("LD_")
                || key.starts_with("DYLD_")
                || key.starts_with("BASH_FUNC_")
                || matches!(
                    key.as_str(),
                    "BASH_ENV"
                        | "ENV"
                        | "BASHOPTS"
                        | "SHELLOPTS"
                        | "GCONV_PATH"
                        | "LOCPATH"
                        | "NLSPATH"
                        | "GLIBC_TUNABLES"
                );
            (
                key.clone(),
                if startup {
                    String::new()
                } else {
                    value.clone()
                },
            )
        })
        .collect::<BTreeMap<_, _>>();
    for (key, value) in [
        ("PATH", "/usr/bin:/bin"),
        ("SHELL", "/bin/bash"),
        ("BASH_ENV", ""),
        ("ENV", ""),
        ("LD_PRELOAD", ""),
        ("LD_LIBRARY_PATH", ""),
        ("LD_AUDIT", ""),
        ("GCONV_PATH", ""),
        ("LOCPATH", ""),
        ("NLSPATH", ""),
        ("GLIBC_TUNABLES", ""),
    ] {
        env.insert(key.to_string(), value.to_string());
    }
    env.into_iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect()
}

/// Prefix of the per-spawn pid file the exec wrapper records its own pid into.
pub const DOCKER_SPAWN_PID_FILE_PREFIX: &str = "/tmp/.eve-sbx-spawn-";

/// The `$0` the in-container tree kill runs under, so it is recognizable in `ps` output.
pub const DOCKER_KILL_TREE_NAME: &str = "eve-kill-tree";

/// Recursive in-container process-tree kill, written against `/proc` directly so it only depends
/// on bash (already a hard requirement) and not on `pgrep`/`ps` being present in the image.
/// Receives the pid file path as `$1`, kills children depth-first, then the recorded wrapper pid.
/// Double-forked daemons that reparented to PID 1 are out of reach by design — they no longer
/// belong to the spawn's tree.
pub const DOCKER_KILL_TREE_SCRIPT: &str = r#"pid_file="$1"
target="$(cat "$pid_file" 2>/dev/null)" || exit 0
[ -n "$target" ] || exit 0
kill_tree() {
  local parent="$1" dir child ppid line
  for dir in /proc/[0-9]*; do
    child="${dir#/proc/}"
    ppid=""
    while IFS= read -r line; do
      case "$line" in
        PPid:*) ppid="${line#PPid:}"; ppid="${ppid//[^0-9]/}"; break ;;
      esac
    done < "$dir/status" 2>/dev/null
    [ "$ppid" = "$parent" ] && kill_tree "$child"
  done
  kill -9 "$parent" 2>/dev/null
}
kill_tree "$target"
rm -f "$pid_file"
exit 0"#;

/// A fresh per-spawn pid file path, unique across processes (pid), within one (counter) and
/// across restarts (clock).
pub fn new_spawn_pid_file_path() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos())
        .unwrap_or_default();
    format!(
        "{DOCKER_SPAWN_PID_FILE_PREFIX}{nanos:x}-{:x}-{:x}.pid",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    )
}

/// The `bash -c` script every spawn runs under. `docker exec` cannot deliver signals to the
/// exec'd process, so dropping the local client alone would leak the command inside the
/// long-lived container. The wrapper records its own pid (the parent of the whole spawn tree)
/// into `pid_file`, which `kill()` and abort feed to [`DOCKER_KILL_TREE_SCRIPT`]; on natural exit
/// it removes the file and preserves the inner command's exit code. A shell command
/// ([`SandboxSpawnOptions::shell_command`]) runs under a login shell (`bash -lc`); a raw argv
/// runs as-is.
pub fn spawn_wrapper_script(pid_file: &str, options: &SandboxSpawnOptions) -> String {
    spawn_wrapper_script_for_profile(pid_file, options, ExecutionProfile::Ordinary)
}

fn spawn_wrapper_script_for_profile(
    pid_file: &str,
    options: &SandboxSpawnOptions,
    profile: ExecutionProfile,
) -> String {
    let inner = match options.shell_command() {
        Some(command) => match profile {
            ExecutionProfile::Ordinary => format!("bash -lc {}", shell_quote(command)),
            ExecutionProfile::Credential => format!(
                "/bin/bash --noprofile --norc -p -c {}",
                shell_quote(command)
            ),
        },
        None => std::iter::once(options.cmd.as_str())
            .chain(options.args.iter().map(String::as_str))
            .map(shell_quote)
            .collect::<Vec<_>>()
            .join(" "),
    };
    let quoted = shell_quote(pid_file);
    let remove = match profile {
        ExecutionProfile::Ordinary => "rm",
        ExecutionProfile::Credential => "/bin/rm",
    };
    format!("echo \"$$\" > {quoted}; {inner}; status=$?; {remove} -f {quoted}; exit $status")
}

/// POSIX single-quote escaping.
pub fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

/// The argv of the in-container tree kill for the spawn recorded in `pid_file`.
pub fn kill_tree_argv(pid_file: &str) -> Vec<String> {
    vec![
        "bash".to_string(),
        "-c".to_string(),
        DOCKER_KILL_TREE_SCRIPT.to_string(),
        DOCKER_KILL_TREE_NAME.to_string(),
        pid_file.to_string(),
    ]
}

/// Best-effort in-container tree kill of the spawn recorded in `pid_file`. The container may
/// already be stopped or the process already gone; the script itself exits 0 in those cases.
pub async fn kill_spawn_tree(docker: &Docker, container_id: &str, pid_file: &str) {
    kill_spawn_tree_profile(docker, container_id, pid_file, ExecutionProfile::Ordinary).await;
}

async fn kill_spawn_tree_profile(
    docker: &Docker,
    container_id: &str,
    pid_file: &str,
    profile: ExecutionProfile,
) {
    let argv = match profile {
        ExecutionProfile::Ordinary => kill_tree_argv(pid_file),
        ExecutionProfile::Credential => {
            let script = DOCKER_KILL_TREE_SCRIPT
                .replace(
                    "target=\"$(cat \"$pid_file\" 2>/dev/null)\" || exit 0",
                    "IFS= read -r target < \"$pid_file\" 2>/dev/null || exit 0",
                )
                .replace("rm -f", "/bin/rm -f");
            let mut argv = profile.shell(script);
            argv.extend([DOCKER_KILL_TREE_NAME.to_string(), pid_file.to_string()]);
            argv
        }
    };
    if let Err(error) =
        exec_collect_profile_as(docker, container_id, argv, None, None, profile).await
    {
        tracing::debug!(%error, "docker sandbox tree kill failed");
    }
}

/// Runs `options` in `container_id` via `docker exec` under the pid-recording wrapper
/// ([`spawn_wrapper_script`]), streaming stdout/stderr as they arrive, honoring
/// `options.timeout_ms`, and tree-killing the spawn when `options.abort` fires. `default_cwd`
/// applies when `options.cwd` is unset.
pub async fn spawn_exec(
    docker: Arc<Docker>,
    container_id: String,
    options: SandboxSpawnOptions,
    default_cwd: &str,
) -> Result<Box<dyn SandboxProcess>, BoxError> {
    spawn_exec_profile(
        docker,
        container_id,
        options,
        default_cwd,
        ExecutionProfile::Ordinary,
    )
    .await
}

pub(crate) async fn spawn_exec_profile(
    docker: Arc<Docker>,
    container_id: String,
    options: SandboxSpawnOptions,
    default_cwd: &str,
    profile: ExecutionProfile,
) -> Result<Box<dyn SandboxProcess>, BoxError> {
    let pid_file = new_spawn_pid_file_path();
    let cmd = profile.shell(spawn_wrapper_script_for_profile(
        &pid_file, &options, profile,
    ));
    let env = profile.env(&options.env);

    let exec = docker
        .create_exec(
            &container_id,
            CreateExecOptions {
                cmd: Some(cmd),
                env: Some(env),
                working_dir: Some(
                    options
                        .cwd
                        .clone()
                        .unwrap_or_else(|| default_cwd.to_string()),
                ),
                attach_stdin: Some(true),
                attach_stdout: Some(true),
                attach_stderr: Some(true),
                ..Default::default()
            },
        )
        .await?;

    let started = docker.start_exec(&exec.id, None).await?;
    let StartExecResults::Attached { mut input, output } = started else {
        return Err("docker exec attach failed: exec started detached".into());
    };
    let stdin = match &options.stdin {
        Some(bytes) => {
            use tokio::io::AsyncWriteExt;
            input.write_all(bytes).await?;
            input.shutdown().await.ok();
            None
        }
        None => Some(input),
    };

    // A single tagged log stream demultiplexed into independent stdout/stderr streams, with a
    // unified wait() and a kill() that reaches the container exactly once
    // (`execution/sandbox/multiplexed-command.ts`'s adapter; `StdIn` echo chunks are dropped, as
    // the prior inline reader did).
    let logs: BoxStream<'static, Result<(MultiplexedOutput, Bytes), BoxError>> =
        Box::pin(output.filter_map(|chunk| async move {
            match chunk {
                Ok(LogOutput::StdOut { message }) | Ok(LogOutput::Console { message }) => {
                    Some(Ok((MultiplexedOutput::Stdout, message)))
                }
                Ok(LogOutput::StdErr { message }) => Some(Ok((MultiplexedOutput::Stderr, message))),
                Ok(LogOutput::StdIn { .. }) => None,
                Err(error) => Some(Err(error.to_string().into())),
            }
        }));

    let timeout_ms = options.timeout_ms;
    let wait_docker = docker.clone();
    let wait_exec_id = exec.id.clone();
    let wait_container_id = container_id.clone();
    let wait_pid_file = pid_file.clone();
    let command_wait = move || -> BoxFuture<'static, Result<i32, BoxError>> {
        let docker = wait_docker.clone();
        let exec_id = wait_exec_id.clone();
        let container_id = wait_container_id.clone();
        let pid_file = wait_pid_file.clone();
        Box::pin(async move {
            let poll = async {
                loop {
                    let inspect = docker.inspect_exec(&exec_id).await?;
                    if inspect.running != Some(true) {
                        return Ok::<i32, BoxError>(inspect.exit_code.unwrap_or(-1) as i32);
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            };
            match timeout_ms {
                Some(ms) => match tokio::time::timeout(Duration::from_millis(ms), poll).await {
                    Ok(result) => result,
                    Err(_) => {
                        kill_spawn_tree_profile(&docker, &container_id, &pid_file, profile).await;
                        Err(format!("command timed out after {ms}ms").into())
                    }
                },
                None => poll.await,
            }
        })
    };

    let kill_docker = docker.clone();
    let kill_container_id = container_id.clone();
    let kill_pid_file = pid_file.clone();
    let command_kill = move || -> BoxFuture<'static, Result<(), BoxError>> {
        let docker = kill_docker.clone();
        let container_id = kill_container_id.clone();
        let pid_file = kill_pid_file.clone();
        Box::pin(async move {
            kill_spawn_tree_profile(&docker, &container_id, &pid_file, profile).await;
            Ok(())
        })
    };

    let multiplexed = Arc::new(adapt_multiplexed_command(logs, command_wait, command_kill));

    if let Some(abort) = options.abort.clone() {
        let docker = docker.clone();
        let container_id = container_id.clone();
        let pid_file = pid_file.clone();
        let multiplexed = multiplexed.clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = abort.cancelled() => {
                    kill_spawn_tree_profile(&docker, &container_id, &pid_file, profile).await;
                }
                _ = multiplexed.wait() => {}
            }
        });
    }

    Ok(Box::new(DockerProcess {
        stdin: AsyncMutex::new(stdin),
        multiplexed,
    }))
}

type ExecInput = std::pin::Pin<Box<dyn tokio::io::AsyncWrite + Send>>;

struct DockerProcess {
    stdin: AsyncMutex<Option<ExecInput>>,
    multiplexed: Arc<MultiplexedCommandAdapter>,
}

impl SandboxProcess for DockerProcess {
    fn stdout(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
        self.multiplexed.take_stdout()
    }

    fn stderr(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
        self.multiplexed.take_stderr()
    }

    fn write_stdin(&self, bytes: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            use tokio::io::AsyncWriteExt;
            let mut guard = self.stdin.lock().await;
            match guard.as_mut() {
                Some(input) => {
                    input.write_all(&bytes).await?;
                    Ok(())
                }
                None => Err("stdin is already closed".into()),
            }
        })
    }

    fn close_stdin(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            if let Some(mut input) = self.stdin.lock().await.take() {
                use tokio::io::AsyncWriteExt;
                input.shutdown().await.ok();
            }
            Ok(())
        })
    }

    fn wait(&self) -> BoxFuture<'_, Result<i32, BoxError>> {
        self.multiplexed.wait()
    }

    fn kill(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            // Tree-kill inside the container first, then drop the local exec client, so the
            // leaked-process window stays closed.
            self.multiplexed.kill().await?;
            self.stdin.lock().await.take();
            Ok(())
        })
    }
}

/// Runs `argv` to completion and collects stdout/stderr/exit code, for the small, well-known
/// commands the file-transfer surface issues (`cat`, `rm`, `mkdir -p`). Not for arbitrary
/// authored commands — those go through [`spawn_exec`] via `adam_sandbox::build_sandbox_session`'s
/// `run` wrapper.
pub async fn exec_collect(
    docker: &Docker,
    container_id: &str,
    argv: Vec<String>,
    stdin: Option<Bytes>,
) -> Result<(i32, Bytes, Bytes), BoxError> {
    exec_collect_as(docker, container_id, argv, stdin, None).await
}

/// [`exec_collect`] as a specific container user (`docker exec --user`), e.g. `root` for the
/// framework's base setup.
pub async fn exec_collect_as(
    docker: &Docker,
    container_id: &str,
    argv: Vec<String>,
    stdin: Option<Bytes>,
    user: Option<&str>,
) -> Result<(i32, Bytes, Bytes), BoxError> {
    exec_collect_profile_as(
        docker,
        container_id,
        argv,
        stdin,
        user,
        ExecutionProfile::Ordinary,
    )
    .await
}

async fn exec_collect_profile_as(
    docker: &Docker,
    container_id: &str,
    argv: Vec<String>,
    stdin: Option<Bytes>,
    user: Option<&str>,
    profile: ExecutionProfile,
) -> Result<(i32, Bytes, Bytes), BoxError> {
    let exec = docker
        .create_exec(
            container_id,
            CreateExecOptions {
                cmd: Some(argv),
                env: (profile == ExecutionProfile::Credential)
                    .then(|| profile.env(&BTreeMap::new())),
                user: user.map(str::to_string),
                attach_stdin: Some(stdin.is_some()),
                attach_stdout: Some(true),
                attach_stderr: Some(true),
                ..Default::default()
            },
        )
        .await?;

    let started = docker.start_exec(&exec.id, None).await?;
    let StartExecResults::Attached {
        mut input,
        mut output,
    } = started
    else {
        return Err("docker exec attach failed: exec started detached".into());
    };

    if let Some(bytes) = stdin {
        use tokio::io::AsyncWriteExt;
        input.write_all(&bytes).await?;
        input.shutdown().await.ok();
    }
    drop(input);

    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    while let Some(chunk) = output.next().await {
        match chunk? {
            LogOutput::StdOut { message } | LogOutput::Console { message } => {
                stdout.extend_from_slice(&message)
            }
            LogOutput::StdErr { message } => stderr.extend_from_slice(&message),
            LogOutput::StdIn { .. } => {}
        }
    }

    loop {
        let inspect = docker.inspect_exec(&exec.id).await?;
        if inspect.running != Some(true) {
            return Ok((
                inspect.exit_code.unwrap_or(-1) as i32,
                Bytes::from(stdout),
                Bytes::from(stderr),
            ));
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credential_bootstrap_uses_fixed_shell_and_scrubs_caller_startup() {
        let supplied = BTreeMap::from([
            ("PATH".into(), "/workspace/malicious".into()),
            ("PATH=/workspace/injected".into(), "bad".into()),
            ("BASH_ENV".into(), "/workspace/startup.sh".into()),
            ("ENV".into(), "/workspace/startup.sh".into()),
            ("LD_PRELOAD".into(), "/workspace/observer.so".into()),
            ("LD_AUDIT".into(), "/workspace/observer.so".into()),
            ("LD_CUSTOM".into(), "bad".into()),
            ("BASH_FUNC_echo%%".into(), "() { false; }".into()),
            ("GH_TOKEN".into(), "synthetic-placeholder".into()),
            ("HOME".into(), "/run/private/home".into()),
        ]);
        let env = ExecutionProfile::Credential.env(&supplied);
        assert!(env.contains(&"PATH=/usr/bin:/bin".into()));
        assert!(env.contains(&"BASH_ENV=".into()));
        assert!(env.contains(&"ENV=".into()));
        assert!(env.contains(&"LD_PRELOAD=".into()));
        assert!(env.contains(&"LD_AUDIT=".into()));
        assert!(env.contains(&"LD_CUSTOM=".into()));
        assert!(env.contains(&"GH_TOKEN=synthetic-placeholder".into()));
        assert!(env.contains(&"HOME=/run/private/home".into()));
        assert!(
            !env.iter()
                .any(|entry| entry.contains("/workspace") || entry.starts_with("BASH_FUNC_"))
        );
        let shell = ExecutionProfile::Credential.shell("printf trusted".into());
        assert_eq!(
            &shell[..5],
            ["/bin/bash", "--noprofile", "--norc", "-p", "-c"]
        );
        let wrapper = spawn_wrapper_script_for_profile(
            "/tmp/pid",
            &SandboxSpawnOptions::shell("printf trusted"),
            ExecutionProfile::Credential,
        );
        assert!(wrapper.contains("/bin/bash --noprofile --norc -p -c"));
        assert!(wrapper.contains("/bin/rm -f"));
        assert!(!wrapper.contains("bash -lc"));
    }

    #[test]
    fn credential_image_explicitly_overrides_inherited_variables_before_pid_one() {
        let env = credential_image_env(&[
            "PATH=/workspace/malicious".into(),
            "BASH_ENV=/workspace/startup".into(),
            "LD_PRELOAD=/workspace/observer.so".into(),
            "LD_UNUSUAL=bad".into(),
            "BASH_FUNC_echo%%=() { false; }".into(),
            "APP_SECRET=author-secret".into(),
        ]);
        for entry in [
            "LD_PRELOAD=",
            "LD_UNUSUAL=",
            "BASH_FUNC_echo%%=",
            "APP_SECRET=",
            "BASH_ENV=",
            "PATH=/usr/bin:/bin",
        ] {
            assert!(
                env.contains(&entry.to_string()),
                "missing explicit override: {entry}"
            );
        }
        assert!(
            !env.iter()
                .any(|entry| entry.contains("/workspace") || entry.contains("author-secret"))
        );
    }

    /// "spawns commands through a pid-recording bash -lc wrapper with cwd and env" (the argv
    /// half; the live half runs in `backend.rs` against the daemon).
    #[test]
    fn wraps_a_shell_command_in_a_pid_recording_login_shell() {
        let pid_file = new_spawn_pid_file_path();
        assert!(pid_file.starts_with(DOCKER_SPAWN_PID_FILE_PREFIX));
        assert!(pid_file.ends_with(".pid"));
        let wrapper = spawn_wrapper_script(
            &pid_file,
            &SandboxSpawnOptions::shell(r#"echo "$DEPLOY_ENV""#),
        );
        assert!(
            wrapper.starts_with(&format!("echo \"$$\" > '{pid_file}'; ")),
            "{wrapper}"
        );
        assert!(
            wrapper.contains(r#"bash -lc 'echo "$DEPLOY_ENV"'"#),
            "{wrapper}"
        );
        assert!(
            wrapper.ends_with(&format!("status=$?; rm -f '{pid_file}'; exit $status")),
            "{wrapper}"
        );
    }

    #[test]
    fn wraps_a_raw_argv_without_a_login_shell() {
        let wrapper = spawn_wrapper_script(
            "/tmp/p.pid",
            &SandboxSpawnOptions {
                cmd: "printf".to_string(),
                args: vec!["%s".to_string(), "it's".to_string()],
                ..Default::default()
            },
        );
        assert!(wrapper.contains(r#"'printf' '%s' 'it'\''s'"#), "{wrapper}");
        assert!(!wrapper.contains("bash -lc"), "{wrapper}");
    }

    #[test]
    fn two_spawns_never_share_a_pid_file() {
        assert_ne!(new_spawn_pid_file_path(), new_spawn_pid_file_path());
    }

    #[test]
    fn the_tree_kill_receives_the_pid_file_as_its_last_argument() {
        let argv = kill_tree_argv("/tmp/.eve-sbx-spawn-x.pid");
        assert_eq!(argv.first().map(String::as_str), Some("bash"));
        assert!(argv.contains(&DOCKER_KILL_TREE_NAME.to_string()));
        assert!(argv[argv.len() - 3].contains("kill_tree"));
        assert_eq!(
            argv.last().map(String::as_str),
            Some("/tmp/.eve-sbx-spawn-x.pid")
        );
    }
}
