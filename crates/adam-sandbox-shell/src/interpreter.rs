//! Wraps one persistent `brush_core::Shell` per sandbox session: this is the layer that gives
//! commands eve's just-bash-style "working-directory tracking across commands" — unlike
//! `adam-sandbox-process`, which spawns a stateless subprocess per `run`/`spawn` call, a bash
//! interpreter's `cd`, exported variables, aliases and functions must persist from one command to
//! the next within the same session, so [`ShellInterpreter`] owns one `Shell` for its whole
//! lifetime behind a `tokio::sync::Mutex` (commands within a session run one at a time; that
//! matches a real terminal, which has exactly one foreground job at a time too).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use adam_definitions::sandbox::{SandboxProcess, SandboxSpawnOptions};
use adam_definitions::{BoxError, BoxFuture, BoxStream};
use brush_builtins::{BuiltinSet, ShellBuilderExt as _};
use brush_core::{ExecutionParameters, Shell, ShellVariable, SourceInfo};
use bytes::Bytes;
use futures::StreamExt;
use parking_lot::Mutex as SyncMutex;

use crate::capture::{CaptureBuffer, StdinSource};
use crate::coreutils::{self, JAIL_ROOT_VAR};
use crate::jail::Jail;
use crate::jailed_cd::JailedCdCommand;
use crate::shell_quote::shell_quote;

/// Environment variables an authored `SandboxRunOptions.env` may not override, because doing so
/// would either widen the jail (`__ADAM_SANDBOX_JAIL_ROOT`) or reintroduce real-binary lookup
/// (`PATH`; this backend runs no external processes, matching eve's just-bash).
const PROTECTED_VARS: &[&str] = &[JAIL_ROOT_VAR, "PATH"];

/// One session's persistent bash interpreter.
pub struct ShellInterpreter {
    // `Arc` (not a bare `tokio::sync::Mutex<Shell>`) so `run` can move a handle into
    // `tokio::task::spawn_blocking` — see `run`'s doc comment for why that is what makes a
    // timeout/cancellation actually able to fire against a CPU-bound script.
    shell: Arc<tokio::sync::Mutex<Shell>>,
    jail: Arc<Jail>,
}

impl ShellInterpreter {
    /// Builds a fresh interpreter rooted at `root_path` (created if missing), with `HOME` and
    /// the jail-root marker pointed at it, `PATH` empty (so command lookup can only ever resolve
    /// a registered builtin — no real binaries, matching eve's just-bash), and `env` applied as
    /// additional exported variables.
    pub async fn new(
        root_path: &Path,
        env: &std::collections::BTreeMap<String, String>,
    ) -> Result<Self, BoxError> {
        let jail = Arc::new(Jail::open(root_path)?);
        let root_display = jail.root_path.to_string_lossy().into_owned();

        let mut jail_root_var = ShellVariable::new(root_display.clone());
        jail_root_var.set_readonly();

        let mut builder = Shell::builder()
            .working_dir(jail.root_path.clone())
            .do_not_inherit_env(true)
            .default_builtins(BuiltinSet::BashMode)
            .var(JAIL_ROOT_VAR, jail_root_var)
            .var("HOME", ShellVariable::new(root_display.clone()))
            .var("PWD", ShellVariable::new(root_display))
            .var("PATH", ShellVariable::new(String::new()));

        for (key, value) in env {
            if PROTECTED_VARS.contains(&key.as_str()) {
                continue;
            }
            builder = builder.var(key.clone(), ShellVariable::new(value.clone()));
        }

        let mut shell = builder
            .build()
            .await
            .map_err(|error| -> BoxError { error.to_string().into() })?;

        coreutils::register(&mut shell);
        shell.register_builtin(
            "cd",
            brush_core::builtins::builtin::<
                JailedCdCommand,
                brush_core::extensions::DefaultShellExtensions,
            >(),
        );

        Ok(Self {
            shell: Arc::new(tokio::sync::Mutex::new(shell)),
            jail,
        })
    }

    pub fn jail(&self) -> &Arc<Jail> {
        &self.jail
    }

    /// Runs one command line to completion.
    ///
    /// This backend has no notion of a still-running, independently pollable process the way a
    /// real subprocess does — a bash interpreter's state must advance in strict command order —
    /// so `run` finishes the whole script before returning; see the module doc comment and the
    /// [`SandboxProcess`] impl below for what that means for `write_stdin`/`kill`.
    ///
    /// The actual interpretation happens inside [`tokio::task::spawn_blocking`], not as a plain
    /// `.await`ed future, on purpose: `brush_core::Shell::run_string` is ordinary synchronous
    /// Rust control flow (a `while` loop with no internal `.await`), so once polled it would run
    /// to completion without ever yielding back to the executor — a `tokio::select!` racing it
    /// against a timeout or cancellation future would never actually get to poll the other
    /// branch until the CPU-bound script finished on its own, defeating the timeout entirely.
    /// Driving it from a blocking-pool thread instead means the `JoinHandle` we race against the
    /// timer really can be preempted: on timeout/cancellation we simply stop awaiting that
    /// handle and report the outcome to the caller immediately. The orphaned blocking thread
    /// itself keeps running the script to completion in the background (there is no safe way to
    /// kill a raw OS thread from Rust), holding this interpreter's `shell` lock until it does —
    /// so a later `run` call on the *same* session will correctly (and harmlessly) wait for it,
    /// exactly as a real terminal would still be occupied by a foreground job you gave up
    /// waiting on without `kill -9`.
    pub async fn run(
        &self,
        options: SandboxSpawnOptions,
    ) -> Result<Box<dyn SandboxProcess>, BoxError> {
        let script = build_script(&options);

        let stdout = CaptureBuffer::new();
        let stderr = CaptureBuffer::new();
        let stdin = StdinSource::new(options.stdin.map(|b| b.to_vec()).unwrap_or_default());

        let mut params = ExecutionParameters::default();
        params.set_fd(
            brush_core::openfiles::OpenFiles::STDIN_FD,
            stdin.open_file(),
        );
        params.set_fd(
            brush_core::openfiles::OpenFiles::STDOUT_FD,
            stdout.open_file(),
        );
        params.set_fd(
            brush_core::openfiles::OpenFiles::STDERR_FD,
            stderr.open_file(),
        );

        let call_env = options.env.clone();
        let shell = self.shell.clone();
        let runtime_handle = tokio::runtime::Handle::current();
        let join_handle = tokio::task::spawn_blocking(move || {
            runtime_handle.block_on(async move {
                let mut shell = shell.lock().await;
                for (key, value) in &call_env {
                    if PROTECTED_VARS.contains(&key.as_str()) {
                        continue;
                    }
                    // Applied as a global export, so it is visible to this command and persists
                    // for later commands in the same session, matching how a real shell's
                    // caller-visible environment behaves once assigned with `export`.
                    let _ = shell.set_env_global(key, ShellVariable::new(value.clone()));
                }
                let source_info = SourceInfo::from("adam-sandbox-shell");
                shell.run_string(script, &source_info, &params).await
            })
        });

        let outcome = match (options.timeout_ms, options.abort) {
            (Some(ms), Some(abort)) => {
                tokio::select! {
                    result = join_handle => TimeoutOutcome::Completed(result),
                    () = tokio::time::sleep(Duration::from_millis(ms)) => TimeoutOutcome::TimedOut,
                    () = abort.cancelled() => TimeoutOutcome::Cancelled,
                }
            }
            (Some(ms), None) => {
                match tokio::time::timeout(Duration::from_millis(ms), join_handle).await {
                    Ok(result) => TimeoutOutcome::Completed(result),
                    Err(_) => TimeoutOutcome::TimedOut,
                }
            }
            (None, Some(abort)) => {
                tokio::select! {
                    result = join_handle => TimeoutOutcome::Completed(result),
                    () = abort.cancelled() => TimeoutOutcome::Cancelled,
                }
            }
            (None, None) => TimeoutOutcome::Completed(join_handle.await),
        };

        let (exit_code, extra_stderr) = match outcome {
            TimeoutOutcome::Completed(Ok(Ok(result))) => {
                (i32::from(u8::from(result.exit_code)), None)
            }
            TimeoutOutcome::Completed(Ok(Err(error))) => (1, Some(error.to_string())),
            TimeoutOutcome::Completed(Err(join_error)) => (1, Some(join_error.to_string())),
            TimeoutOutcome::TimedOut => (
                124,
                Some(format!(
                    "command timed out after {}ms",
                    options.timeout_ms.unwrap_or_default()
                )),
            ),
            TimeoutOutcome::Cancelled => (130, Some("command was cancelled".to_string())),
        };

        let mut stderr_bytes = stderr.drain();
        if let Some(extra) = extra_stderr {
            if !stderr_bytes.is_empty() && !stderr_bytes.ends_with(b"\n") {
                stderr_bytes.push(b'\n');
            }
            stderr_bytes.extend_from_slice(extra.as_bytes());
            stderr_bytes.push(b'\n');
        }

        Ok(Box::new(CompletedProcess {
            exit_code,
            stdout: SyncMutex::new(Some(stdout.drain())),
            stderr: SyncMutex::new(Some(stderr_bytes)),
        }))
    }
}

enum TimeoutOutcome {
    Completed(
        Result<Result<brush_core::ExecutionResult, brush_core::Error>, tokio::task::JoinError>,
    ),
    TimedOut,
    Cancelled,
}

/// Builds the single shell-command-line string to feed `run_string`: the canonical
/// `bash -c <command>` form runs verbatim; anything else is treated as
/// `cmd arg1 arg2 ...` and shell-quoted token by token (mirroring eve's just-bash runtime,
/// which does the same for its `runCommand({ cmd, args })` object form). `options.cwd`, when
/// given, wraps the command in a subshell `cd` exactly like eve's
/// `( cd <quoted> && <command> )`.
fn build_script(options: &SandboxSpawnOptions) -> String {
    let inner = match options.shell_command() {
        Some(command) => command.to_string(),
        None => {
            let mut parts = vec![shell_quote(&options.cmd)];
            parts.extend(options.args.iter().map(|arg| shell_quote(arg)));
            parts.join(" ")
        }
    };
    match &options.cwd {
        Some(cwd) => format!("( cd {} && {inner} )", shell_quote(cwd)),
        None => inner,
    }
}

struct CompletedProcess {
    exit_code: i32,
    stdout: SyncMutex<Option<Vec<u8>>>,
    stderr: SyncMutex<Option<Vec<u8>>>,
}

impl SandboxProcess for CompletedProcess {
    fn stdout(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
        match self.stdout.lock().take() {
            Some(bytes) if !bytes.is_empty() => {
                futures::stream::once(async move { Ok(Bytes::from(bytes)) }).boxed()
            }
            _ => futures::stream::empty().boxed(),
        }
    }

    fn stderr(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
        match self.stderr.lock().take() {
            Some(bytes) if !bytes.is_empty() => {
                futures::stream::once(async move { Ok(Bytes::from(bytes)) }).boxed()
            }
            _ => futures::stream::empty().boxed(),
        }
    }

    fn write_stdin(&self, _bytes: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async {
            Err(
                "adam-sandbox-shell runs each command to completion before returning it, so \
                 stdin can no longer be written to; pass SandboxRunOptions::stdin up front \
                 instead"
                    .into(),
            )
        })
    }

    fn close_stdin(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }

    fn wait(&self) -> BoxFuture<'_, Result<i32, BoxError>> {
        let code = self.exit_code;
        Box::pin(async move { Ok(code) })
    }

    fn kill(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        // Already completed by the time a `SandboxProcess` exists; nothing to kill.
        Box::pin(async { Ok(()) })
    }
}

/// Root path helper re-exported for the backend module, so it doesn't need to reach into
/// [`Jail`] directly.
pub fn root_path(interpreter: &ShellInterpreter) -> PathBuf {
    interpreter.jail.root_path.clone()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn runs_a_shell_command_and_captures_stdout() {
        let dir = tempfile::tempdir().unwrap();
        let interpreter = ShellInterpreter::new(dir.path(), &Default::default())
            .await
            .unwrap();
        let process = interpreter
            .run(SandboxSpawnOptions::shell("echo hello"))
            .await
            .unwrap();
        let bytes: Vec<Bytes> = process.stdout().map(|c| c.unwrap()).collect().await;
        let text = String::from_utf8(bytes.concat()).unwrap();
        assert_eq!(text.trim(), "hello");
        assert_eq!(process.wait().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn tracks_working_directory_across_commands() {
        let dir = tempfile::tempdir().unwrap();
        let interpreter = ShellInterpreter::new(dir.path(), &Default::default())
            .await
            .unwrap();
        interpreter
            .run(SandboxSpawnOptions::shell("mkdir sub && cd sub"))
            .await
            .unwrap();
        let process = interpreter
            .run(SandboxSpawnOptions::shell("pwd"))
            .await
            .unwrap();
        let bytes: Vec<Bytes> = process.stdout().map(|c| c.unwrap()).collect().await;
        let text = String::from_utf8(bytes.concat()).unwrap();
        assert!(text.trim().ends_with("/sub"));
    }

    #[tokio::test]
    async fn unsupported_command_reports_a_clear_error_and_exit_127() {
        let dir = tempfile::tempdir().unwrap();
        let interpreter = ShellInterpreter::new(dir.path(), &Default::default())
            .await
            .unwrap();
        let process = interpreter
            .run(SandboxSpawnOptions::shell("totally-not-a-real-command"))
            .await
            .unwrap();
        let code = process.wait().await.unwrap();
        let stderr_bytes: Vec<Bytes> = process.stderr().map(|c| c.unwrap()).collect().await;
        let stderr_text = String::from_utf8(stderr_bytes.concat()).unwrap();
        assert_eq!(code, 127);
        assert!(
            stderr_text.contains("command not found"),
            "stderr was: {stderr_text}"
        );
    }

    #[tokio::test]
    async fn cd_cannot_escape_the_jail() {
        let dir = tempfile::tempdir().unwrap();
        let interpreter = ShellInterpreter::new(dir.path(), &Default::default())
            .await
            .unwrap();
        // `cd`'s failure exit code is asserted on its own command (rather than
        // `cd ... && pwd`, where a failed `cd` would short-circuit `pwd` and never run it).
        let cd_process = interpreter
            .run(SandboxSpawnOptions::shell("cd /../../.."))
            .await
            .unwrap();
        assert_ne!(
            cd_process.wait().await.unwrap(),
            0,
            "cd must report failure"
        );

        let pwd_process = interpreter
            .run(SandboxSpawnOptions::shell("pwd"))
            .await
            .unwrap();
        let bytes: Vec<Bytes> = pwd_process.stdout().map(|c| c.unwrap()).collect().await;
        let text = String::from_utf8(bytes.concat()).unwrap();
        let root = interpreter.jail.root_path.to_string_lossy().into_owned();
        assert_eq!(text.trim(), root, "cd must not leave the jail root");
    }

    #[tokio::test]
    async fn set_via_env_scrubbing_only_exposes_requested_vars() {
        let dir = tempfile::tempdir().unwrap();
        let mut env = std::collections::BTreeMap::new();
        env.insert("MY_VAR".to_string(), "hi".to_string());
        // Attempting to widen the jail through env is silently ignored.
        env.insert(JAIL_ROOT_VAR.to_string(), "/".to_string());
        let interpreter = ShellInterpreter::new(dir.path(), &env).await.unwrap();
        let script = format!("echo \"$MY_VAR:${JAIL_ROOT_VAR}\"");
        let process = interpreter
            .run(SandboxSpawnOptions::shell(script))
            .await
            .unwrap();
        let bytes: Vec<Bytes> = process.stdout().map(|c| c.unwrap()).collect().await;
        let text = String::from_utf8(bytes.concat()).unwrap();
        let root = interpreter.jail.root_path.to_string_lossy().into_owned();
        assert_eq!(text.trim(), format!("hi:{root}"));
    }

    #[tokio::test]
    async fn respects_a_timeout() {
        // A CPU-bound `while` loop never yields back to the async runtime mid-iteration (see
        // `ShellInterpreter::run`'s doc comment for why that forces this backend to drive
        // execution from a blocking-pool thread rather than a plain `.await`ed future). The
        // loop bound here is intentionally small enough to finish in well under a second on its
        // own — large enough to comfortably outlast the 1ms timeout below (so the assertion
        // reliably observes a timeout, not a fast completion), but small enough that the
        // orphaned background thread this test deliberately leaves running (see the doc
        // comment: there is no safe way to kill it early) finishes promptly instead of holding
        // up `#[tokio::test]`'s runtime teardown, which waits for every spawned task —
        // including detached blocking ones — before returning.
        let dir = tempfile::tempdir().unwrap();
        let interpreter = ShellInterpreter::new(dir.path(), &Default::default())
            .await
            .unwrap();
        let mut options =
            SandboxSpawnOptions::shell("i=0; while [ $i -lt 200000 ]; do i=$((i+1)); done");
        options.timeout_ms = Some(1);
        let process = interpreter.run(options).await.unwrap();
        assert_eq!(process.wait().await.unwrap(), 124);
    }
}
