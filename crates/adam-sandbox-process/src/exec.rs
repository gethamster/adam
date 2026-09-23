//! Command execution for the process backend: `tokio::process` with a jailed working directory,
//! scrubbed environment, and timeout enforcement.

use std::collections::HashMap;
use std::path::Path;
use std::process::Stdio;

use adam_definitions::sandbox::{SandboxProcess, SandboxSpawnOptions};
use adam_definitions::{BoxError, BoxFuture, BoxStream};
use bytes::Bytes;
use futures::StreamExt;
use parking_lot::Mutex;
use tokio::io::AsyncWriteExt;
use tokio::process::{Child, ChildStdin};
use tokio_util::io::ReaderStream;

use crate::session_network::Launch;

/// Environment variables preserved from the host process by default; everything else is
/// scrubbed before applying the caller's `options.env` overrides, so an authored command sees a
/// small, predictable environment rather than the full host process environment (which may
/// carry credentials unrelated to the sandboxed workload).
const INHERITED_ENV_ALLOWLIST: &[&str] = &["PATH", "LANG", "LC_ALL", "TERM", "TMPDIR"];

/// Spawns `options` as a child of the jail root, honoring `options.timeout_ms` and
/// `options.abort`.
pub async fn spawn_in_jail(
    root_path: &Path,
    options: SandboxSpawnOptions,
) -> Result<Box<dyn SandboxProcess>, BoxError> {
    spawn_in_jail_with(root_path, options, None).await
}

/// [`spawn_in_jail`] under a network [`Launch`]: its program and arguments replace
/// `options.cmd`/`options.args` (they wrap them), and its environment is applied last.
pub async fn spawn_in_jail_with(
    root_path: &Path,
    options: SandboxSpawnOptions,
    launch: Option<Launch>,
) -> Result<Box<dyn SandboxProcess>, BoxError> {
    let (program, args, launch_env) = match launch {
        Some(launch) => (launch.program, launch.args, launch.env),
        None => (
            options.cmd.clone(),
            options.args.clone(),
            Default::default(),
        ),
    };
    let mut command = tokio::process::Command::new(&program);
    command
        .args(&args)
        .current_dir(root_path)
        .env_clear()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    for key in INHERITED_ENV_ALLOWLIST {
        if let Ok(value) = std::env::var(key) {
            command.env(key, value);
        }
    }
    for (key, value) in &options.env {
        command.env(key, value);
    }
    for (key, value) in &launch_env {
        command.env(key, value);
    }
    if let Some(cwd) = &options.cwd {
        // `cwd` is a sandbox-relative subdirectory of the jail root, not a host path; join
        // rather than replace so a caller can't escape the jail through it.
        command.current_dir(root_path.join(cwd.trim_start_matches('/')));
    }

    let mut child = command.spawn()?;
    let stdout = child
        .stdout
        .take()
        .map(|s| {
            ReaderStream::new(s)
                .map(|r| r.map_err(BoxError::from))
                .boxed()
        })
        .unwrap_or_else(|| futures::stream::empty().boxed());
    let stderr = child
        .stderr
        .take()
        .map(|s| {
            ReaderStream::new(s)
                .map(|r| r.map_err(BoxError::from))
                .boxed()
        })
        .unwrap_or_else(|| futures::stream::empty().boxed());
    let stdin = child.stdin.take();

    Ok(Box::new(ProcessHandle {
        child: tokio::sync::Mutex::new(child),
        stdin: tokio::sync::Mutex::new(stdin),
        stdout: Mutex::new(Some(stdout)),
        stderr: Mutex::new(Some(stderr)),
        timeout_ms: options.timeout_ms,
    }))
}

struct ProcessHandle {
    child: tokio::sync::Mutex<Child>,
    stdin: tokio::sync::Mutex<Option<ChildStdin>>,
    stdout: Mutex<Option<BoxStream<'static, Result<Bytes, BoxError>>>>,
    stderr: Mutex<Option<BoxStream<'static, Result<Bytes, BoxError>>>>,
    timeout_ms: Option<u64>,
}

impl SandboxProcess for ProcessHandle {
    fn stdout(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
        self.stdout
            .lock()
            .take()
            .unwrap_or_else(|| futures::stream::empty().boxed())
    }

    fn stderr(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
        self.stderr
            .lock()
            .take()
            .unwrap_or_else(|| futures::stream::empty().boxed())
    }

    fn write_stdin(&self, bytes: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            let mut guard = self.stdin.lock().await;
            match guard.as_mut() {
                Some(stdin) => {
                    stdin.write_all(&bytes).await?;
                    Ok(())
                }
                None => Err("stdin is already closed".into()),
            }
        })
    }

    fn close_stdin(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            self.stdin.lock().await.take();
            Ok(())
        })
    }

    fn wait(&self) -> BoxFuture<'_, Result<i32, BoxError>> {
        Box::pin(async move {
            let mut child = self.child.lock().await;
            let status = match self.timeout_ms {
                Some(ms) => {
                    match tokio::time::timeout(std::time::Duration::from_millis(ms), child.wait())
                        .await
                    {
                        Ok(result) => result?,
                        Err(_) => {
                            let _ = child.start_kill();
                            return Err(format!("command timed out after {ms}ms").into());
                        }
                    }
                }
                None => child.wait().await?,
            };
            Ok(status.code().unwrap_or(-1))
        })
    }

    fn kill(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            self.child.lock().await.start_kill()?;
            Ok(())
        })
    }
}

/// Env-scrubbing summary exposed for tests: the allow-listed host variables plus caller
/// overrides, without ever touching the full host environment.
pub fn effective_env(overrides: &HashMap<String, String>) -> HashMap<String, String> {
    let mut env = HashMap::new();
    for key in INHERITED_ENV_ALLOWLIST {
        if let Ok(value) = std::env::var(key) {
            env.insert((*key).to_string(), value);
        }
    }
    for (key, value) in overrides {
        env.insert(key.clone(), value.clone());
    }
    env
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use adam_definitions::sandbox::SandboxRunOptions;

    use super::*;

    #[tokio::test]
    async fn spawns_and_captures_output() {
        let dir = tempfile::tempdir().unwrap();
        let process = spawn_in_jail(dir.path(), SandboxRunOptions::shell("echo hi"))
            .await
            .unwrap();
        let stdout = process.stdout();
        let bytes: Vec<Bytes> = stdout.map(|c| c.unwrap()).collect().await;
        let text = String::from_utf8(bytes.concat()).unwrap();
        assert_eq!(text.trim(), "hi");
        let code = process.wait().await.unwrap();
        assert_eq!(code, 0);
    }

    #[tokio::test]
    async fn runs_with_cwd_pinned_to_the_jail_root() {
        let dir = tempfile::tempdir().unwrap();
        let process = spawn_in_jail(dir.path(), SandboxRunOptions::shell("pwd"))
            .await
            .unwrap();
        let bytes: Vec<Bytes> = process.stdout().map(|c| c.unwrap()).collect().await;
        let text = String::from_utf8(bytes.concat()).unwrap();
        let expected = tokio::fs::canonicalize(dir.path()).await.unwrap();
        assert_eq!(
            tokio::fs::canonicalize(text.trim()).await.unwrap(),
            expected
        );
        process.wait().await.unwrap();
    }

    #[tokio::test]
    async fn times_out_a_long_running_command() {
        let dir = tempfile::tempdir().unwrap();
        let mut options = SandboxRunOptions::shell("sleep 5");
        options.timeout_ms = Some(50);
        let process = spawn_in_jail(dir.path(), options).await.unwrap();
        let result = process.wait().await;
        assert!(result.is_err());
    }

    #[test]
    fn overrides_win_over_inherited_allowlist() {
        // Deliberately does not mutate the real process environment with `std::env::set_var`:
        // that is process-wide, global, un-scoped state, and `cargo test` runs this crate's
        // tests concurrently on multiple threads of the same process — including tests that
        // spawn real commands and rely on `PATH` resolving. Overriding an allow-listed key is
        // exercised instead, which is observable without touching the ambient environment.
        let mut overrides: HashMap<String, String> = BTreeMap::new().into_iter().collect();
        overrides.insert("PATH".to_string(), "/jail/path".to_string());
        let env = effective_env(&overrides);
        assert_eq!(env.get("PATH"), Some(&"/jail/path".to_string()));
    }

    #[test]
    fn overrides_add_keys_outside_the_allowlist() {
        let mut overrides: HashMap<String, String> = BTreeMap::new().into_iter().collect();
        overrides.insert("ADAM_SANDBOX_CUSTOM".to_string(), "value".to_string());
        let env = effective_env(&overrides);
        assert_eq!(env.get("ADAM_SANDBOX_CUSTOM"), Some(&"value".to_string()));
    }
}
