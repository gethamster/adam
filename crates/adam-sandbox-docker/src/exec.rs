//! Command execution over `docker exec`: streaming stdout/stderr, timeouts, and the one-shot
//! helpers the file-transfer surface builds on.

use std::sync::Arc;
use std::time::Duration;

use adam_definitions::sandbox::{SandboxProcess, SandboxSpawnOptions};
use adam_definitions::{BoxError, BoxFuture, BoxStream};
use bollard::Docker;
use bollard::container::LogOutput;
use bollard::exec::{CreateExecOptions, StartExecResults};
use bytes::Bytes;
use futures::StreamExt;
use parking_lot::Mutex as SyncMutex;
use tokio::sync::{Mutex as AsyncMutex, mpsc};
use tokio_stream::wrappers::UnboundedReceiverStream;

/// Runs `argv` in `container_id` via `docker exec`, streaming stdout/stderr as they arrive and
/// honoring `options.timeout_ms`.
pub async fn spawn_exec(
    docker: Arc<Docker>,
    container_id: String,
    options: SandboxSpawnOptions,
) -> Result<Box<dyn SandboxProcess>, BoxError> {
    let mut cmd = vec![options.cmd.clone()];
    cmd.extend(options.args.iter().cloned());
    let env: Vec<String> = options
        .env
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect();

    let exec = docker
        .create_exec(
            &container_id,
            CreateExecOptions {
                cmd: Some(cmd),
                env: Some(env),
                working_dir: options.cwd.clone(),
                attach_stdin: Some(true),
                attach_stdout: Some(true),
                attach_stderr: Some(true),
                ..Default::default()
            },
        )
        .await?;

    let started = docker.start_exec(&exec.id, None).await?;
    let StartExecResults::Attached { input, output } = started else {
        return Err("docker exec attach failed: exec started detached".into());
    };

    let (stdout_tx, stdout_rx) = mpsc::unbounded_channel::<Result<Bytes, BoxError>>();
    let (stderr_tx, stderr_rx) = mpsc::unbounded_channel::<Result<Bytes, BoxError>>();
    tokio::spawn(async move {
        let mut output = output;
        while let Some(chunk) = output.next().await {
            match chunk {
                Ok(LogOutput::StdOut { message }) => {
                    let _ = stdout_tx.send(Ok(message));
                }
                Ok(LogOutput::StdErr { message }) => {
                    let _ = stderr_tx.send(Ok(message));
                }
                Ok(LogOutput::Console { message }) => {
                    let _ = stdout_tx.send(Ok(message));
                }
                Ok(LogOutput::StdIn { .. }) => {}
                Err(error) => {
                    let error: BoxError = error.to_string().into();
                    let _ = stdout_tx.send(Err(format!("{error}").into()));
                    break;
                }
            }
        }
    });

    Ok(Box::new(DockerProcess {
        docker,
        exec_id: exec.id,
        stdin: AsyncMutex::new(Some(input)),
        stdout: SyncMutex::new(Some(UnboundedReceiverStream::new(stdout_rx).boxed())),
        stderr: SyncMutex::new(Some(UnboundedReceiverStream::new(stderr_rx).boxed())),
        timeout_ms: options.timeout_ms,
    }))
}

struct DockerProcess {
    docker: Arc<Docker>,
    exec_id: String,
    stdin: AsyncMutex<Option<std::pin::Pin<Box<dyn tokio::io::AsyncWrite + Send>>>>,
    stdout: SyncMutex<Option<BoxStream<'static, Result<Bytes, BoxError>>>>,
    stderr: SyncMutex<Option<BoxStream<'static, Result<Bytes, BoxError>>>>,
    timeout_ms: Option<u64>,
}

impl SandboxProcess for DockerProcess {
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
            self.stdin.lock().await.take();
            Ok(())
        })
    }

    fn wait(&self) -> BoxFuture<'_, Result<i32, BoxError>> {
        Box::pin(async move {
            let poll = async {
                loop {
                    let inspect = self.docker.inspect_exec(&self.exec_id).await?;
                    if inspect.running != Some(true) {
                        return Ok::<i32, BoxError>(inspect.exit_code.unwrap_or(-1) as i32);
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            };
            match self.timeout_ms {
                Some(ms) => tokio::time::timeout(Duration::from_millis(ms), poll)
                    .await
                    .map_err(|_| -> BoxError {
                        format!("command timed out after {ms}ms").into()
                    })?,
                None => poll.await,
            }
        })
    }

    fn kill(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        // The Docker Engine API has no "kill one exec" primitive; closing stdin is the closest
        // cooperative signal available without killing the whole container. Callers that need a
        // hard kill should stop the container itself.
        self.close_stdin()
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
    let exec = docker
        .create_exec(
            container_id,
            CreateExecOptions {
                cmd: Some(argv),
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
