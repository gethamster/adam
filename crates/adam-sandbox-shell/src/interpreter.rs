//! Parent-side controller for one persistent, OS-confined shell worker.
//! No authored shell code executes in the host process.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use adam_definitions::context::CancelToken;
use adam_definitions::sandbox::{SandboxProcess, SandboxSpawnOptions};
use adam_definitions::{BoxError, BoxFuture, BoxStream};
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use parking_lot::Mutex;
use tokio::sync::{mpsc, watch};

#[cfg(test)]
use crate::coreutils::JAIL_ROOT_VAR;
use crate::jail::Jail;
use crate::worker::{
    client::Worker,
    protocol::{self, Request, Response},
};

pub struct ShellInterpreter {
    worker: Arc<tokio::sync::Mutex<Worker>>,
    jail: Arc<Jail>,
    stopped: CancelToken,
    dead: Arc<AtomicBool>,
}

impl ShellInterpreter {
    pub async fn new(root_path: &Path, env: &BTreeMap<String, String>) -> Result<Self, BoxError> {
        let root_path = std::fs::canonicalize({
            std::fs::create_dir_all(root_path)?;
            root_path
        })?;
        let jail = Arc::new(Jail::open(&root_path)?);
        let worker = Worker::start(&root_path, env).await?;
        let dead = worker.dead.clone();
        Ok(Self {
            worker: Arc::new(tokio::sync::Mutex::new(worker)),
            jail,
            stopped: CancelToken::new(),
            dead,
        })
    }

    pub fn jail(&self) -> &Arc<Jail> {
        &self.jail
    }

    pub async fn shutdown(&self) {
        self.stopped.cancel();
        self.dead.store(true, Ordering::Release);
        self.worker.lock().await.terminate().await;
    }

    /// Runs to completion, preserving the original convenience API. Capture is bounded:
    /// excessive output fails explicitly and terminates the worker, never truncates success.
    pub async fn run(
        &self,
        options: SandboxSpawnOptions,
    ) -> Result<Box<dyn SandboxProcess>, BoxError> {
        let process = self
            .spawn_with_limit(options, Some(64 * 1024 * 1024))
            .await?;
        let stdout = async {
            process
                .stdout()
                .try_fold(Vec::new(), |mut all, bytes| async move {
                    all.extend_from_slice(&bytes);
                    Ok::<_, BoxError>(all)
                })
                .await
        };
        let stderr = async {
            process
                .stderr()
                .try_fold(Vec::new(), |mut all, bytes| async move {
                    all.extend_from_slice(&bytes);
                    Ok::<_, BoxError>(all)
                })
                .await
        };
        let (stdout, stderr, code) = futures::try_join!(stdout, stderr, process.wait())?;
        Ok(Box::new(CompletedProcess {
            stdout: Mutex::new(Some(stdout.into())),
            stderr: Mutex::new(Some(stderr.into())),
            code,
        }))
    }

    pub(crate) async fn spawn(
        &self,
        options: SandboxSpawnOptions,
    ) -> Result<Box<dyn SandboxProcess>, BoxError> {
        self.spawn_with_limit(options, None).await
    }

    async fn spawn_with_limit(
        &self,
        options: SandboxSpawnOptions,
        output_limit: Option<usize>,
    ) -> Result<Box<dyn SandboxProcess>, BoxError> {
        if self.dead.load(Ordering::Acquire) {
            return Err("shell session has stopped; create a new session to continue".into());
        }
        let abort = options.abort.clone().unwrap_or_default();
        if abort.is_cancelled() {
            return Err("shell command cancelled before execution".into());
        }
        let deadline = options
            .timeout_ms
            .map(|ms| tokio::time::Instant::now() + Duration::from_millis(ms));
        let lock = self.worker.clone().lock_owned();
        let mut worker = tokio::select! {
            worker = lock => worker,
            () = wait_deadline(deadline) => return Err("shell command timed out waiting for the session".into()),
            () = abort.cancelled() => return Err("shell command cancelled before execution".into()),
            () = self.stopped.cancelled() => return Err("shell session stopped".into()),
        };
        if worker.dead.load(Ordering::Acquire) {
            return Err("shell session has stopped; create a new session to continue".into());
        }
        if abort.is_cancelled() || self.stopped.is_cancelled() {
            return Err("shell command cancelled before execution".into());
        }
        if deadline.is_some_and(|deadline| deadline <= tokio::time::Instant::now()) {
            return Err("shell command timed out before execution".into());
        }
        let (stdout_tx, stdout) = mpsc::channel(8);
        let (stderr_tx, stderr) = mpsc::channel(8);
        let (completed, result) = watch::channel(None);
        let cancelled = CancelToken::new();
        let task_cancel = cancelled.clone();
        let stopped = self.stopped.clone();
        tokio::spawn(async move {
            let work = async {
                protocol::write_async(
                    &mut worker.input,
                    &Request::Begin {
                        cmd: options.cmd,
                        args: options.args,
                        cwd: options.cwd,
                        env: options.env,
                    },
                )
                .await?;
                if let Some(stdin) = options.stdin {
                    for chunk in stdin.chunks(protocol::CHUNK) {
                        protocol::write_async(
                            &mut worker.input,
                            &Request::Input {
                                data: chunk.to_vec(),
                            },
                        )
                        .await?;
                    }
                }
                protocol::write_async(&mut worker.input, &Request::Execute).await?;
                let mut output_bytes = 0usize;
                loop {
                    match protocol::read_async(&mut worker.output).await? {
                        Response::Output { stderr, data } => {
                            output_bytes = output_bytes
                                .checked_add(data.len())
                                .ok_or("shell output length overflow")?;
                            if output_limit.is_some_and(|limit| output_bytes > limit) {
                                return Err(
                                    "shell command output exceeds 64 MiB capture limit".into()
                                );
                            }
                            let sender = if stderr { &stderr_tx } else { &stdout_tx };
                            // A dropped stream discards output; a slow reader applies bounded backpressure.
                            let _ = sender.send(Bytes::from(data)).await;
                        }
                        Response::Complete { code } => return Ok::<_, BoxError>(code),
                        Response::Error { message } => return Err(message.into()),
                        Response::Ready { .. } => {
                            return Err("unexpected shell worker handshake".into());
                        }
                    }
                }
            };
            let (outcome, terminal) = tokio::select! {
                result = work => { let terminal = result.is_err(); (result.map_err(|error| error.to_string()), terminal) },
                () = wait_deadline(deadline) => (Ok(124), true),
                () = abort.cancelled() => (Ok(130), true),
                () = task_cancel.cancelled() => (Ok(130), true),
                () = stopped.cancelled() => (Ok(130), true),
            };
            // Protocol errors, timeout and cancellation are terminal. Never silently recreate
            // an interpreter and lose cwd, aliases, functions or exported variables.
            if terminal {
                worker.terminate().await;
            }
            drop(stdout_tx);
            drop(stderr_tx);
            completed.send_replace(Some(outcome));
        });
        Ok(Box::new(RunningProcess {
            stdout: Mutex::new(Some(stdout)),
            stderr: Mutex::new(Some(stderr)),
            result,
            cancelled,
        }))
    }
}

async fn wait_deadline(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending::<()>().await,
    }
}

impl Drop for ShellInterpreter {
    fn drop(&mut self) {
        self.stopped.cancel();
    }
}

struct RunningProcess {
    stdout: Mutex<Option<mpsc::Receiver<Bytes>>>,
    stderr: Mutex<Option<mpsc::Receiver<Bytes>>>,
    result: watch::Receiver<Option<Result<i32, String>>>,
    cancelled: CancelToken,
}

fn output(receiver: Option<mpsc::Receiver<Bytes>>) -> BoxStream<'static, Result<Bytes, BoxError>> {
    match receiver {
        Some(receiver) => futures::stream::unfold(receiver, |mut receiver| async {
            receiver.recv().await.map(|bytes| (Ok(bytes), receiver))
        })
        .boxed(),
        None => futures::stream::empty().boxed(),
    }
}

impl SandboxProcess for RunningProcess {
    fn stdout(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
        output(self.stdout.lock().take())
    }
    fn stderr(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
        output(self.stderr.lock().take())
    }
    fn write_stdin(&self, _: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Err("pass shell stdin up front through SandboxRunOptions::stdin".into()) })
    }
    fn close_stdin(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn wait(&self) -> BoxFuture<'_, Result<i32, BoxError>> {
        let mut result = self.result.clone();
        Box::pin(async move {
            loop {
                if let Some(outcome) = result.borrow().clone() {
                    return outcome.map_err(Into::into);
                }
                result
                    .changed()
                    .await
                    .map_err(|_| -> BoxError { "shell worker completion lost".into() })?;
            }
        })
    }
    fn kill(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        self.cancelled.cancel();
        Box::pin(async move { self.wait().await.map(|_| ()) })
    }
}
impl Drop for RunningProcess {
    fn drop(&mut self) {
        self.cancelled.cancel();
    }
}

struct CompletedProcess {
    stdout: Mutex<Option<Bytes>>,
    stderr: Mutex<Option<Bytes>>,
    code: i32,
}
impl SandboxProcess for CompletedProcess {
    fn stdout(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
        match self.stdout.lock().take() {
            Some(bytes) => futures::stream::once(async move { Ok(bytes) }).boxed(),
            None => futures::stream::empty().boxed(),
        }
    }
    fn stderr(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
        match self.stderr.lock().take() {
            Some(bytes) => futures::stream::once(async move { Ok(bytes) }).boxed(),
            None => futures::stream::empty().boxed(),
        }
    }
    fn write_stdin(&self, _: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Err("shell command already completed; pass stdin up front".into()) })
    }
    fn close_stdin(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn wait(&self) -> BoxFuture<'_, Result<i32, BoxError>> {
        Box::pin(async move { Ok(self.code) })
    }
    fn kill(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
}

pub fn root_path(interpreter: &ShellInterpreter) -> PathBuf {
    interpreter.jail.root_path.clone()
}

#[cfg(test)]
mod tests {
    include!("interpreter_tests.rs");
}
