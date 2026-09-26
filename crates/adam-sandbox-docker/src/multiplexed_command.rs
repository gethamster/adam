//! Generic split of one tagged log stream into independent stdout/stderr streams, with a unified
//! `wait()` that only resolves once the underlying command's own completion and the full log
//! drain both finish, and a `kill()` that reaches the underlying command exactly once
//! (`execution/sandbox/multiplexed-command.ts`'s `adaptMultiplexedCommandToSandboxProcess`, used
//! by eve's `just-bash-runtime.ts` binding as well as its Docker one).
//!
//! `exec.rs`'s `spawn_exec` builds a [`DockerProcess`](crate::exec) around bollard's Docker exec
//! stream, which yields one multiplexed `LogOutput::{StdOut,StdErr}` enum: this module is that
//! demultiplex/wait/kill-once logic, extracted so it can be unit-tested without a Docker daemon.
//! adam's other sandbox backend (`adam-sandbox-shell`, the just-bash counterpart) captures stdout
//! and stderr separately already, so it never needs this adapter.

use std::sync::Arc;

use adam_definitions::{BoxError, BoxFuture, BoxStream};
use bytes::Bytes;
use futures::FutureExt;
use futures::future::Shared;
use futures::stream::StreamExt;
use parking_lot::Mutex as SyncMutex;
use tokio::sync::OnceCell;

/// Which output channel one multiplexed log chunk belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MultiplexedOutput {
    Stdout,
    Stderr,
}

type LogItem = Result<(MultiplexedOutput, Bytes), BoxError>;
type CommandWaitFn = Arc<dyn Fn() -> BoxFuture<'static, Result<i32, BoxError>> + Send + Sync>;
type CommandKillFn = Arc<dyn Fn() -> BoxFuture<'static, Result<(), BoxError>> + Send + Sync>;

/// A demultiplexed command: `take_stdout`/`take_stderr` are call-once streams (matching
/// [`adam_definitions::sandbox::SandboxProcess`]'s contract), `wait`/`kill` are memoized so
/// repeated calls share one outcome instead of re-invoking the underlying command.
pub struct MultiplexedCommandAdapter {
    stdout: SyncMutex<Option<BoxStream<'static, Result<Bytes, BoxError>>>>,
    stderr: SyncMutex<Option<BoxStream<'static, Result<Bytes, BoxError>>>>,
    logs_done: Shared<BoxFuture<'static, Result<(), Arc<str>>>>,
    command_wait: CommandWaitFn,
    wait_once: OnceCell<Result<i32, Arc<str>>>,
    command_kill: CommandKillFn,
    kill_once: OnceCell<Result<(), Arc<str>>>,
}

/// Adapts a detached multiplexed `command` to independent stdout/stderr streams plus a shared
/// `wait`/`kill`. `logs` is consumed by a single background task started here, mirroring eve's
/// `for await (const log of input.command.logs())` loop.
pub fn adapt_multiplexed_command(
    logs: BoxStream<'static, LogItem>,
    command_wait: impl Fn() -> BoxFuture<'static, Result<i32, BoxError>> + Send + Sync + 'static,
    command_kill: impl Fn() -> BoxFuture<'static, Result<(), BoxError>> + Send + Sync + 'static,
) -> MultiplexedCommandAdapter {
    let (stdout_tx, stdout_rx) = tokio::sync::mpsc::unbounded_channel::<Result<Bytes, BoxError>>();
    let (stderr_tx, stderr_rx) = tokio::sync::mpsc::unbounded_channel::<Result<Bytes, BoxError>>();
    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<Result<(), Arc<str>>>();

    tokio::spawn(async move {
        let mut logs = logs;
        let mut failure: Option<Arc<str>> = None;
        while let Some(item) = logs.next().await {
            match item {
                Ok((MultiplexedOutput::Stdout, data)) => {
                    // A dropped receiver (the caller cancelled that output) must not stop the
                    // other channel from continuing to receive logs.
                    let _ = stdout_tx.send(Ok(data));
                }
                Ok((MultiplexedOutput::Stderr, data)) => {
                    let _ = stderr_tx.send(Ok(data));
                }
                Err(error) => {
                    let message: Arc<str> = Arc::from(error.to_string());
                    let _ = stdout_tx.send(Err(message.to_string().into()));
                    let _ = stderr_tx.send(Err(message.to_string().into()));
                    failure = Some(message);
                    break;
                }
            }
        }
        // Dropping stdout_tx/stderr_tx here ends both streams.
        let _ = done_tx.send(match failure {
            Some(message) => Err(message),
            None => Ok(()),
        });
    });

    let logs_done: Shared<BoxFuture<'static, Result<(), Arc<str>>>> = async move {
        done_rx
            .await
            .unwrap_or_else(|_| Err(Arc::from("log reader task ended without a result")))
    }
    .boxed()
    .shared();

    MultiplexedCommandAdapter {
        stdout: SyncMutex::new(Some(
            tokio_stream::wrappers::UnboundedReceiverStream::new(stdout_rx).boxed(),
        )),
        stderr: SyncMutex::new(Some(
            tokio_stream::wrappers::UnboundedReceiverStream::new(stderr_rx).boxed(),
        )),
        logs_done,
        command_wait: Arc::new(command_wait),
        wait_once: OnceCell::new(),
        command_kill: Arc::new(command_kill),
        kill_once: OnceCell::new(),
    }
}

impl MultiplexedCommandAdapter {
    /// The demultiplexed stdout stream. Returns an empty stream on a second call, matching
    /// [`adam_definitions::sandbox::SandboxProcess::stdout`]'s call-once contract.
    pub fn take_stdout(&self) -> BoxStream<'static, Result<Bytes, BoxError>> {
        self.stdout
            .lock()
            .take()
            .unwrap_or_else(|| futures::stream::empty().boxed())
    }

    /// The demultiplexed stderr stream. Returns an empty stream on a second call.
    pub fn take_stderr(&self) -> BoxStream<'static, Result<Bytes, BoxError>> {
        self.stderr
            .lock()
            .take()
            .unwrap_or_else(|| futures::stream::empty().boxed())
    }

    /// Resolves once the underlying command has completed *and* every log chunk it produced has
    /// been routed, matching eve's `wait()`: `command.wait()` runs first; a log failure surfaces
    /// here even when the command itself exited cleanly.
    pub fn wait(&self) -> BoxFuture<'_, Result<i32, BoxError>> {
        Box::pin(async move {
            let result = self
                .wait_once
                .get_or_init(|| async move {
                    let exit_code = (self.command_wait)()
                        .await
                        .map_err(|error| Arc::from(error.to_string()))?;
                    self.logs_done.clone().await?;
                    Ok(exit_code)
                })
                .await;
            result
                .clone()
                .map_err(|message| -> BoxError { message.to_string().into() })
        })
    }

    /// Forwards to the underlying command's `kill` exactly once; later calls share that outcome.
    pub fn kill(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            let result = self
                .kill_once
                .get_or_init(|| async move {
                    (self.command_kill)()
                        .await
                        .map_err(|error| Arc::from(error.to_string()))
                })
                .await;
            result
                .clone()
                .map_err(|message| -> BoxError { message.to_string().into() })
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures::stream;

    use super::*;

    async fn read_all(
        mut stream: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> Result<String, String> {
        let mut text = String::new();
        while let Some(chunk) = stream.next().await {
            match chunk {
                Ok(bytes) => text.push_str(&String::from_utf8_lossy(&bytes)),
                Err(error) => return Err(error.to_string()),
            }
        }
        Ok(text)
    }

    fn ready_wait(
        exit_code: i32,
    ) -> impl Fn() -> BoxFuture<'static, Result<i32, BoxError>> + Send + Sync + 'static {
        move || Box::pin(async move { Ok(exit_code) })
    }

    fn counting_kill(
        calls: Arc<AtomicUsize>,
    ) -> impl Fn() -> BoxFuture<'static, Result<(), BoxError>> + Send + Sync + 'static {
        move || {
            let calls = calls.clone();
            Box::pin(async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
        }
    }

    /// eve: "splits logs and waits for both command and log completion".
    #[tokio::test(flavor = "multi_thread")]
    async fn splits_logs_and_waits_for_both_command_and_log_completion() {
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let logs: BoxStream<'static, LogItem> = Box::pin(async_stream::stream! {
            yield Ok((MultiplexedOutput::Stdout, Bytes::from_static(b"out one\n")));
            let _ = release_rx.await;
            yield Ok((MultiplexedOutput::Stderr, Bytes::from_static(b"err\n")));
            yield Ok((MultiplexedOutput::Stdout, Bytes::from_static(b"out two\n")));
        });
        let adapter = Arc::new(adapt_multiplexed_command(
            logs,
            ready_wait(7),
            counting_kill(Arc::new(AtomicUsize::new(0))),
        ));
        let stdout = tokio::spawn(read_all(adapter.take_stdout()));
        let stderr = tokio::spawn(read_all(adapter.take_stderr()));

        // Give the reader task a chance to emit the first chunk and block on `release_rx`.
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;

        let first_wait = tokio::spawn({
            let adapter = adapter.clone();
            async move { adapter.wait().await }
        });
        let second_wait = tokio::spawn({
            let adapter = adapter.clone();
            async move { adapter.wait().await }
        });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert!(
            !first_wait.is_finished(),
            "wait() must not resolve before the logs finish"
        );

        release_tx.send(()).unwrap();
        assert_eq!(first_wait.await.unwrap().unwrap(), 7);
        assert_eq!(second_wait.await.unwrap().unwrap(), 7);
        assert_eq!(stdout.await.unwrap().unwrap(), "out one\nout two\n");
        assert_eq!(stderr.await.unwrap().unwrap(), "err\n");
    }

    /// eve: "propagates log failures to both streams and wait".
    #[tokio::test]
    async fn propagates_log_failures_to_both_streams_and_wait() {
        let logs: BoxStream<'static, LogItem> = Box::pin(stream::iter(vec![
            Ok((MultiplexedOutput::Stdout, Bytes::from_static(b"partial"))),
            Err("log transport failed".into()),
        ]));
        let adapter = adapt_multiplexed_command(
            logs,
            ready_wait(0),
            counting_kill(Arc::new(AtomicUsize::new(0))),
        );

        assert_eq!(
            read_all(adapter.take_stdout()).await.unwrap_err(),
            "log transport failed"
        );
        assert_eq!(
            read_all(adapter.take_stderr()).await.unwrap_err(),
            "log transport failed"
        );
        assert_eq!(
            adapter.wait().await.unwrap_err().to_string(),
            "log transport failed"
        );
    }

    /// eve: "continues routing logs after one output is canceled". Dropping the stdout stream
    /// without reading it (adam's counterpart of `stream.cancel()`) must not stop stderr logs
    /// from continuing to be routed.
    #[tokio::test]
    async fn continues_routing_logs_after_one_output_is_canceled() {
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let logs: BoxStream<'static, LogItem> = Box::pin(async_stream::stream! {
            let _ = release_rx.await;
            yield Ok((MultiplexedOutput::Stdout, Bytes::from_static(b"discarded")));
            yield Ok((MultiplexedOutput::Stderr, Bytes::from_static(b"preserved")));
        });
        let adapter = adapt_multiplexed_command(
            logs,
            ready_wait(0),
            counting_kill(Arc::new(AtomicUsize::new(0))),
        );

        drop(adapter.take_stdout());
        let stderr = adapter.take_stderr();
        release_tx.send(()).unwrap();

        assert_eq!(read_all(stderr).await.unwrap(), "preserved");
        assert_eq!(adapter.wait().await.unwrap(), 0);
    }

    /// eve: "invokes command kill only once".
    #[tokio::test]
    async fn invokes_command_kill_only_once() {
        let calls = Arc::new(AtomicUsize::new(0));
        let logs: BoxStream<'static, LogItem> = Box::pin(stream::empty());
        let adapter = Arc::new(adapt_multiplexed_command(
            logs,
            ready_wait(0),
            counting_kill(calls.clone()),
        ));

        let first = tokio::spawn({
            let adapter = adapter.clone();
            async move { adapter.kill().await }
        });
        let second = tokio::spawn({
            let adapter = adapter.clone();
            async move { adapter.kill().await }
        });
        first.await.unwrap().unwrap();
        second.await.unwrap().unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        adapter.kill().await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
