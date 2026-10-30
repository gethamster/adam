use crate::{Remote, scoped_path};
use adam_definitions::sandbox::{SandboxProcess, SandboxSpawnOptions};
use adam_definitions::{BoxError, BoxFuture, BoxStream};
use bytes::Bytes;
use futures::StreamExt;
use std::{process::Stdio, sync::Mutex, time::Duration};
use tokio::{io::AsyncWriteExt, process::ChildStdin, sync::watch};
use tokio_util::io::ReaderStream;

type OutputStream = Mutex<Option<BoxStream<'static, Result<Bytes, BoxError>>>>;
#[derive(Clone)]
enum Exit {
    Completed(i32),
    Stopped,
}

struct Process {
    stdout: OutputStream,
    stderr: OutputStream,
    stdin: tokio::sync::Mutex<Option<ChildStdin>>,
    cancel: adam_definitions::context::CancelToken,
    exit: watch::Receiver<Option<Result<Exit, String>>>,
}

#[expect(
    clippy::disallowed_methods,
    reason = "host-side process deadline, outside durable workflow bodies"
)]
pub(crate) async fn spawn(
    remote: Remote,
    options: SandboxSpawnOptions,
) -> Result<Box<dyn SandboxProcess>, BoxError> {
    if options
        .abort
        .as_ref()
        .is_some_and(|abort| abort.is_cancelled())
    {
        return Err("OpenShell command cancelled".into());
    }
    let lease = remote.ownership.operation()?;
    let cwd = match options.cwd.as_deref() {
        None | Some("/workspace" | "/sandbox" | ".") => "/sandbox".to_owned(),
        Some(path) => scoped_path(path)?,
    };
    let timeout = options.timeout_ms.unwrap_or(120_000).clamp(1, 3_600_000);
    let mut command = remote.config.command();
    command.args([
        "sandbox",
        "exec",
        &remote.name,
        "--no-tty",
        "--no-login-shell",
        "--workdir",
        &cwd,
        "--timeout",
        &timeout.div_ceil(1000).to_string(),
    ]);
    for (key, value) in &options.env {
        if key.contains(['=', '\0']) || value.contains(['\n', '\0']) {
            return Err("invalid OpenShell environment entry".into());
        }
        command.arg("--env").arg(format!("{key}={value}"));
    }
    command
        .arg("--")
        .arg(&options.cmd)
        .args(&options.args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn()?;
    let stdout = ReaderStream::new(child.stdout.take().ok_or("stdout missing")?)
        .map(|r| r.map_err(BoxError::from))
        .boxed();
    let stderr = ReaderStream::new(child.stderr.take().ok_or("stderr missing")?)
        .map(|r| r.map_err(BoxError::from))
        .boxed();
    let stdin = child.stdin.take();
    let cancel = adam_definitions::context::CancelToken::new();
    let cancellation = match options.abort {
        Some(abort) => adam_definitions::context::CancelToken::any([cancel.clone(), abort]),
        None => cancel.clone(),
    };
    let (sender, exit) = watch::channel(None);
    tokio::spawn(async move {
        let result = tokio::select! {
            result = child.wait() => result.map(|s| Exit::Completed(s.code().unwrap_or(-1))).map_err(|e| e.to_string()),
            () = cancellation.cancelled() => {
                let _ = child.kill().await;
                match remote.stop_admitted_process(&lease).await {
                    Ok(()) => Ok(Exit::Stopped),
                    Err(_) => Err("command cancelled; sandbox stop requires reconciliation".into()),
                }
            }
            () = tokio::time::sleep(Duration::from_millis(timeout + 10_000)) => {
                let _ = child.kill().await;
                match remote.stop_admitted_process(&lease).await {
                    Ok(()) => Err("OpenShell command deadline exceeded; owned sandbox stopped".into()),
                    Err(_) => Err("OpenShell command deadline exceeded; sandbox stop requires reconciliation".into()),
                }
            }
        };
        drop(lease);
        let _ = sender.send(Some(result));
    });
    let process = Process {
        stdout: Mutex::new(Some(stdout)),
        stderr: Mutex::new(Some(stderr)),
        stdin: tokio::sync::Mutex::new(stdin),
        cancel,
        exit,
    };
    if let Some(input) = options.stdin {
        process.write_stdin(input).await?;
        process.close_stdin().await?;
    }
    Ok(Box::new(process))
}

impl Drop for Process {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}
impl SandboxProcess for Process {
    fn stdout(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
        self.stdout
            .lock()
            .expect("stdout lock poisoned")
            .take()
            .unwrap_or_else(|| futures::stream::empty().boxed())
    }
    fn stderr(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
        self.stderr
            .lock()
            .expect("stderr lock poisoned")
            .take()
            .unwrap_or_else(|| futures::stream::empty().boxed())
    }
    fn write_stdin(&self, bytes: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            self.stdin
                .lock()
                .await
                .as_mut()
                .ok_or("stdin closed")?
                .write_all(&bytes)
                .await?;
            Ok(())
        })
    }
    fn close_stdin(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async {
            self.stdin.lock().await.take();
            Ok(())
        })
    }
    fn wait(&self) -> BoxFuture<'_, Result<i32, BoxError>> {
        Box::pin(async {
            match self.termination().await? {
                Exit::Completed(code) => Ok(code),
                Exit::Stopped => Err("command cancelled; owned sandbox stopped".into()),
            }
        })
    }
    fn kill(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async {
            self.cancel.cancel();
            self.termination().await.map(|_| ())
        })
    }
}

impl Process {
    async fn termination(&self) -> Result<Exit, BoxError> {
        let mut exit = self.exit.clone();
        loop {
            if let Some(result) = exit.borrow_and_update().clone() {
                return result.map_err(Into::into);
            }
            exit.changed().await?;
        }
    }
}
