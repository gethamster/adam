//! An owned supervisor keeps admitted handles alive through cancellation and caller-future drop.
use std::future::Future;
use std::pin::Pin;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use adam_definitions::{
    context::CancelToken,
    sandbox::{SandboxProcess, SandboxRunOptions, SandboxSession},
};
use bytes::Bytes;
use futures::StreamExt as _;

use super::{RemoteTermination, RemoteUnixError, RemoteUnixPiOps};

#[derive(Clone, Copy)]
pub(super) struct Capture {
    stdout: usize,
    stderr: usize,
    total: Option<usize>,
    truncate_stderr: bool,
}
impl Capture {
    pub fn strict(limit: usize) -> Self {
        Self {
            stdout: limit,
            stderr: 8192,
            total: None,
            truncate_stderr: false,
        }
    }
    pub fn grep(limit: usize) -> Self {
        Self {
            truncate_stderr: true,
            ..Self::strict(limit)
        }
    }
    pub fn execution(limit: usize) -> Self {
        Self {
            stdout: limit,
            stderr: limit,
            total: Some(limit),
            truncate_stderr: false,
        }
    }
}
pub(super) struct Output {
    pub status: i32,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    partial: bool,
}
impl Output {
    pub fn success(&self) -> Result<(), RemoteUnixError> {
        if self.status == 0 {
            Ok(())
        } else {
            Err(RemoteUnixError::Command {
                status: self.status,
                diagnostic: diagnostic(&self.stderr),
                may_be_partial: self.partial,
                termination: RemoteTermination::LeaderExited(self.status),
            })
        }
    }
}
pub(super) fn diagnostic(bytes: &[u8]) -> String {
    let rendered = String::from_utf8_lossy(bytes);
    let mut end = rendered.len().min(8192);
    while !rendered.is_char_boundary(end) {
        end -= 1;
    }
    rendered[..end].into()
}
async fn drain(
    mut stream: adam_definitions::BoxStream<'_, Result<Bytes, adam_definitions::BoxError>>,
    limit: usize,
    truncate: bool,
    total: Arc<AtomicUsize>,
    combined: Option<usize>,
    abort: CancelToken,
) -> Result<Vec<u8>, String> {
    let mut output = Vec::new();
    while let Some(chunk) = stream.next().await {
        if abort.is_cancelled() {
            return Err("remote operation cancelled during output drain".into());
        }
        tokio::task::yield_now().await;
        let chunk = chunk.map_err(|e| e.to_string())?;
        if let Some(max) = combined {
            total
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                    used.checked_add(chunk.len()).filter(|size| *size <= max)
                })
                .map_err(|_| "remote combined output admission limit exceeded")?;
        }
        let remaining = limit - output.len();
        if chunk.len() > remaining && !truncate {
            return Err("remote output admission limit exceeded".into());
        }
        output.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
    }
    Ok(output)
}
struct CancelOnDrop(CancelToken);
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}
type Reply = tokio::sync::oneshot::Sender<Result<Output, RemoteUnixError>>;

impl RemoteUnixPiOps {
    pub(super) async fn command(
        &self,
        script: String,
        input: Option<Bytes>,
        capture: Capture,
        partial: bool,
    ) -> Result<Output, RemoteUnixError> {
        let dropped = CancelToken::new();
        let abort = CancelToken::any([self.abort.clone(), dropped.clone()]);
        if abort.is_cancelled() {
            return Err(cancelled(false, RemoteTermination::NotStarted));
        }
        let deadline = self.deadline;
        let _guard = CancelOnDrop(dropped);
        let mut options = SandboxRunOptions::shell(script);
        options.env = self.env.clone();
        options.abort = Some(abort.clone());
        // The supervisor owns timeout enforcement, including raw drain/cleanup. Provider timeout
        // behavior is not used to manufacture a verified cancellation outcome.
        let session = self.session.clone();
        let (reply, receive) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            supervise(
                session, options, input, capture, partial, abort, deadline, reply,
            )
            .await;
        });
        receive.await.map_err(|_| RemoteUnixError::Transport {
            message: "remote supervisor ended without a result".into(),
            may_be_partial: partial,
            termination: RemoteTermination::Unverified("supervisor result unavailable".into()),
        })?
    }
}
fn cancelled(partial: bool, termination: RemoteTermination) -> RemoteUnixError {
    RemoteUnixError::Cancelled {
        may_be_partial: partial,
        termination,
    }
}

#[allow(
    clippy::too_many_arguments,
    clippy::disallowed_methods,
    reason = "owned adapter supervision uses a concrete process deadline, not a durable workflow timer"
)]
async fn supervise(
    session: Arc<dyn SandboxSession>,
    options: SandboxRunOptions,
    input: Option<Bytes>,
    capture: Capture,
    partial: bool,
    abort: CancelToken,
    deadline: Option<tokio::time::Instant>,
    reply: Reply,
) {
    if abort.is_cancelled()
        || deadline.is_some_and(|deadline| deadline <= tokio::time::Instant::now())
    {
        let _ = reply.send(Err(cancelled(false, RemoteTermination::NotStarted)));
        return;
    }
    let interrupted = async {
        if let Some(deadline) = deadline {
            tokio::select! {_=abort.cancelled()=>{},_=tokio::time::sleep_until(deadline)=>{}}
        } else {
            abort.cancelled().await;
        }
    };
    tokio::pin!(interrupted);
    // Construction stays inside the lazy future: an unpolled branch never invokes backend
    // code. After its first poll, admission may have occurred and the same future is retained.
    let spawning = async { session.spawn(options).await };
    tokio::pin!(spawning);
    let mut dispatched = false;
    let handle =
        match select_admission(spawning.as_mut(), interrupted.as_mut(), &mut dispatched).await {
            Some(result) => result,
            None if !dispatched => {
                let _ = reply.send(Err(cancelled(false, RemoteTermination::NotStarted)));
                return;
            }
            None => {
                let _ = reply.send(Err(cancelled(
                    partial,
                    RemoteTermination::Unverified(
                        "spawn response pending; supervisor retains cleanup ownership".into(),
                    ),
                )));
                if let Ok(process) = spawning.await {
                    let _ = cleanup(&*process).await;
                }
                return;
            }
        };
    let process: Arc<dyn SandboxProcess> = match handle {
        Ok(handle) => handle.into(),
        Err(error) => {
            let _ = reply.send(Err(RemoteUnixError::Transport {
                message: error.to_string(),
                may_be_partial: partial,
                termination: RemoteTermination::Unverified(
                    "spawn response failed after possible admission".into(),
                ),
            }));
            return;
        }
    };
    let result = {
        let write = async {
            if let Some(bytes) = input {
                process
                    .write_stdin(bytes)
                    .await
                    .map_err(|e| e.to_string())?;
            }
            process.close_stdin().await.map_err(|e| e.to_string())
        };
        let wait = async { process.wait().await.map_err(|e| e.to_string()) };
        let total = Arc::new(AtomicUsize::new(0));
        let io = async {
            futures::try_join!(
                drain(
                    process.stdout(),
                    capture.stdout,
                    false,
                    total.clone(),
                    capture.total,
                    abort.clone()
                ),
                drain(
                    process.stderr(),
                    capture.stderr,
                    capture.truncate_stderr,
                    total,
                    capture.total,
                    abort.clone()
                ),
                write,
                wait
            )
        };
        tokio::pin!(io);
        // Dropping `io` before cleanup releases any backend child/stdin mutex held by wait/write.
        tokio::select! {biased;_=&mut interrupted=>None,result=&mut io=>Some(result)}
    };
    let outcome = match result {
        Some(Ok((stdout, stderr, (), status))) => Ok(Output {
            status,
            stdout,
            stderr,
            partial,
        }),
        Some(Err(_))
            if abort.is_cancelled()
                || deadline.is_some_and(|deadline| deadline <= tokio::time::Instant::now()) =>
        {
            Err(cancelled(partial, cleanup(&*process).await))
        }
        Some(Err(message)) => Err(RemoteUnixError::Transport {
            message,
            may_be_partial: partial,
            termination: cleanup(&*process).await,
        }),
        None => Err(cancelled(partial, cleanup(&*process).await)),
    };
    let _ = reply.send(outcome);
}

async fn select_admission<T>(
    mut spawning: Pin<&mut impl Future<Output = T>>,
    mut interrupted: Pin<&mut impl Future<Output = ()>>,
    dispatched: &mut bool,
) -> Option<T> {
    let tracked = std::future::poll_fn(|context| {
        *dispatched = true;
        spawning.as_mut().poll(context)
    });
    tokio::pin!(tracked);
    tokio::select! {biased;_=&mut interrupted=>None,result=&mut tracked=>Some(result)}
}

#[allow(
    clippy::disallowed_methods,
    reason = "bounded cleanup of an actual provider process, outside durable workflows"
)]
async fn cleanup(process: &dyn SandboxProcess) -> RemoteTermination {
    let bound = std::time::Duration::from_millis(500);
    // Each phase is independently attempted. An already-exited leader may reject kill while
    // wait can still prove termination; a kill request alone never establishes that proof.
    let kill = tokio::time::timeout(bound, process.kill()).await;
    let close = tokio::time::timeout(bound, process.close_stdin()).await;
    match tokio::time::timeout(bound, process.wait()).await {
        Ok(Ok(status)) => RemoteTermination::LeaderExited(status),
        Ok(Err(error)) => RemoteTermination::Unverified(format!(
            "leader wait failed: {error}; kill={kill:?}; close={close:?}"
        )),
        Err(_) => RemoteTermination::Unverified(format!(
            "leader wait timed out; kill={kill:?}; close={close:?}"
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn ready_interruption_does_not_poll_or_invoke_a_lazy_spawn() {
        let effects = AtomicUsize::new(0);
        let spawning = async {
            effects.fetch_add(1, Ordering::SeqCst);
        };
        let interrupted = std::future::ready(());
        tokio::pin!(spawning, interrupted);
        let mut dispatched = false;
        assert!(
            select_admission(spawning.as_mut(), interrupted.as_mut(), &mut dispatched)
                .await
                .is_none()
        );
        assert!(!dispatched);
        assert_eq!(effects.load(Ordering::SeqCst), 0);
    }
}
