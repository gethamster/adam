//! A real authorized subprocess transport. Binary I/O primitives deliberately fail, so tests
//! cannot pass through an accidental host-file or uncancellable primitive fallback.
use adam_definitions::{
    BoxError, BoxFuture, BoxStream,
    sandbox::{
        InternalSandboxSession, SandboxNetworkPolicy, SandboxProcess, SandboxRemovePathOptions,
        SandboxSession, SandboxSpawnOptions,
    },
};
use bytes::Bytes;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

#[derive(Default)]
pub(super) struct Calls {
    pub(super) spawns: AtomicUsize,
    pub(super) kills: AtomicUsize,
    pub(super) processes: Mutex<Vec<Arc<dyn SandboxProcess>>>,
    pub(super) fault: Mutex<Option<Fault>>,
    pub(super) response_gate: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
}
pub(super) enum Fault {
    Stdout(Bytes),
    Exit(i32),
    PreviousExit(i32),
    GrepExit(i32),
    ListingStdout(Bytes),
    DataKillError,
    DataWaitError,
}
struct SpawnOnly {
    session: Arc<dyn SandboxSession>,
    calls: Arc<Calls>,
}
pub(super) fn wrap(session: Arc<dyn SandboxSession>) -> (Arc<dyn SandboxSession>, Arc<Calls>) {
    let calls = Arc::new(Calls::default());
    (
        crate_session(Arc::new(SpawnOnly {
            session,
            calls: calls.clone(),
        })),
        calls,
    )
}
fn crate_session(inner: Arc<dyn InternalSandboxSession>) -> Arc<dyn SandboxSession> {
    adam_sandbox::build_sandbox_session(inner)
}
impl InternalSandboxSession for SpawnOnly {
    fn id(&self) -> &str {
        self.session.id()
    }
    fn resolve_path(&self, path: &str) -> String {
        self.session.resolve_path(path)
    }
    fn spawn(
        &self,
        options: SandboxSpawnOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        Box::pin(async move {
            self.calls.spawns.fetch_add(1, Ordering::SeqCst);
            let is_probe = options
                .shell_command()
                .is_some_and(|script| script.contains("__PI_REALPATH_FRAME__"));
            let fault = {
                let mut pending = self.calls.fault.lock().unwrap();
                let script = options.shell_command().unwrap_or("");
                let matches = match pending.as_ref() {
                    Some(Fault::Stdout(_) | Fault::Exit(_)) => is_probe,
                    Some(Fault::PreviousExit(_)) => script.starts_with("if [ -e "),
                    Some(Fault::GrepExit(_)) => script.starts_with("exec grep "),
                    Some(Fault::ListingStdout(_)) => script.contains("-mindepth 1 -maxdepth 1"),
                    Some(Fault::DataKillError | Fault::DataWaitError) => {
                        script.starts_with("exec cat ")
                    }
                    None => false,
                };
                if matches { pending.take() } else { None }
            };
            let gate = if options
                .shell_command()
                .is_some_and(|script| script.starts_with("exec cat "))
            {
                self.calls.response_gate.lock().unwrap().take()
            } else {
                None
            };
            let process: Arc<dyn SandboxProcess> = Arc::from(self.session.spawn(options).await?);
            self.calls.processes.lock().unwrap().push(process.clone());
            if let Some(gate) = gate {
                let _ = gate.await;
            }
            Ok(Box::new(Tracked {
                inner: process,
                calls: self.calls.clone(),
                fault,
            }) as Box<dyn SandboxProcess>)
        })
    }
    fn read_file(
        &self,
        _: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>> {
        Box::pin(async {
            Err("remote consumer must use authorized raw spawn, not direct file primitives".into())
        })
    }
    fn write_file(
        &self,
        _: &str,
        _: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async {
            Err("remote consumer must use authorized raw spawn, not direct file primitives".into())
        })
    }
    fn remove_path(&self, _: SandboxRemovePathOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Err("remote consumer must not remove paths".into()) })
    }
    fn set_network_policy(&self, _: SandboxNetworkPolicy) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Err("remote consumer must not change network policy".into()) })
    }
}
struct Tracked {
    inner: Arc<dyn SandboxProcess>,
    calls: Arc<Calls>,
    fault: Option<Fault>,
}
impl SandboxProcess for Tracked {
    fn stdout(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
        let source = self.inner.stdout();
        if let Some(Fault::Stdout(replacement) | Fault::ListingStdout(replacement)) = &self.fault {
            use futures::TryStreamExt as _;
            let replacement = replacement.clone();
            Box::pin(futures::stream::once(async move {
                let _: Vec<Bytes> = source.try_collect().await?;
                Ok(replacement)
            }))
        } else {
            source
        }
    }
    fn stderr(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
        self.inner.stderr()
    }
    fn write_stdin(&self, b: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        self.inner.write_stdin(b)
    }
    fn close_stdin(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        self.inner.close_stdin()
    }
    fn wait(&self) -> BoxFuture<'_, Result<i32, BoxError>> {
        Box::pin(async move {
            let actual = self.inner.wait().await?;
            if matches!(self.fault, Some(Fault::DataWaitError)) {
                return Err("injected lost wait response".into());
            }
            Ok(match self.fault {
                Some(
                    Fault::Exit(status) | Fault::PreviousExit(status) | Fault::GrepExit(status),
                ) => status,
                _ => actual,
            })
        })
    }
    fn kill(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        self.calls.kills.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            self.inner.kill().await?;
            if matches!(self.fault, Some(Fault::DataKillError)) {
                return Err("injected lost kill response".into());
            }
            Ok(())
        })
    }
}
