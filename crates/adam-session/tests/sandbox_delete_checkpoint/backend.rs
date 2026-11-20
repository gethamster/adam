use super::*;
use adam_definitions::sandbox::*;
use adam_definitions::{BoxError, BoxFuture};
use bytes::Bytes;
use futures::stream::BoxStream;

#[derive(Default)]
pub(super) struct Calls(pub Mutex<Vec<Value>>);
impl Calls {
    pub(super) fn record(&self, event: Value) {
        self.0.lock().unwrap().push(event);
    }
    pub(super) fn events(&self) -> Vec<Value> {
        self.0.lock().unwrap().clone()
    }
}

pub(super) struct Backend(pub Arc<Calls>);
impl SandboxBackend for Backend {
    fn name(&self) -> &str {
        "recording-delete-checkpoint"
    }
    fn create(
        &self,
        input: SandboxBackendCreateInput,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
        self.0.record(
            json!({"kind":"create","key":input.session_key,"existing":input.existing_metadata}),
        );
        let state = SandboxBackendSessionState {
            backend_name: self.name().into(),
            session_key: input.session_key,
            metadata: input.existing_metadata.unwrap_or_else(|| {
                json!({"resource":"actual-open-generation"})
                    .as_object()
                    .unwrap()
                    .clone()
            }),
        };
        let handle = Handle {
            state,
            calls: self.0.clone(),
        };
        Box::pin(async move { Ok(Box::new(handle) as Box<dyn SandboxBackendHandle>) })
    }
    fn prewarm(
        &self,
        _: SandboxBackendPrewarmInput,
    ) -> BoxFuture<'_, Result<SandboxBackendPrewarmResult, BoxError>> {
        self.0.record(json!({"kind":"prewarm"}));
        Box::pin(async { Err("fixture has no template/bootstrap/seed requiring prewarm".into()) })
    }
    fn cleanup_terminal(
        &self,
        input: SandboxTerminalCleanupInput,
    ) -> BoxFuture<'_, Result<Value, BoxError>> {
        self.0
            .record(json!({"kind":"terminal-cleanup","target":input.state}));
        Box::pin(async { Err("deleted checkpoint must not authorize terminal cleanup".into()) })
    }
    fn acknowledge_terminal_cleanup(
        &self,
        _: SandboxTerminalCleanupInput,
        _: Value,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        self.0.record(json!({"kind":"terminal-ack"}));
        Box::pin(async { Err("no deleted-target cleanup receipt exists".into()) })
    }
}

struct Handle {
    state: SandboxBackendSessionState,
    calls: Arc<Calls>,
}
impl SandboxBackendHandle for Handle {
    fn session(&self) -> Arc<dyn SandboxSession> {
        Arc::new(NoCompute(self.calls.clone()))
    }
    fn use_session(
        &self,
        _: Option<Value>,
    ) -> BoxFuture<'_, Result<Arc<dyn SandboxSession>, BoxError>> {
        self.calls
            .record(json!({"kind":"start","key":self.state.session_key}));
        let session = self.session();
        Box::pin(async move { Ok(session) })
    }
    fn capture_state(&self) -> BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>> {
        self.calls
            .record(json!({"kind":"capture","key":self.state.session_key}));
        let state = self.state.clone();
        Box::pin(async move { Ok(state) })
    }
    fn delete(&self, _: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        self.calls
            .record(json!({"kind":"delete","state":self.state}));
        Box::pin(async { Ok(()) })
    }
    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        self.calls.record(json!({"kind":"stop"}));
        Box::pin(async { Ok(()) })
    }
    fn shutdown(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        self.calls.record(json!({"kind":"shutdown"}));
        Box::pin(async { Ok(()) })
    }
}

/// Records framework setup operations but never starts a process or touches a real filesystem.
struct NoCompute(Arc<Calls>);
impl SandboxSession for NoCompute {
    fn id(&self) -> &str {
        "recording-resource"
    }
    fn resolve_path(&self, path: &str) -> String {
        format!("/workspace/{path}")
    }
    fn run(&self, _: SandboxRunOptions) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
        self.0.record(json!({"kind":"setup-run"}));
        Box::pin(async {
            Ok(SandboxCommandResult {
                exit_code: 0,
                stdout: String::new(),
                stderr: String::new(),
            })
        })
    }
    fn spawn(
        &self,
        _: SandboxSpawnOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        self.0.record(json!({"kind":"spawn"}));
        Box::pin(async { Err("no compute in fixture".into()) })
    }
    fn read_file(
        &self,
        _: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>> {
        Box::pin(async { Ok(None) })
    }
    fn read_binary_file(&self, _: &str) -> BoxFuture<'_, Result<Option<Bytes>, BoxError>> {
        Box::pin(async { Ok(None) })
    }
    fn read_text_file(
        &self,
        _: SandboxReadTextFileOptions,
    ) -> BoxFuture<'_, Result<Option<String>, BoxError>> {
        Box::pin(async { Ok(None) })
    }
    fn write_file(
        &self,
        _: &str,
        _: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        self.0.record(json!({"kind":"setup-file"}));
        Box::pin(async { Ok(()) })
    }
    fn write_binary_file(&self, _: &str, _: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        self.0.record(json!({"kind":"setup-file"}));
        Box::pin(async { Ok(()) })
    }
    fn write_text_file(&self, _: &str, _: String) -> BoxFuture<'_, Result<(), BoxError>> {
        self.0.record(json!({"kind":"setup-file"}));
        Box::pin(async { Ok(()) })
    }
    fn remove_path(&self, _: SandboxRemovePathOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn set_network_policy(&self, _: SandboxNetworkPolicy) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
}
