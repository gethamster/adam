//! Base context shared by tool executors (`context/build-base-tool-context.ts`) and the
//! abort-bound sandbox session (`execution/sandbox/abort-bound-session.ts`).

use std::sync::Arc;

use adam_definitions::context::{CancelToken, SessionContext, SessionInfo};
use adam_definitions::sandbox::{
    RuntimeSandboxSession, SandboxCommandResult, SandboxDeleteOptions, SandboxNetworkPolicy,
    SandboxProcess, SandboxReadTextFileOptions, SandboxRemovePathOptions, SandboxRunOptions,
    SandboxSession, SandboxSpawnOptions,
};
use adam_definitions::skill::SkillHandle;
use adam_definitions::{BoxError, BoxFuture, BoxStream};
use bytes::Bytes;

use crate::callback_context::{CallbackContext, build_callback_context};
use crate::error::ContextResult;

/// Base context shared by tool executors.
#[derive(Clone, Debug)]
pub struct BaseToolContext {
    pub callback: CallbackContext,
    pub abort: CancelToken,
    pub call_id: String,
    pub tool_name: String,
}

#[derive(Clone, Debug)]
pub struct BuildBaseToolContextInput {
    pub abort: Option<CancelToken>,
    pub tool_call_id: String,
    pub tool_name: String,
}

/// Builds the base context for one tool execution.
pub fn build_base_tool_context(input: BuildBaseToolContextInput) -> ContextResult<BaseToolContext> {
    Ok(BaseToolContext {
        callback: build_callback_context()?,
        abort: input.abort.unwrap_or_default(),
        call_id: input.tool_call_id,
        tool_name: input.tool_name,
    })
}

impl SessionContext for BaseToolContext {
    fn session(&self) -> &SessionInfo {
        self.callback.session()
    }
    fn get_sandbox(&self) -> BoxFuture<'_, Result<Arc<dyn RuntimeSandboxSession>, BoxError>> {
        Box::pin(async move {
            let sandbox = self.callback.get_sandbox().await?;
            Ok(bind_sandbox_abort_signal(sandbox, self.abort.clone()))
        })
    }
    fn get_skill(&self, identifier: &str) -> Result<Box<dyn SkillHandle>, BoxError> {
        self.callback.get_skill(identifier)
    }
}

/// Binds the turn cancellation token into every command and file operation of a sandbox
/// session: each call runs under a fresh token linked to the turn token and the call's own.
pub fn bind_sandbox_abort_signal(
    sandbox: Arc<dyn RuntimeSandboxSession>,
    abort: CancelToken,
) -> Arc<dyn RuntimeSandboxSession> {
    Arc::new(AbortBoundSandboxSession { sandbox, abort })
}

struct AbortBoundSandboxSession {
    sandbox: Arc<dyn RuntimeSandboxSession>,
    abort: CancelToken,
}

impl AbortBoundSandboxSession {
    fn bind(&self, call: Option<CancelToken>) -> CancelToken {
        match call {
            Some(call) => CancelToken::any([self.abort.clone(), call]),
            None => CancelToken::any([self.abort.clone()]),
        }
    }
}

impl SandboxSession for AbortBoundSandboxSession {
    fn id(&self) -> &str {
        self.sandbox.id()
    }
    fn resolve_path(&self, path: &str) -> String {
        self.sandbox.resolve_path(path)
    }
    fn run(
        &self,
        mut options: SandboxRunOptions,
    ) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
        options.abort = Some(self.bind(options.abort.take()));
        self.sandbox.run(options)
    }
    fn spawn(
        &self,
        mut options: SandboxSpawnOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        options.abort = Some(self.bind(options.abort.take()));
        self.sandbox.spawn(options)
    }
    fn read_file(
        &self,
        path: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>> {
        self.sandbox.read_file(path)
    }
    fn read_binary_file(&self, path: &str) -> BoxFuture<'_, Result<Option<Bytes>, BoxError>> {
        self.sandbox.read_binary_file(path)
    }
    fn read_text_file(
        &self,
        mut options: SandboxReadTextFileOptions,
    ) -> BoxFuture<'_, Result<Option<String>, BoxError>> {
        options.abort = Some(self.bind(options.abort.take()));
        self.sandbox.read_text_file(options)
    }
    fn write_file(
        &self,
        path: &str,
        data: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        self.sandbox.write_file(path, data)
    }
    fn write_binary_file(&self, path: &str, data: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        self.sandbox.write_binary_file(path, data)
    }
    fn write_text_file(&self, path: &str, text: String) -> BoxFuture<'_, Result<(), BoxError>> {
        self.sandbox.write_text_file(path, text)
    }
    fn remove_path(
        &self,
        mut options: SandboxRemovePathOptions,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        options.abort = Some(self.bind(options.abort.take()));
        self.sandbox.remove_path(options)
    }
    fn set_network_policy(
        &self,
        policy: SandboxNetworkPolicy,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        self.sandbox.set_network_policy(policy)
    }
}

impl RuntimeSandboxSession for AbortBoundSandboxSession {
    fn delete(&self, mut options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        options.abort = Some(self.bind(options.abort.take()));
        self.sandbox.delete(options)
    }
    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        self.sandbox.stop()
    }
}
