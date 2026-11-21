//! Base context shared by tool executors (`context/build-base-tool-context.ts`) and the
//! abort-bound sandbox session (`execution/sandbox/abort-bound-session.ts`).

use std::sync::Arc;

use adam_definitions::connection::{
    ConnectionAuthError, ConnectionPrincipal, TokenRequest, TokenResult, ToolAuthOptions,
    ToolAuthProvider,
};
use adam_definitions::context::{CancelToken, SessionContext, SessionInfo};
use adam_definitions::sandbox::{
    RuntimeSandboxSession, SandboxCommandResult, SandboxDeleteOptions, SandboxNetworkPolicy,
    SandboxProcess, SandboxReadTextFileOptions, SandboxRemovePathOptions, SandboxRunOptions,
    SandboxSession, SandboxSpawnOptions,
};
use adam_definitions::skill::SkillHandle;
use adam_definitions::tool::{ToolContext, ToolError};
use adam_definitions::{BoxError, BoxFuture, BoxStream};
use bytes::Bytes;

use crate::callback_context::{CallbackContext, build_callback_context};
use crate::error::ContextResult;

/// Base context shared by tool executors.
#[derive(Clone, Debug)]
pub struct BaseToolContext {
    pub callback: CallbackContext,
    pub channel: Option<adam_definitions::channel::ToolChannelContext>,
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
        channel: crate::container::current_context().and_then(|ctx| {
            use crate::ContextReaderExt;
            ctx.lock().get(&crate::keys::TOOL_CHANNEL_KEY).cloned()
        }),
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

impl ToolContext for BaseToolContext {
    fn channel(&self) -> adam_definitions::channel::ToolChannelInfo {
        self.channel
            .as_ref()
            .map(|context| context.channel.clone())
            .unwrap_or_default()
    }
    fn to(
        &self,
        channel: &dyn adam_definitions::channel::ChannelExport,
        target: serde_json::Value,
    ) -> Result<Box<dyn adam_definitions::channel::ToolChannelTarget>, BoxError> {
        let context = self
            .channel
            .as_ref()
            .ok_or("ctx.to() is unavailable outside its native tool turn.")?;
        (context.to)(channel, target)
    }

    fn abort(&self) -> &CancelToken {
        &self.abort
    }
    fn call_id(&self) -> &str {
        &self.call_id
    }
    fn tool_name(&self) -> &str {
        &self.tool_name
    }
    fn get_token(
        &self,
        provider: ToolAuthProvider,
        options: Option<ToolAuthOptions>,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>> {
        Box::pin(async move {
            let options = options.unwrap_or_default();
            let Some(connection) = options.connection else {
                return Err(ConnectionAuthError::Other(
                    "ctx.getToken() requires a connection context with the provider's URL.".into(),
                ));
            };
            provider
                .get_token(TokenRequest {
                    principal: session_principal(self.session()),
                    connection,
                })
                .await
        })
    }
    fn require_auth(
        &self,
        provider: ToolAuthProvider,
        options: Option<ToolAuthOptions>,
    ) -> ToolError {
        let name = options
            .as_ref()
            .and_then(|options| options.display_name.clone())
            .or_else(|| provider.display_name().map(str::to_string))
            .unwrap_or_else(|| "provider".to_string());
        ToolError::Authorization(ConnectionAuthError::required(name))
    }
}

/// The connection principal for the session's current caller (`app` when anonymous).
pub fn session_principal(session: &SessionInfo) -> ConnectionPrincipal {
    match &session.auth.current {
        Some(auth) => ConnectionPrincipal::User {
            id: auth.principal_id.clone(),
            issuer: auth.issuer.clone(),
            attributes: Some(auth.attributes.clone()),
        },
        None => ConnectionPrincipal::App,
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
    fn run_credential_control(
        &self,
        command: adam_definitions::sandbox::SandboxCredentialControlCommand,
        abort: Option<CancelToken>,
    ) -> BoxFuture<'_, Result<adam_definitions::sandbox::SandboxCommandResult, BoxError>> {
        // Revocation/release must survive cancellation of the ordinary tool command.
        // Acquire/probe still inherit this call's abort; cleanup actions use their retained caller.
        let abort = match &command {
            adam_definitions::sandbox::SandboxCredentialControlCommand::Probe
            | adam_definitions::sandbox::SandboxCredentialControlCommand::Acquire { .. } => {
                Some(self.bind(abort))
            }
            _ => abort,
        };
        self.sandbox.run_credential_control(command, abort)
    }

    fn current_base_network_policy(
        &self,
    ) -> BoxFuture<'_, Result<Option<SandboxNetworkPolicy>, BoxError>> {
        Box::pin(async move {
            crate::sandbox_filesystem_abort::ensure_active(&self.abort)?;
            let policy = self.sandbox.current_base_network_policy().await?;
            crate::sandbox_filesystem_abort::ensure_active(&self.abort)?;
            Ok(policy)
        })
    }

    fn open_credential_command_session(
        &self,
    ) -> BoxFuture<
        '_,
        Result<
            Option<Box<dyn adam_definitions::sandbox::SandboxCredentialCommandSession>>,
            BoxError,
        >,
    > {
        Box::pin(async move {
            crate::sandbox_filesystem_abort::ensure_active(&self.abort)?;
            let handle = self.sandbox.open_credential_command_session().await?;
            if self.abort.is_cancelled() {
                if let Some(handle) = handle {
                    handle.close().await?;
                }
                return Err("Sandbox operation cancelled".into());
            }
            Ok(handle)
        })
    }

    fn command_uid(&self) -> BoxFuture<'_, Result<Option<u32>, BoxError>> {
        self.sandbox.command_uid()
    }

    fn supports_ephemeral_credential_overlays(&self) -> bool {
        self.sandbox.supports_ephemeral_credential_overlays()
    }
    fn install_credential_overlay(
        &self,
        overlay: adam_definitions::sandbox::SandboxCredentialOverlay,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        if !self.supports_ephemeral_credential_overlays() {
            return Box::pin(async {
                Err("This sandbox does not support ephemeral credential overlays.".into())
            });
        }
        self.sandbox.install_credential_overlay(overlay)
    }
    fn remove_credential_overlay(
        &self,
        owner: String,
        lease_id: String,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        if !self.supports_ephemeral_credential_overlays() {
            return Box::pin(async {
                Err("This sandbox does not support ephemeral credential overlays.".into())
            });
        }
        self.sandbox.remove_credential_overlay(owner, lease_id)
    }

    fn supports_conditional_header_transforms(&self) -> bool {
        self.sandbox.supports_conditional_header_transforms()
    }

    fn acquire_operation_lease(
        &self,
    ) -> BoxFuture<
        '_,
        Result<Option<Box<dyn adam_definitions::sandbox::SandboxOperationLease>>, BoxError>,
    > {
        Box::pin(async {
            if self.abort.is_cancelled() {
                return Err("Sandbox operation cancelled".into());
            }
            self.sandbox.acquire_operation_lease().await
        })
    }

    fn filesystem(
        &self,
    ) -> Option<Arc<dyn adam_definitions::sandbox_filesystem::SandboxFileSystem>> {
        self.sandbox.filesystem().map(|inner| {
            Arc::new(crate::sandbox_filesystem_abort::AbortBoundFileSystem {
                inner,
                abort: self.abort.clone(),
            }) as Arc<dyn adam_definitions::sandbox_filesystem::SandboxFileSystem>
        })
    }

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
        let abort = self.bind(options.abort.take());
        options.abort = Some(abort.clone());
        Box::pin(async move {
            crate::sandbox_filesystem_abort::ensure_active(&abort)?;
            self.sandbox.run(options).await
        })
    }
    fn spawn(
        &self,
        mut options: SandboxSpawnOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        let abort = self.bind(options.abort.take());
        options.abort = Some(abort.clone());
        Box::pin(async move {
            crate::sandbox_filesystem_abort::ensure_active(&abort)?;
            self.sandbox.spawn(options).await
        })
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
        if let Err(error) =
            policy.ensure_conditional_header_support(self.supports_conditional_header_transforms())
        {
            return Box::pin(async move { Err(error) });
        }
        self.sandbox.set_network_policy(policy)
    }
}

impl RuntimeSandboxSession for AbortBoundSandboxSession {
    fn capture_state(
        &self,
    ) -> BoxFuture<'_, Result<adam_definitions::sandbox::SandboxBackendSessionState, BoxError>>
    {
        self.sandbox.capture_state()
    }
    fn delete(&self, mut options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        options.abort = Some(self.bind(options.abort.take()));
        self.sandbox.delete(options)
    }
    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        self.sandbox.stop()
    }
}
