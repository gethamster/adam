//! Builds the `SessionContext` every authored callback receives (`context/build-callback-context.ts`).

use std::sync::Arc;

use adam_definitions::context::{SessionContext, SessionInfo};
use adam_definitions::sandbox::{
    RuntimeSandboxSession, SandboxCommandResult, SandboxDeleteOptions, SandboxNetworkPolicy,
    SandboxProcess, SandboxReadTextFileOptions, SandboxRemovePathOptions, SandboxRunOptions,
    SandboxSession, SandboxSpawnOptions,
};
use adam_definitions::skill::SkillHandle;
use adam_definitions::{BoxError, BoxFuture, BoxStream};
use bytes::Bytes;

use crate::container::load_context;
use crate::error::{ContextError, ContextResult};
use crate::key::ContextReaderExt;
use crate::keys::{SANDBOX_KEY, SESSION_KEY};
use crate::sandbox_access::SandboxAccess;

const SANDBOX_UNAVAILABLE: &str = "eve sandbox runtime access is unavailable in the current async context. Call ctx.getSandbox() only from authored runtime functions such as tools, hooks, and channel events.";
const SKILL_UNAVAILABLE: &str = "eve sandbox runtime access is unavailable in the current async context. Call ctx.getSkill() only from authored runtime functions such as tools, hooks, and channel events.";

/// The `SessionContext` projection of the active scope.
#[derive(Clone)]
pub struct CallbackContext {
    session: SessionInfo,
    sandbox: Option<Arc<dyn SandboxAccess>>,
}

impl std::fmt::Debug for CallbackContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CallbackContext")
            .field("session", &self.session)
            .field("has_sandbox", &self.sandbox.is_some())
            .finish()
    }
}

impl CallbackContext {
    pub fn sandbox_access(&self) -> Option<&Arc<dyn SandboxAccess>> {
        self.sandbox.as_ref()
    }
}

/// Builds a `SessionContext` from an explicit container, without the ambient scope. Shared by
/// [`build_callback_context`] and callers (such as `adam-memory`'s lifecycle dispatchers) that
/// already hold a `&ContextContainer` and run outside a managed [`crate::container::scoped`]
/// future.
pub fn build_callback_context_from(
    ctx: &(impl crate::key::ContextReader + ?Sized),
) -> ContextResult<CallbackContext> {
    let session = ctx.require(&SESSION_KEY)?;
    Ok(CallbackContext {
        session: SessionInfo {
            id: session.session_id.clone(),
            auth: session.auth.clone(),
            turn: session.turn.clone(),
            parent: session.parent.clone(),
        },
        sandbox: ctx.get(&SANDBOX_KEY).cloned(),
    })
}

/// Builds a `SessionContext` from the active scope. Must be called inside a harness step.
pub fn build_callback_context() -> ContextResult<CallbackContext> {
    let ctx = load_context()?;
    let guard = ctx.lock();
    build_callback_context_from(&*guard)
}

impl SessionContext for CallbackContext {
    fn session(&self) -> &SessionInfo {
        &self.session
    }

    fn get_sandbox(&self) -> BoxFuture<'_, Result<Arc<dyn RuntimeSandboxSession>, BoxError>> {
        Box::pin(async move {
            let Some(access) = &self.sandbox else {
                return Err(ContextError::new(SANDBOX_UNAVAILABLE).into());
            };
            let Some(sandbox) = access.get().await? else {
                return Err(ContextError::new(
                    "The sandbox is not available in the current authored runtime context.",
                )
                .into());
            };
            Ok(Arc::new(RuntimeSandboxLifecycle {
                sandbox,
                access: Arc::clone(access),
            }) as Arc<dyn RuntimeSandboxSession>)
        })
    }

    fn get_skill(&self, identifier: &str) -> Result<Box<dyn SkillHandle>, BoxError> {
        let Some(access) = &self.sandbox else {
            return Err(ContextError::new(SKILL_UNAVAILABLE).into());
        };
        Ok(access.skill_handle(identifier))
    }
}

/// A sandbox session whose lifecycle operations route through the provider-owned access.
pub struct RuntimeSandboxLifecycle {
    sandbox: Arc<dyn SandboxSession>,
    access: Arc<dyn SandboxAccess>,
}

impl RuntimeSandboxLifecycle {
    pub fn new(sandbox: Arc<dyn SandboxSession>, access: Arc<dyn SandboxAccess>) -> Self {
        Self { sandbox, access }
    }
}

impl SandboxSession for RuntimeSandboxLifecycle {
    fn run_credential_control(
        &self,
        command: adam_definitions::sandbox::SandboxCredentialControlCommand,
        abort: Option<adam_definitions::context::CancelToken>,
    ) -> BoxFuture<'_, Result<adam_definitions::sandbox::SandboxCommandResult, BoxError>> {
        self.sandbox.run_credential_control(command, abort)
    }

    fn current_base_network_policy(
        &self,
    ) -> BoxFuture<'_, Result<Option<SandboxNetworkPolicy>, BoxError>> {
        self.sandbox.current_base_network_policy()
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
        self.sandbox.open_credential_command_session()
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
        self.sandbox.acquire_operation_lease()
    }

    fn filesystem(
        &self,
    ) -> Option<Arc<dyn adam_definitions::sandbox_filesystem::SandboxFileSystem>> {
        self.sandbox.filesystem()
    }

    fn id(&self) -> &str {
        self.sandbox.id()
    }
    fn resolve_path(&self, path: &str) -> String {
        self.sandbox.resolve_path(path)
    }
    fn run(
        &self,
        options: SandboxRunOptions,
    ) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
        self.sandbox.run(options)
    }
    fn spawn(
        &self,
        options: SandboxSpawnOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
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
        options: SandboxReadTextFileOptions,
    ) -> BoxFuture<'_, Result<Option<String>, BoxError>> {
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
        options: SandboxRemovePathOptions,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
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

impl RuntimeSandboxSession for RuntimeSandboxLifecycle {
    fn capture_state(
        &self,
    ) -> BoxFuture<'_, Result<adam_definitions::sandbox::SandboxBackendSessionState, BoxError>>
    {
        self.access.capture_state()
    }
    fn delete(&self, options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            if !self.access.supports_delete() {
                return Err(ContextError::new(
                    "The active sandbox runtime does not support deletion.",
                )
                .into());
            }
            self.access.delete(options).await
        })
    }
    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        self.access.stop()
    }
}
