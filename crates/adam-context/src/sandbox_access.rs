//! Runtime sandbox access stored under [`crate::SANDBOX_KEY`] (`sandbox/state.ts` `SandboxAccess`).

use std::sync::Arc;

use adam_definitions::sandbox::{SandboxBackendSessionState, SandboxDeleteOptions, SandboxSession};
use adam_definitions::skill::SkillHandle;
use adam_definitions::{BoxError, BoxFuture};

/// Provider-owned access to the session's sandbox for the current step.
pub trait SandboxAccess: Send + Sync {
    /// Captures the serializable reconnect record committed onto the harness session.
    fn capture_state(&self) -> BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>>;
    /// Captures the reconnect record for a step commit, or a proven successful deletion.
    ///
    /// `None` clears the session checkpoint. An untouched or uncertain access must return an
    /// error instead; callers retain the prior checkpoint in that case. Existing implementations
    /// keep their required capture behavior unless they explicitly support clearing it.
    fn capture_state_for_commit(
        &self,
    ) -> BoxFuture<'_, Result<Option<SandboxBackendSessionState>, BoxError>> {
        Box::pin(async move { self.capture_state().await.map(Some) })
    }
    /// Resolves the live sandbox session, or `None` when the agent has no sandbox.
    fn get(&self) -> BoxFuture<'_, Result<Option<Arc<dyn SandboxSession>>, BoxError>>;
    /// Whether [`SandboxAccess::delete`] is supported by the active runtime.
    fn supports_delete(&self) -> bool {
        false
    }
    fn delete(&self, options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>>;
    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>>;
    /// A handle for one authored skill mounted in the sandbox (`createSandboxSkillHandle`).
    fn skill_handle(&self, identifier: &str) -> Box<dyn SkillHandle>;
}
