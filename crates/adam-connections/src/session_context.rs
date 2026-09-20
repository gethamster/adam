//! The `SessionContext` handed to authored connection callbacks (`context/build-callback-context.ts`).
//!
//! eve's `buildCallbackContext()` requires an active session; connection callbacks also run
//! from contexts where the session projection is not installed (the OAuth callback route, a
//! `connection_search` probe outside a turn), so this module falls back to an empty session
//! rather than failing the call.

use std::sync::Arc;

use adam_context::callback_context::build_callback_context;
use adam_definitions::context::{SessionContext, SessionInfo};
use adam_definitions::sandbox::RuntimeSandboxSession;
use adam_definitions::skill::SkillHandle;
use adam_definitions::{BoxError, BoxFuture};
use adam_protocol::{SessionAuth, SessionTurn};

const SANDBOX_UNAVAILABLE: &str = "No sandbox is available in this context.";
const SKILLS_UNAVAILABLE: &str = "No skills are available in this context.";

/// A session context with no session, sandbox or skills.
pub struct FallbackSessionContext {
    session: SessionInfo,
}

impl Default for FallbackSessionContext {
    fn default() -> Self {
        Self {
            session: SessionInfo {
                id: String::new(),
                auth: SessionAuth::default(),
                turn: SessionTurn {
                    id: String::new(),
                    sequence: 0,
                },
                parent: None,
            },
        }
    }
}

impl SessionContext for FallbackSessionContext {
    fn session(&self) -> &SessionInfo {
        &self.session
    }
    fn get_sandbox(&self) -> BoxFuture<'_, Result<Arc<dyn RuntimeSandboxSession>, BoxError>> {
        Box::pin(async { Err(SANDBOX_UNAVAILABLE.into()) })
    }
    fn get_skill(&self, _identifier: &str) -> Result<Box<dyn SkillHandle>, BoxError> {
        Err(SKILLS_UNAVAILABLE.into())
    }
}

/// The active callback context, or [`FallbackSessionContext`] when no session is projected.
pub fn connection_callback_context() -> Arc<dyn SessionContext> {
    match build_callback_context() {
        Ok(ctx) => Arc::new(ctx),
        Err(_) => Arc::new(FallbackSessionContext::default()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn falls_back_to_an_empty_session_outside_a_runtime_scope() {
        let ctx = connection_callback_context();
        assert_eq!(ctx.session().id, "");
        assert!(ctx.get_sandbox().await.is_err());
        assert!(ctx.get_skill("skill").is_err());
    }
}
