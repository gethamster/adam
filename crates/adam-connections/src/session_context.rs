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
/// Private immutable capability carried on one native MCP tools/call request.
#[derive(Clone)]
pub(crate) struct ConnectionCallContext {
    pub callback: Arc<dyn SessionContext>,
    pub requester: Option<adam_context::SharedContext>,
    pub binding: Arc<adam_context::approved_call::ApprovedCallBinding>,
}
impl ConnectionCallContext {
    pub fn ensure_active(&self) -> Result<(), adam_definitions::connection::ConnectionAuthError> {
        if self.binding.is_active() {
            Ok(())
        } else {
            Err(inactive_approved_call())
        }
    }
}

fn inactive_approved_call() -> adam_definitions::connection::ConnectionAuthError {
    crate::errors::connection_authorization_failed(
        "approved-call",
        crate::errors::ConnectionAuthorizationFailedErrorOptions {
            message: Some("The approved call is no longer active.".into()),
            reason: Some("approved_call_inactive".into()),
            retryable: Some(false),
        },
    )
}

struct ApprovedConnectionContext {
    base: Arc<dyn SessionContext>,
    approval: Arc<adam_definitions::approved_call::ApprovedCall>,
}
impl SessionContext for ApprovedConnectionContext {
    fn session(&self) -> &SessionInfo {
        self.base.session()
    }
    fn approval(&self) -> Option<&adam_definitions::approved_call::ApprovedCall> {
        Some(&self.approval)
    }
    fn get_sandbox(&self) -> BoxFuture<'_, Result<Arc<dyn RuntimeSandboxSession>, BoxError>> {
        self.base.get_sandbox()
    }
    fn get_skill(&self, identifier: &str) -> Result<Box<dyn SkillHandle>, BoxError> {
        self.base.get_skill(identifier)
    }
}

/// Captures only runtime-owned approval authority for this transport's exact owning call.
/// It may be dormant during metadata; no callback receives it before actual execution.
pub(crate) fn capture_connection_call_context(scope: &str) -> Option<ConnectionCallContext> {
    use adam_context::ContextReaderExt;
    let requester = adam_context::current_context();
    let binding = requester
        .as_ref()?
        .lock()
        .get(&adam_context::approved_call::APPROVED_CALL_BINDING_KEY)
        .cloned()?;
    let approval = binding.capability(scope, || {
        let auth = Arc::new(crate::authorization_context::AuthorizationContext::new(
            scope, None,
        ));
        let identity = binding.responder.clone();
        let frozen_identity = identity.clone();
        let lifetime = Arc::downgrade(&binding);
        adam_definitions::approved_call::ApprovedCall {
            responder: adam_definitions::approved_call::ApprovalResponder::new(
                identity,
                Arc::new(move |provider, options| {
                    let auth = auth.clone();
                    let identity = frozen_identity.clone();
                    let lifetime = lifetime.clone();
                    Box::pin(async move {
                        let Some(binding) = lifetime.upgrade() else {
                            return Err(inactive_approved_call());
                        };
                        if !binding.is_active() {
                            return Err(inactive_approved_call());
                        }
                        let result = auth.get_responder_token(identity, provider, options).await;
                        if !binding.is_active() {
                            return Err(inactive_approved_call());
                        }
                        result
                    })
                }),
            ),
        }
    });
    Some(ConnectionCallContext {
        callback: Arc::new(ApprovedConnectionContext {
            base: connection_callback_context(),
            approval,
        }),
        requester,
        binding,
    })
}

/// The actual connection call's callback context. Metadata uses the ordinary context above.
pub(crate) fn connection_call_callback_context(
    scope: &str,
    call_id: &str,
) -> Result<Arc<dyn SessionContext>, BoxError> {
    match capture_connection_call_context(scope) {
        Some(context) if context.binding.call_id == call_id => {
            if context.binding.is_pending() {
                return Ok(connection_callback_context());
            }
            context
                .ensure_active()
                .map_err(|error| Box::new(error) as BoxError)?;
            Ok(context.callback)
        }
        Some(_) => Err("Connection call identity does not match its retained approval.".into()),
        None => Ok(connection_callback_context()),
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
