//! The session tier's [`ResumeAuthorizationCallback`] implementation
//! (`execution/connections/callback-route.ts`'s `resumeAuthorizationCallback`).
//!
//! The connections tier sits below the session tier, so it never resumes a hook itself; it takes
//! this trait object instead. The physical hook token was minted by `ctx.create_hook` inside the
//! parked turn's workflow step, so resuming it is the same primitive
//! [`adam_workflow::Engine::resume_hook_for_purpose`] checks its stored session/sign-in purpose
//! before appending to that exact hook, independently of the callback payload or token spelling.

use std::sync::Arc;

use adam_connections::callback_route::{AuthorizationCallbackPayload, ResumeAuthorizationCallback};
use adam_definitions::{BoxError, BoxFuture};
use adam_workflow::{Engine, HookPurpose};

#[cfg(test)]
#[path = "connection_callback_purpose_tests.rs"]
mod tests;

/// Resumes a connection authorization callback through the durable engine.
pub struct SessionResumeAuthorizationCallback {
    engine: Arc<Engine>,
}

impl SessionResumeAuthorizationCallback {
    pub fn new(engine: Arc<Engine>) -> Arc<Self> {
        Arc::new(Self { engine })
    }
}

impl ResumeAuthorizationCallback for SessionResumeAuthorizationCallback {
    fn resume(
        &self,
        token: String,
        payload: AuthorizationCallbackPayload,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            let value = serde_json::to_value(&payload).map_err(BoxError::from)?;
            self.engine
                .resume_hook_for_purpose(
                    &token,
                    value,
                    &[
                        HookPurpose::SessionInbox,
                        HookPurpose::ConnectionAuthorization,
                    ],
                )
                .await
                .map(|_| ())
                .map_err(|error| -> BoxError { error.to_string().into() })
        })
    }
}
