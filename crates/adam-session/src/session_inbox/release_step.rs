//! Committing hook disposal before the readers stop (`execution/session-inbox/release-step.ts`).
//!
//! eve runs this inside a `"use step"` so the durable disposal commit lands before the run's
//! readers are torn down; adam keeps the same shape, journaling `hook_disposed` against the
//! owning run through the store.

use adam_workflow::{CreateEvent, CreateEventParams, EventData};

use crate::error::{SessionError, SessionResult};

/// Disposes every listed hook owned by `owner_run_id`, ignoring tokens no active hook owns.
pub async fn release_session_hooks(
    engine: &adam_workflow::Engine,
    owner_run_id: &str,
    tokens: &[String],
) -> SessionResult<()> {
    let mut failure: Option<SessionError> = None;
    for token in tokens {
        let Ok(hook) = engine.get_hook_by_token(token).await else {
            continue;
        };
        if hook.run_id != owner_run_id {
            failure.get_or_insert_with(|| {
                SessionError::message("Cannot release a session hook owned by another workflow.")
            });
            continue;
        }
        let request = CreateEvent::new(
            Some(&hook.hook_id),
            EventData::HookDisposed {
                token: Some(token.clone()),
            },
        );
        if let Err(error) = engine
            .store()
            .create_event(Some(&hook.run_id), request, CreateEventParams::default())
            .await
            && failure.is_none()
        {
            failure = Some(error.into());
        }
    }
    match failure {
        Some(error) => Err(error),
        None => Ok(()),
    }
}
