//! Forwards a task child's blocking transitions to its parent's session callback
//! (`execution/task-event-callback.ts`).
//!
//! Task children report HITL and authorization transitions exclusively to the parent's task run,
//! so the run can block/unblock the task under one durable decision and only the parent channel
//! owns the interaction. A forwarded event is therefore suppressed from the child's own stream.

use adam_context::keys::{CONTINUATION_TOKEN_KEY, SESSION_CALLBACK_KEY, SESSION_ID_KEY};
use adam_context::{ContextReaderExt, SharedContext};
use adam_protocol::StreamEventBody;

use crate::child_session_runtime::child_session_runtime;
use crate::error::{SessionError, SessionResult};

/// Whether `event` is one of the blocking transitions a task child forwards.
pub fn is_forwarded_task_event(event: &StreamEventBody) -> bool {
    matches!(
        event,
        StreamEventBody::InputRequested(_)
            | StreamEventBody::AuthorizationRequired(_)
            | StreamEventBody::AuthorizationCompleted(_)
    )
}

/// `forwardTaskEventToSessionCallback`: returns whether the event was forwarded and must
/// therefore be suppressed locally.
pub async fn forward_task_event_to_session_callback(
    ctx: &SharedContext,
    event: &StreamEventBody,
) -> SessionResult<bool> {
    let (callback, runtime, continuation_token, session_id) = {
        let guard = ctx.lock();
        let Some(callback) = guard.get(&SESSION_CALLBACK_KEY).cloned() else {
            return Ok(false);
        };
        if callback.task_id.is_none() || !is_forwarded_task_event(event) {
            return Ok(false);
        }
        let continuation_token = guard
            .get(&CONTINUATION_TOKEN_KEY)
            .cloned()
            .ok_or_else(|| SessionError::message("Missing continuation token."))?;
        let session_id = guard
            .get(&SESSION_ID_KEY)
            .cloned()
            .ok_or_else(|| SessionError::message("Missing session id."))?;
        (
            callback,
            child_session_runtime(&guard),
            continuation_token,
            session_id,
        )
    };
    runtime
        .fire_task_event_callback(&callback, &continuation_token, &session_id, event)
        .await?;
    Ok(true)
}
