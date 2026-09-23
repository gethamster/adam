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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use adam_context::{ContextContainer, share};
    use adam_definitions::BoxFuture;
    use adam_protocol::{InputRequestedData, SessionCallback};
    use parking_lot::Mutex;

    use super::*;
    use crate::child_session_runtime::{ChildSessionRuntime, set_child_session_runtime};

    type Forwarded = (String, String, String, &'static str);

    #[derive(Default)]
    struct RecordingRuntime {
        forwarded: Mutex<Vec<Forwarded>>,
    }

    impl ChildSessionRuntime for RecordingRuntime {
        fn fire_task_event_callback<'a>(
            &'a self,
            callback: &'a SessionCallback,
            child_continuation_token: &'a str,
            child_session_id: &'a str,
            event: &'a StreamEventBody,
        ) -> BoxFuture<'a, SessionResult<()>> {
            self.forwarded.lock().push((
                callback.url.clone(),
                child_continuation_token.to_string(),
                child_session_id.to_string(),
                event.event_type(),
            ));
            Box::pin(async { Ok(()) })
        }
    }

    fn input_requested() -> StreamEventBody {
        StreamEventBody::InputRequested(InputRequestedData {
            requests: Vec::new(),
            sequence: 1,
            step_index: 0,
            turn_id: "turn-1".into(),
        })
    }

    fn context(task_id: Option<&str>, runtime: Arc<RecordingRuntime>) -> SharedContext {
        let mut container = ContextContainer::new();
        container.set(
            &SESSION_CALLBACK_KEY,
            SessionCallback {
                call_id: "call-1".into(),
                subagent_name: "remote-loopback".into(),
                task_id: task_id.map(str::to_string),
                token: "tok".into(),
                url: "https://parent.example/eve/v1/callback/tok".into(),
            },
        );
        container.set(&CONTINUATION_TOKEN_KEY, "child-token".to_string());
        container.set(&SESSION_ID_KEY, "child-session".to_string());
        set_child_session_runtime(&mut container, runtime);
        share(container)
    }

    #[tokio::test]
    async fn forwards_a_task_childs_input_request_to_the_parent_callback() {
        let runtime = Arc::new(RecordingRuntime::default());
        let ctx = context(Some("task-1"), runtime.clone());
        assert!(
            forward_task_event_to_session_callback(&ctx, &input_requested())
                .await
                .unwrap()
        );
        assert_eq!(
            runtime.forwarded.lock().as_slice(),
            [(
                "https://parent.example/eve/v1/callback/tok".to_string(),
                "child-token".to_string(),
                "child-session".to_string(),
                "input.requested"
            )]
        );
    }

    #[tokio::test]
    async fn leaves_non_task_sessions_and_other_events_on_the_local_stream() {
        let runtime = Arc::new(RecordingRuntime::default());
        let ctx = context(None, runtime.clone());
        assert!(
            !forward_task_event_to_session_callback(&ctx, &input_requested())
                .await
                .unwrap()
        );
        let ctx = context(Some("task-1"), runtime.clone());
        let other = StreamEventBody::TurnStarted(adam_protocol::TurnStartedData {
            sequence: 1,
            turn_id: "turn-1".into(),
            trace: None,
        });
        assert!(
            !forward_task_event_to_session_callback(&ctx, &other)
                .await
                .unwrap()
        );
        let empty = share(ContextContainer::new());
        assert!(
            !forward_task_event_to_session_callback(&empty, &input_requested())
                .await
                .unwrap()
        );
        assert!(runtime.forwarded.lock().is_empty());
    }
}
