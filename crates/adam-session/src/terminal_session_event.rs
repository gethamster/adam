//! Out-of-turn terminal events (`execution/terminal-session-event.ts`,
//! `terminal-session-completion-step.ts`, `terminal-session-failure-step.ts`).
//!
//! A terminal event is emitted when no turn is running, so there is no event sink to route it
//! through: it is written straight to the session stream after the adapter's handler has had a
//! chance to transform it. Both emitters are durable steps, as in eve: the workflow body never
//! awaits store I/O itself (the executor only polls the body while it waits on durable
//! operations, so a body-level stream write that holds the store's writer permit would deadlock
//! against the executor's own journal writes).

use adam_channel::adapter::call_adapter_event_handler;
use adam_channel::adapter_context::build_adapter_context;
use adam_context::{ContextReaderExt, deserialize_context, share};
use adam_protocol::{
    JsonObject, JsonValue, SessionFailedData, StreamEventBody, encode_message_stream_event,
    stamp_message_stream_event,
};
use adam_runtime::runtime_context_keys::CHANNEL_KEY;
use adam_workflow::{RunWritable, StepError, WorkflowCtx};

use crate::error::SessionResult;
use crate::workflow_errors::serializable_error_message;

/// Emits a terminal `session.completed` outside a turn (`emitTerminalSessionCompletionStep`).
pub async fn emit_terminal_session_completion(
    ctx: &WorkflowCtx,
    serialized_context: &JsonObject,
    session_writable: &RunWritable,
) -> SessionResult<()> {
    let writable = session_writable.clone();
    ctx.step(
        "emitTerminalSessionCompletion",
        serde_json::json!({ "serializedContext": serialized_context }),
        move |_step, input| {
            let writable = writable.clone();
            async move {
                let serialized_context = read_serialized_context(&input);
                emit_terminal_session_event(
                    &serialized_context,
                    &writable,
                    StreamEventBody::SessionCompleted,
                )
                .await
                .map_err(|error| StepError::failed(error.to_string()))?;
                Ok(JsonValue::Null)
            }
        },
    )
    .await?;
    Ok(())
}

/// Emits a terminal `session.failed` outside a turn (`emitTerminalSessionFailureStep`).
pub async fn emit_terminal_session_failure(
    ctx: &WorkflowCtx,
    serialized_context: &JsonObject,
    session_writable: &RunWritable,
    error: &JsonValue,
    turn_id: Option<&str>,
) -> SessionResult<()> {
    let writable = session_writable.clone();
    ctx.step(
        "emitTerminalSessionFailure",
        serde_json::json!({
            "error": error,
            "serializedContext": serialized_context,
            "turnId": turn_id,
        }),
        move |_step, input| {
            let writable = writable.clone();
            async move {
                let serialized_context = read_serialized_context(&input);
                let error = input.get("error").cloned().unwrap_or(JsonValue::Null);
                let turn_id = input.get("turnId").and_then(JsonValue::as_str);
                emit_terminal_session_failure_event(
                    &serialized_context,
                    &writable,
                    &error,
                    turn_id,
                )
                .await
                .map_err(|error| StepError::failed(error.to_string()))?;
                Ok(JsonValue::Null)
            }
        },
    )
    .await?;
    Ok(())
}

fn read_serialized_context(input: &JsonValue) -> JsonObject {
    input
        .get("serializedContext")
        .and_then(JsonValue::as_object)
        .cloned()
        .unwrap_or_default()
}

async fn emit_terminal_session_failure_event(
    serialized_context: &JsonObject,
    session_writable: &RunWritable,
    error: &JsonValue,
    turn_id: Option<&str>,
) -> SessionResult<()> {
    let session_id = serialized_context
        .get("eve.sessionId")
        .and_then(JsonValue::as_str)
        .unwrap_or_default()
        .to_string();
    let mut details = JsonObject::new();
    if let Some(turn_id) = turn_id {
        details.insert("turnId".into(), JsonValue::String(turn_id.to_string()));
    }
    if let JsonValue::Object(fields) = error {
        for (key, value) in fields {
            details.insert(key.clone(), value.clone());
        }
    }
    tracing::error!(
        session_id,
        %error,
        "workflow loop threw — emitting terminal session.failed"
    );
    emit_terminal_session_event(
        serialized_context,
        session_writable,
        StreamEventBody::SessionFailed(SessionFailedData {
            code: "AGENT_RUN_FAILED".into(),
            details: (!details.is_empty()).then_some(details),
            message: serializable_error_message(error),
            session_id,
        }),
    )
    .await
}

async fn emit_terminal_session_event(
    serialized_context: &JsonObject,
    session_writable: &RunWritable,
    event: StreamEventBody,
) -> SessionResult<()> {
    // A context that no longer deserializes must not stop the terminal event: the stream write is
    // what clients wait on.
    let event = match deserialize_context(serialized_context.clone()).await {
        Err(error) => {
            tracing::error!(%error, "failed to restore context for a terminal event");
            event
        }
        Ok(container) => {
            let adapter = container.get(&CHANNEL_KEY).cloned();
            match adapter {
                None => event,
                Some(adapter) => {
                    let ctx = share(container);
                    let adapter_ctx = build_adapter_context(&adapter, ctx);
                    call_adapter_event_handler(&adapter, &event, &adapter_ctx).await
                }
            }
        }
    };
    let stamped = stamp_message_stream_event(event, None);
    session_writable
        .write(encode_message_stream_event(&stamped))
        .await?;
    Ok(())
}
