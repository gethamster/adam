//! Out-of-turn terminal events (`execution/terminal-session-event.ts`,
//! `terminal-session-completion-step.ts`, `terminal-session-failure-step.ts`).
//!
//! A terminal event is emitted when no turn is running, so there is no turn event sink to route
//! it through. Instead it goes through the installed session instrumentation's handle-event path
//! (the seam turn steps bind through, eve's `bindSessionInstrumentation(...).createHandleEvent`):
//! the wrapped handler hands the event to the adapter and writes it to the session stream, the
//! runtime records the terminal transition, and is flushed. Both emitters are durable steps, as
//! in eve: the workflow body never
//! awaits store I/O itself (the executor only polls the body while it waits on durable
//! operations, so a body-level stream write that holds the store's writer permit would deadlock
//! against the executor's own journal writes).

use std::sync::Arc;

use adam_channel::adapter::call_adapter_event_handler;
use adam_channel::adapter_context::build_adapter_context;
use adam_context::keys::{AUTH_KEY, INITIATOR_AUTH_KEY, PARENT_SESSION_KEY, SESSION_KEY, Session};
use adam_context::{ContextReaderExt, SharedContext, deserialize_context, scoped, share};
use adam_harness::error::create_error_id;
use adam_harness::semantic_errors::summarize_known_error;
use adam_harness::types::HandleEventFn;
use adam_protocol::{
    FailureCode, FailureEffect, FailureEnvelope, JsonObject, JsonValue, SessionAuth,
    SessionFailedData, SessionTurn, StreamEventBody, TurnFailedData, encode_message_stream_event,
    stamp_message_stream_event,
};
use adam_runtime::runtime_context_keys::{BUNDLE_KEY, CHANNEL_KEY};
use adam_workflow::{RunWritable, StepError, WorkflowCtx};

use crate::error::SessionResult;
use crate::failure_log_reason::failure_log_reason;
use crate::session::instrumentation::{
    BindTerminalSessionEventInput, BoundTerminalSessionEvent, session_instrumentation_installer,
};
use crate::workflow_errors::{format_serialized_error, rebuild_serializable_error};

/// Emits a terminal `session.completed` outside a turn (`emitTerminalSessionCompletionStep`).
pub async fn emit_terminal_session_completion(
    ctx: &WorkflowCtx,
    serialized_context: &JsonObject,
    session_writable: &RunWritable,
) -> SessionResult<()> {
    emit_terminal_session_completion_for_turn(ctx, serialized_context, session_writable, None).await
}

/// Carries the owning session's last turn into its out-of-turn completion callback.
pub(crate) async fn emit_terminal_session_completion_for_turn(
    ctx: &WorkflowCtx,
    serialized_context: &JsonObject,
    session_writable: &RunWritable,
    turn: Option<&SessionTurn>,
) -> SessionResult<()> {
    let writable = session_writable.clone();
    ctx.step(
        "emitTerminalSessionCompletion",
        serde_json::json!({ "serializedContext": serialized_context, "turn": turn }),
        move |step, input| {
            let writable = writable.clone();
            async move {
                let writable = step.bind_writable(&writable).map_err(StepError::from)?;
                let serialized_context = read_serialized_context(&input);
                let turn: Option<SessionTurn> =
                    serde_json::from_value(input.get("turn").cloned().unwrap_or(JsonValue::Null))
                        .map_err(|error| StepError::fatal(error.to_string()))?;
                emit_terminal_session_event_for_turn(
                    &serialized_context,
                    &writable,
                    StreamEventBody::SessionCompleted,
                    None,
                    None,
                    turn.as_ref(),
                )
                .await
                .map_err(|error| {
                    if error.is_execution_ownership_lost() {
                        StepError::OwnershipLost
                    } else {
                        StepError::failed(error.to_string())
                    }
                })?;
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
    emit_terminal_session_failure_for_turn(
        ctx,
        serialized_context,
        session_writable,
        error,
        turn_id,
        None,
    )
    .await
}

pub(crate) async fn emit_terminal_session_failure_for_turn(
    ctx: &WorkflowCtx,
    serialized_context: &JsonObject,
    session_writable: &RunWritable,
    error: &JsonValue,
    turn_id: Option<&str>,
    turn: Option<&SessionTurn>,
) -> SessionResult<()> {
    let writable = session_writable.clone();
    ctx.step(
        "emitTerminalSessionFailure",
        serde_json::json!({
            "error": error,
            "serializedContext": serialized_context,
            "turnId": turn_id,
            "turn": turn,
        }),
        move |step, input| {
            let writable = writable.clone();
            async move {
                let writable = step.bind_writable(&writable).map_err(StepError::from)?;
                let serialized_context = read_serialized_context(&input);
                let error = input.get("error").cloned().unwrap_or(JsonValue::Null);
                let turn_id = input.get("turnId").and_then(JsonValue::as_str);
                let turn: Option<SessionTurn> =
                    serde_json::from_value(input.get("turn").cloned().unwrap_or(JsonValue::Null))
                        .map_err(|error| StepError::fatal(error.to_string()))?;
                emit_terminal_session_failure_event(
                    &serialized_context,
                    &writable,
                    &error,
                    turn_id,
                    turn.as_ref(),
                )
                .await
                .map_err(|error| {
                    if error.is_execution_ownership_lost() {
                        StepError::OwnershipLost
                    } else {
                        StepError::failed(error.to_string())
                    }
                })?;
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

/// The curated `session.failed` payload plus the correlation fields eve logs.
#[derive(Clone, Debug, PartialEq)]
pub struct TerminalSessionFailure {
    pub error_id: String,
    pub event: SessionFailedData,
}

/// Builds the terminal `session.failed` payload (`emitTerminalSessionFailureStep`).
///
/// Cataloged failures replace the raw identity with the curated one; the `detail` dump stays
/// attached to the private event so the session trace keeps the raw evidence while the
/// transcript shows the actionable summary.
pub fn build_terminal_session_failure(
    error: &JsonValue,
    session_id: &str,
    error_id: &str,
) -> TerminalSessionFailure {
    let mut details = format_serialized_error(error, error_id);
    if let Some(summary) = summarize_known_error(&rebuild_serializable_error(error)) {
        details.insert("message".into(), JsonValue::String(summary.message));
        details.insert("name".into(), JsonValue::String(summary.name));
        details.insert("semanticErrorId".into(), JsonValue::String(summary.id));
        if let Some(hint) = summary.hint {
            details.insert("hint".into(), JsonValue::String(hint));
        }
    }
    let code = details
        .get("name")
        .and_then(JsonValue::as_str)
        .unwrap_or(WORKFLOW_EXECUTION_FAILED)
        .to_string();
    let message = details
        .get("message")
        .and_then(JsonValue::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| error.to_string());
    TerminalSessionFailure {
        error_id: error_id.to_string(),
        event: SessionFailedData {
            code,
            details: Some(details),
            message,
            session_id: session_id.to_string(),
        },
    }
}

/// The `code` of a terminal failure whose error carries no name.
pub const WORKFLOW_EXECUTION_FAILED: &str = "WORKFLOW_EXECUTION_FAILED";

async fn emit_terminal_session_failure_event(
    serialized_context: &JsonObject,
    session_writable: &RunWritable,
    error: &JsonValue,
    turn_id: Option<&str>,
    turn: Option<&SessionTurn>,
) -> SessionResult<()> {
    let session_id = read_session_id(serialized_context);
    let error_id = create_error_id();
    let ctx = restore_context(serialized_context, Some(&error_id), "session.failed", turn).await;
    emit_failure(
        ctx,
        session_writable,
        error,
        &session_id,
        &error_id,
        turn_id,
        turn,
    )
    .await
}

async fn emit_failure(
    ctx: Option<SharedContext>,
    session_writable: &RunWritable,
    error: &JsonValue,
    session_id: &str,
    error_id: &str,
    turn_id: Option<&str>,
    turn: Option<&SessionTurn>,
) -> SessionResult<()> {
    let failure = build_terminal_session_failure(error, session_id, error_id);
    // Provider logs get correlation fields and a redacted reason: the raw error stays in the
    // private event. A session with retention 0 keeps no step events, so this line is where the
    // cause survives.
    let summary =
        summarize_known_error(&rebuild_serializable_error(error)).map(|known| known.message);
    let reason = failure_log_reason(error, summary.as_deref());
    tracing::error!(
        session_id,
        error_id = failure.error_id,
        code = failure.event.code,
        reason,
        "workflow loop threw — emitting terminal session.failed"
    );
    // Existing readers prefer turn.failed to session.failed. Supply the already-supported
    // envelope so they preserve non-retryability even before learning this new code.
    if failure.event.code == "SESSION_EFFECT_OUTCOME_UNKNOWN"
        && let Some(turn) = turn
    {
        deliver_terminal_event(
            ctx.clone(),
            session_writable,
            StreamEventBody::TurnFailed(TurnFailedData {
                code: failure.event.code.clone(),
                details: failure.event.details.clone(),
                failure: Some(FailureEnvelope::new(
                    FailureCode::SessionEffectOutcomeUnknown,
                    FailureEffect::Unknown,
                    false,
                    None,
                )),
                message: failure.event.message.clone(),
                sequence: turn.sequence,
                turn_id: turn.id.clone(),
            }),
            Some(error_id),
            session_id,
            Some(&turn.id),
        )
        .await?;
    }
    deliver_terminal_event(
        ctx,
        session_writable,
        StreamEventBody::SessionFailed(failure.event),
        Some(error_id),
        session_id,
        turn_id,
    )
    .await
}

fn read_session_id(serialized_context: &JsonObject) -> String {
    serialized_context
        .get("eve.sessionId")
        .and_then(JsonValue::as_str)
        .unwrap_or_default()
        .to_string()
}

/// Delivers one out-of-turn terminal event through the native instrumentation lifecycle
/// (`emitTerminalSessionEvent`): the session's context is restored, the event is handed to the
/// channel adapter and written to the durable stream, then the stream closes after that write
/// succeeds, through the installed session
/// instrumentation's handler (the seam turn steps bind through), and the runtime is flushed.
///
/// Best effort, as in eve: a context that no longer deserializes, a missing bundle, a throwing
/// adapter handler or instrumentation wrapper, and a failed write/close are logged, never raised.
pub async fn emit_terminal_session_event(
    serialized_context: &JsonObject,
    session_writable: &RunWritable,
    event: StreamEventBody,
    error_id: Option<&str>,
    turn_id: Option<&str>,
) {
    let _ = emit_terminal_session_event_for_turn(
        serialized_context,
        session_writable,
        event,
        error_id,
        turn_id,
        None,
    )
    .await;
}

async fn emit_terminal_session_event_for_turn(
    serialized_context: &JsonObject,
    session_writable: &RunWritable,
    event: StreamEventBody,
    error_id: Option<&str>,
    turn_id: Option<&str>,
    turn: Option<&SessionTurn>,
) -> SessionResult<()> {
    let session_id = read_session_id(serialized_context);
    let ctx = restore_context(serialized_context, error_id, event.event_type(), turn).await;
    deliver_terminal_event(ctx, session_writable, event, error_id, &session_id, turn_id).await
}

/// Restores the session's context. A context that no longer deserializes must not stop the
/// terminal event: the stream write is what clients wait on.
async fn restore_context(
    serialized_context: &JsonObject,
    error_id: Option<&str>,
    event_type: &str,
    turn: Option<&SessionTurn>,
) -> Option<SharedContext> {
    match deserialize_context(serialized_context.clone()).await {
        Err(error) => {
            tracing::error!(
                %error,
                error_id,
                session_id = read_session_id(serialized_context),
                "failed to restore context for terminal {event_type} event"
            );
            None
        }
        Ok(mut container) => {
            let current = container.get(&AUTH_KEY).cloned().flatten();
            let session = Session {
                auth: SessionAuth {
                    initiator: container
                        .get(&INITIATOR_AUTH_KEY)
                        .cloned()
                        .flatten()
                        .or_else(|| current.clone()),
                    current,
                },
                parent: container.get(&PARENT_SESSION_KEY).cloned(),
                session_id: read_session_id(serialized_context),
                turn: turn.cloned().unwrap_or_else(|| SessionTurn {
                    id: "turn_0".into(),
                    sequence: 0,
                }),
            };
            // A terminal callback has no turn provider scope. Rebuild its transient projection
            // from the owning native seeds before instrumentation or channel code runs.
            container.set_virtual_context(&SESSION_KEY, session);
            Some(share(container))
        }
    }
}

/// The terminal event's own handler (eve's inner `handleEvent`): the channel adapter first, then
/// the durable stream, then close after the terminal write succeeds. Ordinary adapter/write failures remain best effort; native execution ownership loss escapes it.
fn terminal_event_handler(
    ctx: Option<SharedContext>,
    session_writable: RunWritable,
    error_id: Option<String>,
    session_id: String,
) -> HandleEventFn {
    Arc::new(move |event, _messages| {
        let ctx = ctx.clone();
        let session_writable = session_writable.clone();
        let error_id = error_id.clone();
        let session_id = session_id.clone();
        Box::pin(async move {
            let event_type = event.event_type();
            let adapter = ctx
                .as_ref()
                .and_then(|ctx| ctx.lock().get(&CHANNEL_KEY).cloned());
            let event = match (adapter, ctx) {
                (Some(adapter), Some(ctx)) => {
                    let adapter_ctx = build_adapter_context(&adapter, ctx);
                    match call_adapter_event_handler(&adapter, &event, &adapter_ctx).await {
                        Ok(event) => event,
                        Err(failure) => {
                            // Terminal delivery has no next execution phase to admit. Preserve
                            // the terminal event even when its handler cannot complete cleanup.
                            tracing::error!(error = %failure.error, event_type, "terminal channel boundary failed");
                            failure.event
                        }
                    }
                }
                _ => event,
            };
            let stamped = stamp_message_stream_event(event, None);
            if let Err(error) = session_writable
                .write(encode_message_stream_event(&stamped))
                .await
            {
                if adam_workflow::is_execution_ownership_lost(&error) {
                    return Err(adam_harness::HarnessError::SessionStreamWrite(
                        adam_harness::session_stream_write_error::SessionStreamWriteError::from_writer(Box::new(error)),
                    ));
                }
                tracing::error!(
                    %error,
                    error_id,
                    session_id,
                    "failed to write terminal {event_type} event to durable stream"
                );
            } else if matches!(event_type, "session.failed" | "session.completed")
                && let Err(error) = session_writable.close().await
            {
                if adam_workflow::is_execution_ownership_lost(&error) {
                    return Err(adam_harness::HarnessError::SessionStreamWrite(
                        adam_harness::session_stream_write_error::SessionStreamWriteError::from_writer(Box::new(error)),
                    ));
                }
                tracing::error!(
                    error_id,
                    session_id,
                    "failed to close durable stream after terminal {event_type} event"
                );
            }
            Ok(())
        })
    })
}

/// Binds the installed session instrumentation to the restored context
/// (`bindSessionInstrumentation({ agentName: bundle.turnAgent.id, ctx, rootSessionId, sessionId })`).
fn bind_terminal_instrumentation(
    ctx: &SharedContext,
    handle_event: &HandleEventFn,
    event_type: &str,
    error_id: Option<&str>,
    session_id: &str,
    turn_id: Option<&str>,
) -> Option<BoundTerminalSessionEvent> {
    let (bundle, root_session_id) = {
        let guard = ctx.lock();
        let root_session_id = guard
            .get(&PARENT_SESSION_KEY)
            .map(|parent| parent.root_session_id.clone())
            .unwrap_or_else(|| session_id.to_string());
        (guard.get(&BUNDLE_KEY).cloned(), root_session_id)
    };
    let Some(bundle) = bundle else {
        tracing::error!(
            error_id,
            session_id,
            "failed to bind instrumentation for terminal {event_type} event: the context has no bundle"
        );
        return None;
    };
    let installer = session_instrumentation_installer()?;
    let agent_name = bundle.turn_agent().id;
    installer.bind_terminal_session_event(BindTerminalSessionEventInput {
        ctx,
        agent_name: &agent_name,
        root_session_id: &root_session_id,
        session_id,
        turn_id,
        handle_event: handle_event.clone(),
    })
}

async fn deliver_terminal_event(
    ctx: Option<SharedContext>,
    session_writable: &RunWritable,
    event: StreamEventBody,
    error_id: Option<&str>,
    session_id: &str,
    turn_id: Option<&str>,
) -> SessionResult<()> {
    let event_type = event.event_type();
    let handle_event = terminal_event_handler(
        ctx.clone(),
        session_writable.clone(),
        error_id.map(str::to_string),
        session_id.to_string(),
    );
    let bound = ctx.as_ref().and_then(|ctx| {
        bind_terminal_instrumentation(
            ctx,
            &handle_event,
            event_type,
            error_id,
            session_id,
            turn_id,
        )
    });
    let emit = bound
        .as_ref()
        .map(|bound| bound.handle_event.clone())
        .unwrap_or(handle_event);
    let result = match ctx {
        None => emit(event, None).await,
        // The handler is called inside the scope (`contextStorage.run(ctx, () => emit(event))`),
        // so a wrapper reading the ambient context on entry sees the session's.
        Some(ctx) => scoped(ctx, async move { emit(event, None).await }).await,
    };
    if let Err(error) = result {
        if adam_workflow::is_execution_ownership_lost(&error) {
            return Err(crate::SessionError::from(error));
        }
        tracing::error!(
            %error,
            error_id,
            session_id,
            "instrumentation failed to handle terminal {event_type} event"
        );
    }
    if let Some(bound) = bound {
        (bound.flush)().await;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    //! eve `execution/session/turn-step.test.ts` `describe("emitTerminalSessionFailureStep")`.
    use std::sync::Arc;

    use adam_channel::adapter::{AdapterBehavior, ChannelAdapter};
    use adam_channel::adapter_context::AdapterContext;
    use adam_definitions::BoxFuture;
    use adam_workflow::memory_store::MemoryStore;
    use parking_lot::Mutex;
    use serde_json::json;

    use super::*;

    type BoxError = Box<dyn std::error::Error + Send + Sync>;

    /// A `console.error` spy: every event's message and fields, as text.
    #[derive(Clone, Default)]
    struct CapturedLogs(Arc<Mutex<Vec<(String, Vec<(String, String)>)>>>);

    struct FieldVisitor<'a>(&'a mut String, &'a mut Vec<(String, String)>);

    impl tracing::field::Visit for FieldVisitor<'_> {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            if field.name() == "message" {
                *self.0 = format!("{value:?}");
            } else {
                self.1
                    .push((field.name().to_string(), format!("{value:?}")));
            }
        }
        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            if field.name() == "message" {
                *self.0 = value.to_string();
            } else {
                self.1.push((field.name().to_string(), value.to_string()));
            }
        }
    }

    impl tracing::Subscriber for CapturedLogs {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            let mut message = String::new();
            let mut fields = Vec::new();
            event.record(&mut FieldVisitor(&mut message, &mut fields));
            self.0.lock().push((message, fields));
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    struct Capturing {
        calls: Mutex<Vec<StreamEventBody>>,
        throws: bool,
    }

    impl AdapterBehavior for Capturing {
        fn event_types(&self) -> Vec<&'static str> {
            vec!["session.failed"]
        }
        fn on_event<'a>(
            &'a self,
            event: &'a StreamEventBody,
            _ctx: &'a AdapterContext,
        ) -> BoxFuture<'a, Result<(), BoxError>> {
            Box::pin(async move {
                if self.throws {
                    return Err("slack is down".into());
                }
                self.calls.lock().push(event.clone());
                Ok(())
            })
        }
    }

    struct Harness {
        behavior: Arc<Capturing>,
        store: Arc<MemoryStore>,
        writable: RunWritable,
    }

    fn harness(throws: bool) -> Harness {
        let store = MemoryStore::shared();
        let writable = RunWritable::new(store.clone(), "wrun_terminal".into(), None);
        Harness {
            behavior: Arc::new(Capturing {
                calls: Mutex::new(Vec::new()),
                throws,
            }),
            store,
            writable,
        }
    }

    impl Harness {
        fn restored(&self) -> Option<SharedContext> {
            let adapter = ChannelAdapter::new("thread-context", None, self.behavior.clone());
            let mut container = adam_context::ContextContainer::new();
            container.set(&CHANNEL_KEY, adapter);
            Some(share(container))
        }

        async fn run(&self, error: JsonValue, session_id: &str) -> CapturedLogs {
            let logs = CapturedLogs::default();
            let _guard = tracing::subscriber::set_default(logs.clone());
            let _ = emit_failure(
                self.restored(),
                &self.writable,
                &error,
                session_id,
                &create_error_id(),
                None,
                None,
            )
            .await;
            logs
        }

        async fn writes(&self) -> usize {
            use adam_workflow::store::WorldStore;
            self.store
                .stream_chunks(self.writable.run_id(), self.writable.name(), 0, 100)
                .await
                .map(|chunks| chunks.chunks.len())
                .unwrap_or(0)
        }

        fn failed(&self) -> SessionFailedData {
            let calls = self.behavior.calls.lock();
            assert_eq!(calls.len(), 1);
            match &calls[0] {
                StreamEventBody::SessionFailed(data) => data.clone(),
                other => panic!("unexpected event {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn invokes_the_adapters_session_failed_handler_with_a_formatted_error_payload() {
        let harness = harness(false);
        // A plain-object error shape: the workflow body normalizes raw errors before the step.
        let error = json!({
            "detail": "private attachment name: confidential.png",
            "message": "attachment staging failed for confidential.png",
            "name": "EveAttachmentError",
            "kind": "resolver-threw",
        });
        let logs = harness.run(error, "session-terminal").await;

        let data = harness.failed();
        assert_eq!(data.code, "EveAttachmentError");
        assert!(
            data.message
                .contains("attachment staging failed for confidential.png")
        );
        let error_id = data
            .details
            .as_ref()
            .and_then(|details| details.get("errorId"))
            .and_then(JsonValue::as_str)
            .expect("errorId")
            .to_string();

        let lines = logs.0.lock().clone();
        let (_, fields) = lines
            .iter()
            .find(|(message, _)| message.contains("workflow loop threw"))
            .expect("provider log");
        let mut fields = fields.clone();
        fields.sort();
        assert_eq!(
            fields,
            vec![
                ("code".to_string(), "EveAttachmentError".to_string()),
                ("error_id".to_string(), error_id),
                (
                    "reason".to_string(),
                    "EveAttachmentError: attachment staging failed for <redacted>".to_string()
                ),
                ("session_id".to_string(), "session-terminal".to_string()),
            ]
        );
        // No log line, from this step or the adapter path, carries the raw error text.
        assert!(!format!("{lines:?}").contains("confidential.png"));

        // The terminal step also writes the event to the durable stream.
        assert_eq!(harness.writes().await, 1);
    }

    #[tokio::test]
    async fn a_failed_run_logs_its_redacted_reason_with_the_error_id_and_no_prompt_content() {
        let harness = harness(false);
        // A run that fails after a tool call, with the prompt, the tool output and a credential
        // inside the raw error and its cause.
        let error = json!({
            "name": "SessionError",
            "message": "could not build the next model request after tool \"orient\" for prompt \
                        'can you create a github repo?'",
            "cause": {
                "name": "ProviderError",
                "code": "INVALID_ARGUMENT",
                "message": "function response {\"work\": [], \"projectId\": \"fb9c0844\"} rejected \
                            by https://aiplatform.googleapis.com/v1/projects/p?key=sk-live-0123456789abcdef \
                            with status 400",
            },
        });
        let logs = harness.run(error, "session-run").await;

        let error_id = harness
            .failed()
            .details
            .and_then(|details| {
                details
                    .get("errorId")
                    .and_then(JsonValue::as_str)
                    .map(str::to_string)
            })
            .expect("errorId");
        let lines = logs.0.lock().clone();
        let (_, fields) = lines
            .iter()
            .find(|(message, _)| message.contains("workflow loop threw"))
            .expect("provider log");
        let field = |name: &str| {
            fields
                .iter()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value.clone())
                .unwrap_or_default()
        };
        assert_eq!(field("error_id"), error_id);
        assert_eq!(
            field("reason"),
            "SessionError: could not build the next model request after tool <redacted> for \
             prompt <redacted>; cause: ProviderError (INVALID_ARGUMENT): function response \
             <redacted> rejected by <redacted> with status 400"
        );
        let logged = format!("{lines:?}");
        for content in [
            "github repo",
            "orient",
            "fb9c0844",
            "projectId",
            "sk-live",
            "aiplatform",
        ] {
            assert!(
                !logged.contains(content),
                "{content} reached the provider log: {logged}"
            );
        }
    }

    #[tokio::test]
    async fn replaces_cataloged_failures_with_their_semantic_summary_while_keeping_the_raw_dump() {
        let harness = harness(false);
        // `new TypeError("fetch failed", { cause: ECONNREFUSED })` after normalization.
        let error = json!({
            "name": "TypeError",
            "message": "fetch failed",
            "cause": {
                "name": "Error",
                "message": "connect ECONNREFUSED 127.0.0.1:443",
                "code": "ECONNREFUSED",
            },
        });
        harness.run(error, "session-semantic").await;

        let data = harness.failed();
        let details = data.details.expect("details");
        assert_eq!(data.code, "Network request failed");
        assert!(data.message.contains("ECONNREFUSED"), "{}", data.message);
        assert_eq!(details["semanticErrorId"], json!("network-request-failed"));
        assert!(
            details["hint"]
                .as_str()
                .is_some_and(|hint| hint.contains("Check your internet connection"))
        );
        // The raw inspection stays attached for the private session trace.
        assert!(
            details["detail"]
                .as_str()
                .is_some_and(|detail| detail.contains("fetch failed"))
        );
    }

    #[tokio::test]
    async fn does_not_throw_when_the_adapter_handler_itself_throws() {
        let harness = harness(true);
        harness
            .run(
                json!({ "name": "Error", "message": "inner" }),
                "session-broken",
            )
            .await;
        assert_eq!(harness.writes().await, 1);
    }

    #[test]
    fn an_unnamed_error_reports_the_workflow_execution_code() {
        let failure = build_terminal_session_failure(
            &json!({ "name": "Error", "message": "boom" }),
            "session-1",
            "err-1",
        );
        assert_eq!(failure.event.code, WORKFLOW_EXECUTION_FAILED);
        assert_eq!(failure.event.message, "boom");
        assert_eq!(
            failure.event.details,
            json!({
                "errorId": "err-1",
                "message": "boom",
                "detail": "{\"name\":\"Error\",\"message\":\"boom\"}",
            })
            .as_object()
            .cloned()
        );
    }
}
