//! Out-of-turn terminal events (`execution/terminal-session-event.ts`,
//! `terminal-session-completion-step.ts`, `terminal-session-failure-step.ts`).
//!
//! A terminal event is emitted when no turn is running, so there is no event sink to route it
//! through: it is written straight to the session stream after the adapter's handler has had a
//! chance to transform it. Both emitters are durable steps, as in eve: the workflow body never
//! awaits store I/O itself (the executor only polls the body while it waits on durable
//! operations, so a body-level stream write that holds the store's writer permit would deadlock
//! against the executor's own journal writes).

use adam_channel::adapter::ChannelAdapter;
use adam_channel::adapter::call_adapter_event_handler;
use adam_channel::adapter_context::build_adapter_context;
use adam_context::{ContextReaderExt, SharedContext, deserialize_context, share};
use adam_harness::error::create_error_id;
use adam_harness::semantic_errors::summarize_known_error;
use adam_protocol::{
    JsonObject, JsonValue, SessionFailedData, StreamEventBody, encode_message_stream_event,
    stamp_message_stream_event,
};
use adam_runtime::runtime_context_keys::CHANNEL_KEY;
use adam_workflow::{RunWritable, StepError, WorkflowCtx};

use crate::error::SessionResult;
use crate::workflow_errors::{format_serialized_error, rebuild_serializable_error};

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
) -> SessionResult<()> {
    // eve passes `turnId` only to the instrumentation lifecycle, never into the event.
    let _ = turn_id;
    let session_id = read_session_id(serialized_context);
    let error_id = create_error_id();
    let restored = restore_adapter(serialized_context, Some(&error_id), "session.failed").await;
    emit_failure(restored, session_writable, error, &session_id, &error_id).await;
    Ok(())
}

async fn emit_failure(
    restored: Option<(ChannelAdapter, SharedContext)>,
    session_writable: &RunWritable,
    error: &JsonValue,
    session_id: &str,
    error_id: &str,
) {
    let failure = build_terminal_session_failure(error, session_id, error_id);
    // Only correlation fields reach provider logs: the raw error stays in the private event.
    tracing::error!(
        session_id,
        error_id = failure.error_id,
        code = failure.event.code,
        "workflow loop threw — emitting terminal session.failed"
    );
    deliver_terminal_event(
        restored,
        session_writable,
        StreamEventBody::SessionFailed(failure.event),
        Some(error_id),
        session_id,
    )
    .await;
}

fn read_session_id(serialized_context: &JsonObject) -> String {
    serialized_context
        .get("eve.sessionId")
        .and_then(JsonValue::as_str)
        .unwrap_or_default()
        .to_string()
}

async fn emit_terminal_session_event(
    serialized_context: &JsonObject,
    session_writable: &RunWritable,
    event: StreamEventBody,
) -> SessionResult<()> {
    let session_id = read_session_id(serialized_context);
    let restored = restore_adapter(serialized_context, None, event.event_type()).await;
    deliver_terminal_event(restored, session_writable, event, None, &session_id).await;
    Ok(())
}

/// Restores the channel adapter a terminal event is handed to. A context that no longer
/// deserializes must not stop the terminal event: the stream write is what clients wait on.
async fn restore_adapter(
    serialized_context: &JsonObject,
    error_id: Option<&str>,
    event_type: &str,
) -> Option<(ChannelAdapter, SharedContext)> {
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
        Ok(container) => {
            let adapter = container.get(&CHANNEL_KEY).cloned()?;
            Some((adapter, share(container)))
        }
    }
}

/// Hands one terminal event to the adapter, then writes it to the durable stream. Best effort,
/// as in eve: neither a throwing adapter handler nor a failed write escapes the step.
async fn deliver_terminal_event(
    restored: Option<(ChannelAdapter, SharedContext)>,
    session_writable: &RunWritable,
    event: StreamEventBody,
    error_id: Option<&str>,
    session_id: &str,
) {
    let event_type = event.event_type();
    let event = match restored {
        None => event,
        Some((adapter, ctx)) => {
            let adapter_ctx = build_adapter_context(&adapter, ctx);
            call_adapter_event_handler(&adapter, &event, &adapter_ctx).await
        }
    };
    let stamped = stamp_message_stream_event(event, None);
    if let Err(error) = session_writable
        .write(encode_message_stream_event(&stamped))
        .await
    {
        tracing::error!(
            %error,
            error_id,
            session_id,
            "failed to write terminal {event_type} event to durable stream"
        );
    }
}

#[cfg(test)]
mod tests {
    //! eve `execution/session/turn-step.test.ts` `describe("emitTerminalSessionFailureStep")`.
    use std::sync::Arc;

    use adam_channel::adapter::AdapterBehavior;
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
        fn restored(&self) -> Option<(ChannelAdapter, SharedContext)> {
            let adapter = ChannelAdapter::new("thread-context", None, self.behavior.clone());
            Some((adapter, share(adam_context::ContextContainer::new())))
        }

        async fn run(&self, error: JsonValue, session_id: &str) -> CapturedLogs {
            let logs = CapturedLogs::default();
            let _guard = tracing::subscriber::set_default(logs.clone());
            emit_failure(
                self.restored(),
                &self.writable,
                &error,
                session_id,
                &create_error_id(),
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
                ("session_id".to_string(), "session-terminal".to_string()),
            ]
        );
        // No log line, from this step or the adapter path, carries the raw error text.
        assert!(!format!("{lines:?}").contains("confidential.png"));

        // The terminal step also writes the event to the durable stream.
        assert_eq!(harness.writes().await, 1);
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
