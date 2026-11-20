//! The one mutable serialized-context / session-state pair owned by a session workflow
//! (`execution/session/state-cursor.ts`).
//!
//! Steps return transitions; the cursor adopts them and claims any continuation address a step
//! introduced, so every hook the session answers to is registered before the next step runs.

use adam_protocol::JsonObject;
use adam_workflow::RunWritable;

use crate::child_session_runtime::{ChildSessionRuntime, SessionStateTransition};
use crate::durable_session_store::DurableSessionState;
use crate::error::SessionResult;
use crate::session::hook_tokens::session_hook_tokens;
use crate::session_inbox::SessionInbox;

/// Owns the live `(serializedContext, sessionState)` pair of one session.
pub struct SessionStateCursor {
    inbox: SessionInbox,
    session_writable: RunWritable,
    serialized_context: JsonObject,
    session_state: DurableSessionState,
}

impl SessionStateCursor {
    pub fn new(
        inbox: SessionInbox,
        session_writable: RunWritable,
        serialized_context: JsonObject,
        session_state: DurableSessionState,
    ) -> Self {
        SessionStateCursor {
            inbox,
            session_writable,
            serialized_context,
            session_state,
        }
    }

    pub fn serialized_context(&self) -> &JsonObject {
        &self.serialized_context
    }

    pub fn session_state(&self) -> &DurableSessionState {
        &self.session_state
    }

    /// Reads the current unreported contribution without advancing its notification watermark.
    pub(crate) fn unreported_session_usage(&self) -> adam_protocol::TokenUsage {
        let session = adam_harness::types::HarnessSession {
            state: self.session_state.session_state().cloned(),
            ..Default::default()
        };
        adam_harness::turn_tag_state::take_session_usage_delta(&session).0
    }

    /// Advances only the notification watermark, without claiming hooks or adding operations.
    pub(crate) fn take_session_usage_delta(&mut self) -> adam_protocol::TokenUsage {
        let session = adam_harness::types::HarnessSession {
            state: self.session_state.session_state().cloned(),
            ..Default::default()
        };
        let (usage, reported) = adam_harness::turn_tag_state::take_session_usage_delta(&session);
        self.session_state.snapshot.session.state = reported.state;
        usage
    }

    /// Consumes the journaled terminal sandbox checkpoint without re-claiming disposed inboxes.
    pub(crate) fn apply_terminal_sandbox_checkpoint(
        &mut self,
        state: DurableSessionState,
    ) -> SessionResult<()> {
        let mut expected = self.session_state.clone();
        expected.snapshot.session.sandbox_state = None;
        if state != expected {
            return Err(crate::error::SessionError::message(
                "Terminal sandbox checkpoint changed unrelated session state.",
            ));
        }
        self.session_state = state;
        Ok(())
    }

    pub fn session_writable(&self) -> &RunWritable {
        &self.session_writable
    }

    /// The workflow run that owns this session.
    pub fn workflow_ctx(&self) -> &adam_workflow::WorkflowCtx {
        self.inbox.workflow_ctx()
    }

    /// Stamps and writes one event onto the session stream as the durable step `step_name`
    /// (eve's `emitWorkflowToolRunReportStep`, and the `subagent.completed` write inside
    /// `recordTerminalTaskViewsStep`). The workflow body never writes the stream itself: the
    /// executor only polls the body while it waits on durable operations, so a body-level write
    /// holding the store's writer permit would deadlock against the executor's journal writes.
    pub async fn emit_session_event_step(
        &self,
        step_name: &str,
        event: adam_protocol::StreamEventBody,
    ) -> SessionResult<()> {
        let writable = self.session_writable.clone();
        let delivery_ids: Option<Vec<String>> = self
            .serialized_context
            .get(adam_context::keys::TURN_DELIVERY_IDS_KEY.name())
            .cloned()
            .map(serde_json::from_value)
            .transpose()?;
        let input = serde_json::to_value(&event)?;
        self.workflow_ctx()
            .step(step_name, input, move |step, input| {
                let writable = writable.clone();
                let delivery_ids = delivery_ids.clone();
                async move {
                    let writable = step
                        .bind_writable(&writable)
                        .map_err(adam_workflow::StepError::from)?;
                    let event: adam_protocol::StreamEventBody = serde_json::from_value(input)
                        .map_err(|error| adam_workflow::StepError::fatal(error.to_string()))?;
                    let stamped =
                        adam_protocol::stamp_message_stream_event(event, delivery_ids.as_deref());
                    writable
                        .write(adam_protocol::encode_message_stream_event(&stamped))
                        .await
                        .map_err(adam_workflow::StepError::from)?;
                    Ok(adam_protocol::JsonValue::Null)
                }
            })
            .await?;
        Ok(())
    }

    /// Owns background completion durability for both raw and step-wrapped child runtimes.
    pub async fn emit_background_subagent_completed_step(
        &self,
        children: &dyn ChildSessionRuntime,
        event: adam_protocol::StreamEventBody,
    ) -> SessionResult<SessionStateTransition> {
        let operation = children.prepare_background_subagent_completed(
            self.serialized_context(),
            self.session_state(),
            self.session_writable(),
            event.clone(),
        );
        let recorded = self
            .workflow_ctx()
            .step(
                "emitSubagentCompleted",
                serde_json::to_value(event)?,
                move |_step, _input| {
                    let operation = operation.clone();
                    async move {
                        Ok(match operation().await {
                            Ok(value) => serde_json::json!({"ok": value}),
                            Err(error) => serde_json::json!({
                                "error": crate::child_session_steps::encode_error(&error)
                            }),
                        })
                    }
                },
            )
            .await?;
        // Old completed histories already published. Never reemit or backfill their hooks.
        if recorded.is_null() {
            Ok(SessionStateTransition::default())
        } else {
            crate::child_session_steps::decode_envelope(recorded)
        }
    }

    /// Applies a transition after claiming every continuation address it introduced.
    pub async fn apply(&mut self, transition: &SessionStateTransition) -> SessionResult<()> {
        let serialized_context = transition
            .serialized_context
            .clone()
            .unwrap_or_else(|| self.serialized_context.clone());
        let session_state = transition
            .session_state
            .clone()
            .unwrap_or_else(|| self.session_state.clone());
        self.inbox
            .claim_session_hooks(&session_hook_tokens(&serialized_context, &session_state))
            .await?;
        self.serialized_context = serialized_context;
        self.session_state = session_state;
        Ok(())
    }

    /// Builds the input for one turn step from the current cursor position.
    pub fn create_step_input(
        &self,
        input: Option<super::turn_step_types::TurnStepPayload>,
        abort: Option<adam_definitions::context::CancelToken>,
        steering: Option<adam_definitions::context::CancelToken>,
    ) -> super::turn_step_types::TurnStepInput {
        super::turn_step_types::TurnStepInput {
            abort,
            steering,
            input,
            serialized_context: self.serialized_context.clone(),
            session_state: self.session_state.clone(),
        }
    }
}
