//! Committing the completed model calls of a cancelled batch
//! (`execution/cancelled-model-call-batch.ts`).
//!
//! Cancellation must not throw away work that already committed inside the batch: the last
//! completed model call is the checkpoint, and the interrupted context contributes only the
//! slots that must move forward regardless (current caller, delivery ids, trace and instrumentation).

use adam_context::SharedContext;
use adam_context::keys::AUTH_KEY;
use adam_context::serialize_context;
use adam_context::serialized_dynamic_model_selection::preserve_serialized_session_dynamic_model_selection;
use adam_harness::types::{HarnessSession, StepInput, StepResult};
use adam_protocol::JsonObject;
use adam_protocol::serialized_observability_state::{
    SERIALIZED_AGENT_TRACE_STATE_KEY, preserve_serialized_background_task_observability_state,
    preserve_serialized_instrumentation_state,
};

use crate::durable_session_store::create_durable_session_state;
use crate::error::SessionResult;
use crate::session::turn_step_types::{
    DurableStepAction, DurableStepResult, DurableStepResultFields,
};

/// The delivery ids of the interrupted turn (`TurnDeliveryIdsKey`), which always move forward.
const TURN_DELIVERY_IDS_SLOT: &str = "eve.turnDeliveryIds";

/// Keeps only framework trace state from an interrupted step's context changes
/// (`preserveSerializedAgentTraceState`; the instrumentation runtime owns the same helper, which
/// this crate cannot reach).
fn preserve_serialized_agent_trace_state(
    original: &JsonObject,
    interrupted: &JsonObject,
) -> JsonObject {
    let mut next = original.clone();
    if let Some(trace_state) = interrupted.get(SERIALIZED_AGENT_TRACE_STATE_KEY) {
        next.insert(
            SERIALIZED_AGENT_TRACE_STATE_KEY.to_string(),
            trace_state.clone(),
        );
    }
    next
}

/// The last model call that completed inside a cancelled batch.
#[derive(Clone, Debug)]
pub struct CompletedModelCallCheckpoint {
    /// The completed call's result: its session is what the cancelled batch commits.
    pub result: StepResult,
    pub serialized_context: JsonObject,
}

/// Builds the successful step result that commits a cancelled batch's completed model calls.
pub async fn create_cancelled_model_call_batch_result(
    before_batch_context: &JsonObject,
    checkpoint: Option<&CompletedModelCallCheckpoint>,
    ctx: &SharedContext,
    initial_session: &HarnessSession,
    step_input: Option<&StepInput>,
) -> SessionResult<DurableStepResult> {
    let interrupted_context = serialize_context(&ctx.lock())?;
    // `readRetainedBackgroundToolResult`: a task successfully delegated inside the cancelled
    // batch is already running, so the epilogue keeps it tracked in durable state rather than
    // orphaning it. The retained projection wins over the last completed call's own.
    let retained = crate::tasks::parent::tool_execution::read_retained_background_tool_result(ctx);
    let (background_task_session, background_tasks) = match retained {
        Some((session, tasks)) => (Some(session), Some(tasks)),
        None => (
            checkpoint.and_then(|checkpoint| checkpoint.result.background_task_session.clone()),
            checkpoint.and_then(|checkpoint| checkpoint.result.background_tasks.clone()),
        ),
    };
    let checkpoint_session = background_task_session
        .clone()
        .or_else(|| checkpoint.map(|checkpoint| checkpoint.result.session.clone()))
        .unwrap_or_else(|| initial_session.clone());
    // The framework can already have consumed approval answers and started effects before a
    // model checkpoint exists. Its explicit projection excludes speculative provider output.
    let cancelled_session = match checkpoint {
        Some(_) => {
            adam_harness::applied_session::merge_uncheckpointed_usage(ctx, &checkpoint_session)
        }
        None => {
            let applied = adam_harness::applied_session::read(ctx);
            let (mut session, preserved) = match applied {
                Some((session, input)) => {
                    let (session, queued) =
                        adam_harness::pending_input_batches::take_deferred_message(&session);
                    (session, queued.or(input))
                }
                None => (checkpoint_session, step_input.cloned()),
            };
            // A retained background executor owns only these two state slots. Preserve its
            // committed handles/task registry without restoring stale approvals or history.
            if let Some(retained) = &background_task_session {
                for key in [
                    adam_harness::handles::store::AGENT_HANDLES_STATE_KEY,
                    adam_tasks::workflow_tool_runs::WORKFLOW_TOOL_RUNS_STATE_KEY,
                ] {
                    if retained.state_value(key) != initial_session.state_value(key) {
                        session = match retained.state_value(key) {
                            Some(value) => session.with_state_entry(key, value.clone()),
                            None => session.without_state_entry(key),
                        };
                    }
                }
            }
            adam_context::scoped(
                ctx.clone(),
                crate::cancelled_turn_message::preserve_cancelled_turn_message(
                    &session,
                    preserved.as_ref(),
                ),
            )
            .await?
        }
    };
    let mut checkpoint_context = match checkpoint {
        Some(checkpoint) => checkpoint.serialized_context.clone(),
        None => before_batch_context.clone(),
    };
    // A rollback must not reinstate an earlier caller or discard explicit anonymous auth.
    // Initiator and turn ownership remain part of the checkpoint, not this live projection.
    for slot in [AUTH_KEY.name(), TURN_DELIVERY_IDS_SLOT] {
        match interrupted_context.get(slot) {
            Some(value) => {
                checkpoint_context.insert(slot.to_string(), value.clone());
            }
            None => {
                checkpoint_context.remove(slot);
            }
        }
    }
    let serialized_context = preserve_serialized_instrumentation_state(
        &preserve_serialized_agent_trace_state(
            &preserve_serialized_session_dynamic_model_selection(
                &checkpoint_context,
                &interrupted_context,
            ),
            &interrupted_context,
        ),
        &interrupted_context,
    );
    let (background_task_context, background_task_state, background_tasks) =
        match (background_task_session, background_tasks) {
            (Some(_), Some(tasks)) => (
                Some(preserve_serialized_background_task_observability_state(
                    before_batch_context,
                    &interrupted_context,
                    tasks.iter().map(|task| task.task_id.as_str()),
                )),
                Some(create_durable_session_state(&cancelled_session)),
                Some(tasks),
            ),
            _ => (None, None, None),
        };
    Ok(DurableStepResult {
        action: DurableStepAction::Cancelled,
        fields: DurableStepResultFields {
            workflow_agents: Default::default(),
            background_task_context,
            background_task_state,
            background_tasks,
            serialized_context,
            session_state: create_durable_session_state(&cancelled_session),
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_context::ContextReaderExt;
    use adam_context::keys::{INITIATOR_AUTH_KEY, SESSION_ID_KEY};
    use adam_protocol::SessionAuthContext;
    use serde_json::json;

    fn object(value: serde_json::Value) -> JsonObject {
        value.as_object().cloned().expect("object")
    }

    /// The interrupted batch's trace and instrumentation state move forward onto the committed
    /// checkpoint under their real slot names (`eve.harness.agentTrace`,
    /// `eve.harness.instrumentationState`), like eve's `preserveSerializedAgentTraceState` and
    /// `preserveSerializedInstrumentationState`.
    #[tokio::test]
    async fn a_cancelled_batch_carries_the_interrupted_trace_and_instrumentation_state() {
        // The live context holds the slots under their typed keys (adam-tracing's and
        // adam-instrumentation's codecs in production; plain JSON stand-ins here).
        adam_context::context_key!(static TRACE: serde_json::Value = "eve.harness.agentTrace");
        adam_context::context_key!(
            static INSTRUMENTATION: serde_json::Value = "eve.harness.instrumentationState"
        );
        let mut interrupted = adam_context::ContextContainer::new();
        interrupted.set(&TRACE, json!({ "marker": "interrupted" }));
        interrupted.set(&INSTRUMENTATION, json!({ "marker": "interrupted" }));
        let ctx = adam_context::share(interrupted);
        let checkpoint = CompletedModelCallCheckpoint {
            result: adam_harness::types::StepResult::park(HarnessSession::default()),
            serialized_context: object(json!({
                "eve.harness.agentTrace": { "marker": "checkpoint" },
                "eve.harness.instrumentationState": { "marker": "checkpoint" },
                "eve.sessionId": "checkpoint-session",
            })),
        };
        let result = create_cancelled_model_call_batch_result(
            &JsonObject::new(),
            Some(&checkpoint),
            &ctx,
            &HarnessSession::default(),
            None,
        )
        .await
        .expect("cancelled result");
        let context = &result.fields.serialized_context;
        assert_eq!(
            context.get("eve.harness.agentTrace"),
            Some(&json!({ "marker": "interrupted" }))
        );
        assert_eq!(
            context.get("eve.harness.instrumentationState"),
            Some(&json!({ "marker": "interrupted" }))
        );
        assert_eq!(
            context.get("eve.sessionId"),
            Some(&json!("checkpoint-session"))
        );
    }

    #[tokio::test]
    async fn cancelled_checkpoints_preserve_current_caller_presence_and_anonymous_auth() {
        let old: SessionAuthContext = serde_json::from_value(json!({
            "attributes": {}, "authenticator": "test", "issuer": "test",
            "principalId": "old", "principalType": "user", "subject": "old"
        }))
        .unwrap();
        let current: SessionAuthContext = serde_json::from_value(json!({
            "attributes": {"fresh": "yes"}, "authenticator": "test", "issuer": "test",
            "principalId": "current", "principalType": "user", "subject": "current"
        }))
        .unwrap();
        let old_context = object(json!({
            "eve.auth": old, "eve.initiatorAuth": old, "eve.sessionId": "session",
            "eve.turnDeliveryIds": ["old-delivery"]
        }));
        for completed in [false, true] {
            // None is absent; Some(None) is an explicit anonymous identity.
            for auth in [None, Some(None), Some(Some(current.clone()))] {
                let mut interrupted = adam_context::ContextContainer::new();
                if let Some(auth) = &auth {
                    interrupted.set(&AUTH_KEY, auth.clone());
                }
                // A changed initiator must not be copied from an interrupted callback.
                interrupted.set(&INITIATOR_AUTH_KEY, Some(current.clone()));
                interrupted.set(&SESSION_ID_KEY, "interrupted-session".into());
                let ctx = adam_context::share(interrupted);
                let checkpoint = completed.then(|| CompletedModelCallCheckpoint {
                    result: StepResult::park(HarnessSession::default()),
                    serialized_context: old_context.clone(),
                });
                let result = create_cancelled_model_call_batch_result(
                    &old_context,
                    checkpoint.as_ref(),
                    &ctx,
                    &HarnessSession::default(),
                    None,
                )
                .await
                .unwrap();
                let durable: DurableStepResult =
                    serde_json::from_value(serde_json::to_value(result).unwrap()).unwrap();
                let restored = adam_context::deserialize_context(durable.fields.serialized_context)
                    .await
                    .unwrap();
                assert_eq!(restored.get(&AUTH_KEY), auth.as_ref());
                assert_eq!(restored.get(&INITIATOR_AUTH_KEY), Some(&Some(old.clone())));
                assert_eq!(
                    restored.get(&SESSION_ID_KEY).map(String::as_str),
                    Some("session")
                );
                assert!(!restored.has(&adam_context::keys::TURN_DELIVERY_IDS_KEY));
            }
        }
    }
}
