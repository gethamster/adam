//! Committing the completed model calls of a cancelled batch
//! (`execution/cancelled-model-call-batch.ts`).
//!
//! Cancellation must not throw away work that already committed inside the batch: the last
//! completed model call is the checkpoint, and the interrupted context contributes only the
//! slots that must move forward regardless (delivery ids, trace and instrumentation state).

use adam_context::SharedContext;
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
    // With no completed model call the delivered message never reached history; preserving it
    // keeps the cancelled turn's input for the turn that follows.
    let cancelled_session = match checkpoint {
        Some(_) => checkpoint_session,
        None => {
            adam_context::scoped(
                ctx.clone(),
                crate::cancelled_turn_message::preserve_cancelled_turn_message(
                    &checkpoint_session,
                    step_input,
                ),
            )
            .await?
        }
    };
    let mut checkpoint_context = match checkpoint {
        Some(checkpoint) => checkpoint.serialized_context.clone(),
        None => before_batch_context.clone(),
    };
    match interrupted_context.get(TURN_DELIVERY_IDS_SLOT) {
        Some(value) => {
            checkpoint_context.insert(TURN_DELIVERY_IDS_SLOT.to_string(), value.clone());
        }
        None => {
            checkpoint_context.remove(TURN_DELIVERY_IDS_SLOT);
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
}
