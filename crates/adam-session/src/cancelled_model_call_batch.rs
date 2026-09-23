//! Committing the completed model calls of a cancelled batch
//! (`execution/cancelled-model-call-batch.ts`).
//!
//! Cancellation must not throw away work that already committed inside the batch: the last
//! completed model call is the checkpoint, and the interrupted context contributes only the
//! slots that must move forward regardless (delivery ids, trace and instrumentation state).

use adam_context::SharedContext;
use adam_context::serialize_context;
use adam_harness::types::{HarnessSession, StepInput, StepResult};
use adam_protocol::JsonObject;

use crate::durable_session_store::create_durable_session_state;
use crate::error::SessionResult;
use crate::session::turn_step_types::{
    DurableStepAction, DurableStepResult, DurableStepResultFields,
};

/// Context slots that always carry forward from the interrupted batch.
const CARRIED_FORWARD_SLOTS: [&str; 5] = [
    "eve.turnDeliveryIds",
    "eve.agentTraceState",
    "eve.instrumentationState",
    "eve.sessionDynamicModelReference",
    "eve.activityRootTurnId",
];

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
    for slot in CARRIED_FORWARD_SLOTS {
        match interrupted_context.get(slot) {
            Some(value) => {
                checkpoint_context.insert(slot.to_string(), value.clone());
            }
            None => {
                checkpoint_context.remove(slot);
            }
        }
    }
    let (background_task_context, background_task_state, background_tasks) =
        match (background_task_session, background_tasks) {
            (Some(_), Some(tasks)) => (
                Some(checkpoint_context.clone()),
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
            serialized_context: checkpoint_context,
            session_state: create_durable_session_state(&cancelled_session),
        },
    })
}
