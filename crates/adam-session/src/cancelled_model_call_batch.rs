//! Committing the completed model calls of a cancelled batch
//! (`execution/cancelled-model-call-batch.ts`).
//!
//! Cancellation must not throw away work that already committed inside the batch: the last
//! completed model call is the checkpoint, and the interrupted context contributes only the
//! slots that must move forward regardless (delivery ids, trace and instrumentation state).

use adam_context::SharedContext;
use adam_context::serialize_context;
use adam_harness::types::{HarnessSession, StepInput};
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
    // With no completed model call the delivered message never reached history; preserving it
    // keeps the cancelled turn's input for the turn that follows.
    let cancelled_session = match checkpoint {
        Some(_) => initial_session.clone(),
        None => {
            adam_context::scoped(
                ctx.clone(),
                crate::cancelled_turn_message::preserve_cancelled_turn_message(
                    initial_session,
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
    Ok(DurableStepResult {
        action: DurableStepAction::Cancelled,
        fields: DurableStepResultFields {
            background_task_context: None,
            background_task_state: None,
            background_tasks: None,
            serialized_context: checkpoint_context,
            session_state: create_durable_session_state(&cancelled_session),
        },
    })
}
