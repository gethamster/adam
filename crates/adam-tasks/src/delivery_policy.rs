//! `tasks/delivery-policy.ts`.

pub use adam_protocol::TaskDeliveryPolicy;

use crate::delivery_context::{
    TASK_DELIVERY_AUTO_INSTRUCTION, TASK_DELIVERY_INITIATING_INSTRUCTION,
    TASK_DELIVERY_SETTLED_INSTRUCTION,
};
use crate::empty_delivery::CONDITIONAL_DELIVERY_INSTRUCTION;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeliveryPolicy {
    pub allows_empty_delivery: bool,
    pub instruction: Option<&'static str>,
}

/// Task-reporting phase for the active root turn (`TurnTaskDeliveryKey`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TaskDeliveryPhase {
    None,
    Initiating,
    Pending,
    Settled,
}

#[derive(Clone, Copy, Debug)]
pub struct ResolveDeliveryPolicyInput {
    pub has_output_schema: bool,
    pub is_child: bool,
    pub is_first_turn: bool,
    pub has_schedule_provenance: bool,
    /// The session's resolved task-delivery policy (`TaskDeliveryPolicyKey`).
    pub task_delivery_policy: Option<TaskDeliveryPolicy>,
    pub task_delivery_phase: Option<TaskDeliveryPhase>,
}

const AUTO: DeliveryPolicy = DeliveryPolicy {
    allows_empty_delivery: true,
    instruction: Some(TASK_DELIVERY_AUTO_INSTRUCTION),
};
const CONDITIONAL: DeliveryPolicy = DeliveryPolicy {
    allows_empty_delivery: true,
    instruction: Some(CONDITIONAL_DELIVERY_INSTRUCTION),
};
const INITIATING: DeliveryPolicy = DeliveryPolicy {
    allows_empty_delivery: false,
    instruction: Some(TASK_DELIVERY_INITIATING_INSTRUCTION),
};
const NORMAL: DeliveryPolicy = DeliveryPolicy {
    allows_empty_delivery: false,
    instruction: None,
};
const PENDING: DeliveryPolicy = DeliveryPolicy {
    allows_empty_delivery: true,
    instruction: None,
};
const SETTLED: DeliveryPolicy = DeliveryPolicy {
    allows_empty_delivery: false,
    instruction: Some(TASK_DELIVERY_SETTLED_INSTRUCTION),
};

/// Resolves one policy for both model prompting and empty-response recovery.
pub fn resolve_delivery_policy(input: ResolveDeliveryPolicyInput) -> DeliveryPolicy {
    // These runs have an explicit output consumer, so silence would violate the call contract.
    if input.has_output_schema || input.is_child {
        return NORMAL;
    }
    if input.task_delivery_policy == Some(TaskDeliveryPolicy::Auto)
        && matches!(
            input.task_delivery_phase,
            Some(TaskDeliveryPhase::Pending | TaskDeliveryPhase::Settled)
        )
    {
        return AUTO;
    }
    if input.task_delivery_phase == Some(TaskDeliveryPhase::Pending) {
        return PENDING;
    }
    // Delivered terminal results must not disappear silently.
    if input.task_delivery_phase == Some(TaskDeliveryPhase::Settled) {
        return SETTLED;
    }
    // Nobody prompted a schedule-created first turn, so starting work needs no acknowledgement.
    if input.is_first_turn && input.has_schedule_provenance {
        return CONDITIONAL;
    }
    // User-prompted background work acknowledges acceptance without waiting for results.
    if input.task_delivery_phase == Some(TaskDeliveryPhase::Initiating) {
        return INITIATING;
    }
    // Ordinary turns retain the agent's normal response contract.
    NORMAL
}
