//! The durable step contract between the session workflow body and its turn step
//! (`execution/session/turn-step-types.ts`).

use std::collections::BTreeMap;

use adam_definitions::context::CancelToken;
use adam_harness::types::{SettledTurn, StartedBackgroundTask};
use adam_protocol::{DeliverHookPayload, JsonObject, JsonValue, RuntimeActionResult, TokenUsage};
use serde::{Deserialize, Serialize};

use crate::durable_session_store::DurableSessionState;
use crate::session::pending_turn_state::PendingTurnState;

/// Trusted runtime-action results collected by the session owner.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeActionResultStepInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accepted_at_ms_by_call_id: Option<BTreeMap<String, i64>>,
    pub results: Vec<RuntimeActionResult>,
}

/// A control payload that runs one maintenance pass instead of a model turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TurnStepControl {
    Clear,
    Compact,
}

/// Everything one turn step may consume. A step can carry a delivery and a set of runtime
/// results together: steering accepted while a blocking action was in flight is appended ahead
/// of that action's result in the same step.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnStepPayload {
    #[doc(hidden)]
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub delivery_origins: Vec<super::delivery_state::DeliveryOrigin>,
    /// Private evidence supplied by the native session inbox, not the delivery payload.
    #[doc(hidden)]
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub receipt_evidence: Vec<super::delivery_receipts::DeliveryReceiptEvidence>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control: Option<TurnStepControl>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<DeliverHookPayload>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_results: Option<RuntimeActionResultStepInput>,
    /// An earlier build chose `delivery` for this turn although another person speaks in it.
    /// Never stored: a recorded step only continues with exactly the input it was recorded with.
    #[doc(hidden)]
    #[serde(skip)]
    pub recorded_together: bool,
}

impl TurnStepPayload {
    pub fn delivery(delivery: DeliverHookPayload) -> Self {
        TurnStepPayload {
            delivery: Some(delivery),
            ..Default::default()
        }
    }
    pub fn control(control: TurnStepControl) -> Self {
        TurnStepPayload {
            control: Some(control),
            ..Default::default()
        }
    }
}

/// Input for one atomic, session-owner-executed turn step.
///
/// The abort and steering signals are process-local (they never cross the durable boundary);
/// everything else is serializable and is what the step body actually replays on.
#[derive(Clone)]
pub struct TurnStepInput {
    pub abort: Option<CancelToken>,
    pub steering: Option<CancelToken>,
    pub input: Option<TurnStepPayload>,
    pub serialized_context: JsonObject,
    pub session_state: DurableSessionState,
}

/// Serializable half of [`TurnStepInput`], journaled as the step's input.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnStepJournalInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<TurnStepPayload>,
    pub serialized_context: JsonObject,
    pub session_state: DurableSessionState,
}

impl From<&TurnStepInput> for TurnStepJournalInput {
    fn from(input: &TurnStepInput) -> Self {
        TurnStepJournalInput {
            input: input.input.clone(),
            serialized_context: input.serialized_context.clone(),
            session_state: input.session_state.clone(),
        }
    }
}

/// Fields every durable step result carries.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DurableStepResultFields {
    /// Callable agent metadata resolved from this step's live context
    /// (`resolveWorkflowAgentMetadata`, which eve calls from `coordination-dispatch-shared.ts`
    /// with the same context). The owner dispatches this step's coordination batch after the
    /// step returned, so the snapshot rides out with the result.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub workflow_agents: BTreeMap<String, adam_definitions::tool::WorkflowAgentMetadata>,
    /// Pre-step context plus the observability state owned by committed background tasks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background_task_context: Option<JsonObject>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background_task_state: Option<DurableSessionState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background_tasks: Option<Vec<StartedBackgroundTask>>,
    pub serialized_context: JsonObject,
    pub session_state: DurableSessionState,
}

/// The action half of a durable step result.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "lowercase")]
pub enum DurableStepAction {
    Continue,
    Done {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        output: Option<JsonValue>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        is_error: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        usage: Option<TokenUsage>,
        #[serde(
            rename = "usageDelta",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        usage_delta: Option<TokenUsage>,
    },
    Cancelled,
    Steered,
    /// A newly opened question keeps its actual turn owner while awaiting human input.
    /// These selectors must be revalidated against native publication cuts by the owner.
    HeldQuestion {
        turn_id: String,
        request_ids: Vec<String>,
        owners: Vec<String>,
    },
    /// A live approval waits inside its native owning turn; selectors do not grant consent.
    HeldApproval {
        turn_id: String,
        request_ids: Vec<String>,
        owners: Vec<String>,
    },
    /// Current sign-in attempts retain their original native turn and publication cuts.
    HeldAuthorization {
        turn_id: String,
        attempt_ids: Vec<String>,
        owners: Vec<String>,
    },
    Park {
        #[serde(flatten)]
        pending: PendingTurnState,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        settled: Option<SettledTurn>,
    },
}

/// Result returned by a session-mutating turn step.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DurableStepResult {
    #[serde(flatten)]
    pub action: DurableStepAction,
    #[serde(flatten)]
    pub fields: DurableStepResultFields,
}

impl DurableStepResult {
    pub fn is_park(&self) -> bool {
        matches!(self.action, DurableStepAction::Park { .. })
    }
    pub fn settled(&self) -> Option<&SettledTurn> {
        match &self.action {
            DurableStepAction::Park { settled, .. } => settled.as_ref(),
            _ => None,
        }
    }
    pub fn pending_coordination_call_ids(&self) -> Option<&Vec<String>> {
        match &self.action {
            DurableStepAction::Park { pending, .. } => {
                pending.pending_coordination_call_ids.as_ref()
            }
            _ => None,
        }
    }
    pub fn has_background_tasks(&self) -> bool {
        self.fields
            .background_tasks
            .as_ref()
            .is_some_and(|tasks| !tasks.is_empty())
    }
}

/// The only two ways a locally executed conversational turn can settle.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum TurnOutcome {
    Done {
        output: JsonValue,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        is_error: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        usage: Option<TokenUsage>,
        #[serde(
            rename = "usageDelta",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        usage_delta: Option<TokenUsage>,
    },
    Park {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        authorization_attempt_ids: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cancelled: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        settled: Option<SettledTurn>,
    },
}

impl TurnOutcome {
    pub fn is_cancelled(&self) -> bool {
        matches!(
            self,
            TurnOutcome::Park {
                cancelled: Some(true),
                ..
            }
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn durable_step_results_serialize_with_a_flat_action_discriminator() {
        let result = DurableStepResult {
            action: DurableStepAction::Park {
                pending: PendingTurnState {
                    has_pending_authorization: true,
                    ..Default::default()
                },
                settled: None,
            },
            fields: DurableStepResultFields {
                workflow_agents: Default::default(),
                background_task_context: None,
                background_task_state: None,
                background_tasks: None,
                serialized_context: JsonObject::new(),
                session_state: crate::durable_session_store::create_durable_session_state(
                    &adam_harness::types::HarnessSession::default(),
                ),
            },
        };
        let value = serde_json::to_value(&result).unwrap();
        assert_eq!(value.get("action").unwrap(), "park");
        assert_eq!(value.get("hasPendingAuthorization").unwrap(), &json!(true));
        let decoded: DurableStepResult = serde_json::from_value(value).unwrap();
        assert_eq!(decoded, result);
    }

    #[test]
    fn turn_step_payloads_round_trip() {
        let payload = TurnStepPayload::control(TurnStepControl::Compact);
        let value = serde_json::to_value(&payload).unwrap();
        assert_eq!(value, json!({ "control": "compact" }));
        assert_eq!(
            serde_json::from_value::<TurnStepPayload>(value).unwrap(),
            payload
        );
    }
}
