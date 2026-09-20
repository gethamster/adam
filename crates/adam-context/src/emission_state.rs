//! Harness emission state persisted on the session state map (`harness/emission-state.ts`).
//! The writer (`setHarnessEmissionState`) lives with the harness because it also clears
//! turn-scoped client context.

use adam_protocol::JsonObject;
use serde::{Deserialize, Serialize};

pub const HARNESS_EMISSION_STATE_KEY: &str = "eve.harness.emission";

/// Tracks emission lifecycle state across harness step invocations.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessEmissionState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assistant_output_started: Option<bool>,
    pub session_started: bool,
    pub sequence: u64,
    pub step_index: u64,
    pub turn_id: String,
}

/// Reads the emission state, returning defaults when absent or unreadable.
pub fn get_harness_emission_state(state: Option<&JsonObject>) -> HarnessEmissionState {
    state
        .and_then(|state| state.get(HARNESS_EMISSION_STATE_KEY))
        .and_then(|value| serde_json::from_value(value.clone()).ok())
        .unwrap_or_default()
}

/// `true` when the harness is between turns: no turn has started yet or the previous turn has
/// emitted its epilogue and reset. The empty `turnId` sentinel distinguishes a fresh delivery
/// from an in-flight continuation.
pub fn is_harness_between_turns(state: Option<&JsonObject>) -> bool {
    get_harness_emission_state(state).turn_id.is_empty()
}
