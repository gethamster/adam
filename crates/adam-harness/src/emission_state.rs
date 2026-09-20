//! Emission lifecycle state persisted on `session.state` (`harness/emission-state.ts`).

pub use adam_context::emission_state::{
    HARNESS_EMISSION_STATE_KEY, HarnessEmissionState, get_harness_emission_state,
};

use crate::turn_client_context::clear_turn_client_context_state;
use crate::types::HarnessSession;

/// `true` when the harness is between turns.
pub fn is_harness_between_turns(session: &HarnessSession) -> bool {
    get_harness_emission_state(session.state.as_ref())
        .turn_id
        .is_empty()
}

/// Writes the emission state onto a new copy of the session; a between-turns state also clears
/// the turn-scoped client context.
pub fn set_harness_emission_state(
    session: &HarnessSession,
    state: &HarnessEmissionState,
) -> HarnessSession {
    let scoped = if state.turn_id.is_empty() {
        clear_turn_client_context_state(session)
    } else {
        session.clone()
    };
    scoped.with_state_entry(
        HARNESS_EMISSION_STATE_KEY,
        serde_json::to_value(state).expect("serializes"),
    )
}
