//! `harness/active-turn-id.ts`.

use crate::emission_state::HarnessEmissionState;

/// The id of the in-flight turn, or, between turns, the id the next turn will mint
/// (`turn_${sequence}`, the same formula `emit_turn_preamble` uses).
pub fn active_turn_id(state: &HarnessEmissionState) -> String {
    if state.turn_id.is_empty() {
        format!("turn_{}", state.sequence)
    } else {
        state.turn_id.clone()
    }
}
