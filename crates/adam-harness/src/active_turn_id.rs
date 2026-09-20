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

#[cfg(test)]
mod tests {
    use super::*;

    fn state(sequence: u64, step_index: u64, turn_id: &str) -> HarnessEmissionState {
        HarnessEmissionState {
            assistant_output_started: None,
            session_started: true,
            sequence,
            step_index,
            turn_id: turn_id.into(),
        }
    }

    #[test]
    fn returns_the_in_flight_turn_id_when_a_turn_is_active() {
        assert_eq!(active_turn_id(&state(3, 1, "turn_3")), "turn_3");
    }

    #[test]
    fn mints_the_next_turn_id_from_the_sequence_between_turns() {
        assert_eq!(active_turn_id(&state(4, 0, "")), "turn_4");
    }
}
