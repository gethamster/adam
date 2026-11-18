//! The turn's budget for recovering failed model calls.
//!
//! A failed model call does not end a turn: the harness reissues the step, a new model call
//! on the same conversation. Reissues share one budget for the turn, so a call that fails
//! every time still stops. The budget lives in session state because a turn spans many steps.

use adam_protocol::JsonValue;
use serde::{Deserialize, Serialize};

use crate::types::HarnessSession;

/// Failed model calls one turn recovers from. The next failure stops the turn.
pub const MODEL_CALL_RECOVERY_MAX_FAILURES: u32 = 5;
/// The longest one turn waits between reissues, in total.
pub const MODEL_CALL_RECOVERY_MAX_WAIT_MS: u64 = 180_000;
/// The pause before the first reissue. Each later pause is twice the one before.
pub const MODEL_CALL_RECOVERY_BASE_PAUSE_MS: u64 = 2_000;

pub const MODEL_CALL_RECOVERY_STATE_KEY: &str = "eve.harness.modelCallRecovery";

/// What one turn has spent of its recovery budget.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelCallRecoveryState {
    pub turn_id: String,
    pub failures: u32,
    pub waited_ms: u64,
}

impl ModelCallRecoveryState {
    /// The budget `turn_id` has spent so far. Another turn's state does not count.
    pub fn for_turn(session: &HarnessSession, turn_id: &str) -> Self {
        session
            .state
            .as_ref()
            .and_then(|state| state.get(MODEL_CALL_RECOVERY_STATE_KEY))
            .and_then(|value| serde_json::from_value::<Self>(value.clone()).ok())
            .filter(|state| state.turn_id == turn_id)
            .unwrap_or_else(|| ModelCallRecoveryState {
                turn_id: turn_id.to_string(),
                ..Default::default()
            })
    }

    /// The pause before the next reissue, or `None` when the budget is used up.
    ///
    /// Pauses grow from [`MODEL_CALL_RECOVERY_BASE_PAUSE_MS`]. A longer hint from the failed
    /// call is followed. A pause that does not fit in the wait that is left uses up the budget.
    pub fn next_pause_ms(&self, retry_after_ms: Option<u64>) -> Option<u64> {
        if self.failures >= MODEL_CALL_RECOVERY_MAX_FAILURES {
            return None;
        }
        let pause = (MODEL_CALL_RECOVERY_BASE_PAUSE_MS << self.failures)
            .max(retry_after_ms.unwrap_or_default());
        (self.waited_ms.saturating_add(pause) <= MODEL_CALL_RECOVERY_MAX_WAIT_MS).then_some(pause)
    }

    /// Whether the turn can recover from one more failure without a pause.
    pub fn has_failures_left(&self) -> bool {
        self.failures < MODEL_CALL_RECOVERY_MAX_FAILURES
    }

    /// The state after one more recovered failure that waited `pause_ms`.
    pub fn recovered(&self, pause_ms: u64) -> Self {
        ModelCallRecoveryState {
            turn_id: self.turn_id.clone(),
            failures: self.failures + 1,
            waited_ms: self.waited_ms.saturating_add(pause_ms),
        }
    }

    pub fn store(&self, session: &HarnessSession) -> HarnessSession {
        session.with_state_entry(
            MODEL_CALL_RECOVERY_STATE_KEY,
            serde_json::to_value(self).unwrap_or(JsonValue::Null),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state(failures: u32, waited_ms: u64) -> ModelCallRecoveryState {
        ModelCallRecoveryState {
            turn_id: "turn_0".into(),
            failures,
            waited_ms,
        }
    }

    #[test]
    fn pauses_grow_from_two_seconds_and_stop_after_five_recovered_failures() {
        let mut current = state(0, 0);
        let mut pauses = Vec::new();
        while let Some(pause) = current.next_pause_ms(None) {
            pauses.push(pause);
            current = current.recovered(pause);
        }
        assert_eq!(pauses, [2_000, 4_000, 8_000, 16_000, 32_000]);
        assert_eq!(current, state(5, 62_000));
        assert!(!current.has_failures_left());
    }

    #[test]
    fn follows_a_longer_hint_and_stops_when_the_wait_does_not_fit() {
        assert_eq!(state(0, 0).next_pause_ms(Some(30_000)), Some(30_000));
        assert_eq!(state(2, 0).next_pause_ms(Some(1_000)), Some(8_000));
        assert_eq!(state(1, 170_000).next_pause_ms(Some(10_000)), Some(10_000));
        assert_eq!(state(1, 170_001).next_pause_ms(Some(10_000)), None);
        assert_eq!(state(0, 0).next_pause_ms(Some(180_001)), None);
    }
}
