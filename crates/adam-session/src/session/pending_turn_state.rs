//! The park-boundary projection of one session (`execution/session/pending-turn-state.ts`).

use adam_harness::authorization::get_pending_authorization;
use adam_harness::coordination::get_pending_coordination_batch;
use adam_harness::pending_input_batches::has_pending_input_batch;
use adam_harness::types::HarnessSession;
use serde::{Deserialize, Serialize};

/// The workflow fields used to select the next action at the park boundary.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingTurnState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowance_checkpoint: Option<adam_protocol::LocalAllowanceCheckpoint>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowance_wait: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authorization_attempt_ids: Option<Vec<String>>,
    pub has_pending_authorization: bool,
    pub has_pending_input_batch: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_coordination_call_ids: Option<Vec<String>>,
}

/// Derives the pending state of one session snapshot.
pub fn derive_pending_state(session: &HarnessSession) -> PendingTurnState {
    let pending_auth = get_pending_authorization(session.state.as_ref());
    let batch = get_pending_coordination_batch(session.state.as_ref());
    PendingTurnState {
        allowance_checkpoint: None,
        allowance_wait: session
            .state_value(adam_harness::local_allowance::RESERVATION_WAIT_KEY)
            .and_then(|value| value.as_bool())
            .filter(|waiting| *waiting),
        authorization_attempt_ids: pending_auth.as_ref().map(|pending| {
            pending
                .challenges
                .iter()
                .filter_map(|challenge| challenge.attempt_id.clone())
                .collect()
        }),
        has_pending_authorization: pending_auth.is_some(),
        has_pending_input_batch: has_pending_input_batch(session.state.as_ref()),
        pending_coordination_call_ids: batch.map(|batch| {
            batch
                .runtime_actions
                .iter()
                .map(|request| request.call_id.clone())
                .chain(batch.tasks.iter().map(|task| task.call_id.clone()))
                .collect()
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_idle_session_has_nothing_pending() {
        let pending = derive_pending_state(&HarnessSession::default());
        assert_eq!(pending, PendingTurnState::default());
    }
}
