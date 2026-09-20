//! Turn-scoped ephemeral client context (`harness/turn-client-context.ts`).

use serde::{Deserialize, Serialize};

use crate::types::{HarnessSession, SessionStateMap, state_entry};

pub const TURN_CLIENT_CONTEXT_STATE_KEY: &str = "eve.harness.turnClientContext";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnClientContextState {
    /// Position of ephemeral client context in each model request for this turn.
    pub insertion_index: usize,
    pub messages: Vec<String>,
    pub turn_id: String,
}

pub fn get_turn_client_context_state(
    state: Option<&SessionStateMap>,
    turn_id: &str,
) -> Option<TurnClientContextState> {
    let value = state_entry(state, TURN_CLIENT_CONTEXT_STATE_KEY)?;
    let context: TurnClientContextState = serde_json::from_value(value.clone()).ok()?;
    (context.turn_id == turn_id).then_some(context)
}

pub fn set_turn_client_context_state(
    session: &HarnessSession,
    client_context: &TurnClientContextState,
) -> HarnessSession {
    session.with_state_entry(
        TURN_CLIENT_CONTEXT_STATE_KEY,
        serde_json::to_value(client_context).expect("serializes"),
    )
}

pub fn clear_turn_client_context_state(session: &HarnessSession) -> HarnessSession {
    match &session.state {
        Some(state) if state.contains_key(TURN_CLIENT_CONTEXT_STATE_KEY) => {
            let mut state = state.clone();
            state.remove(TURN_CLIENT_CONTEXT_STATE_KEY);
            // eve keeps an empty object here (destructuring), so `state` stays present.
            HarnessSession {
                state: Some(state),
                ..session.clone()
            }
        }
        _ => session.clone(),
    }
}
