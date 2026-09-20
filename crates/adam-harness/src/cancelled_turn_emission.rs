//! `harness/cancelled-turn-emission.ts`.

use adam_protocol::{StreamEventBody, TurnCancelledData};

use crate::active_turn_id::active_turn_id;
use crate::emission::session_waiting_event;
use crate::emission_state::HarnessEmissionState;
use crate::error::HarnessResult;
use crate::types::HarnessEmitFn;

/// Emits `turn.cancelled` → `session.waiting` and returns the between-turns emission state.
pub async fn emit_cancelled_turn(
    emit: &HarnessEmitFn,
    state: &HarnessEmissionState,
    continuation_token: &str,
) -> HarnessResult<HarnessEmissionState> {
    emit(
        StreamEventBody::TurnCancelled(TurnCancelledData {
            sequence: state.sequence,
            turn_id: active_turn_id(state),
        }),
        None,
    )
    .await?;
    emit(session_waiting_event(continuation_token), None).await?;
    Ok(HarnessEmissionState {
        assistant_output_started: None,
        session_started: true,
        sequence: state.sequence + 1,
        step_index: 0,
        turn_id: String::new(),
    })
}
