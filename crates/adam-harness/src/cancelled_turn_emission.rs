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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use adam_protocol::{NextUserMessageWait, SessionWaitingData};
    use parking_lot::Mutex;

    fn recording_emit() -> (HarnessEmitFn, Arc<Mutex<Vec<StreamEventBody>>>) {
        let events: Arc<Mutex<Vec<StreamEventBody>>> = Arc::new(Mutex::new(Vec::new()));
        let sink = events.clone();
        let emit: HarnessEmitFn = Arc::new(move |event, _messages| {
            let sink = sink.clone();
            Box::pin(async move {
                sink.lock().push(event);
                Ok(())
            })
        });
        (emit, events)
    }

    fn state(
        session_started: bool,
        sequence: u64,
        step_index: u64,
        turn_id: &str,
    ) -> HarnessEmissionState {
        HarnessEmissionState {
            assistant_output_started: None,
            session_started,
            sequence,
            step_index,
            turn_id: turn_id.into(),
        }
    }

    #[tokio::test]
    async fn emits_turn_cancelled_then_session_waiting_and_no_failure_events() {
        let (emit, events) = recording_emit();

        let next = emit_cancelled_turn(&emit, &state(true, 3, 2, "turn_3"), "")
            .await
            .expect("emitted");

        let events = events.lock();
        assert_eq!(
            events
                .iter()
                .map(StreamEventBody::event_type)
                .collect::<Vec<_>>(),
            vec!["turn.cancelled", "session.waiting"]
        );
        assert_eq!(
            events[0],
            StreamEventBody::TurnCancelled(TurnCancelledData {
                sequence: 3,
                turn_id: "turn_3".into(),
            })
        );
        assert_eq!(
            events[1],
            StreamEventBody::SessionWaiting(SessionWaitingData {
                continuation_token: String::new(),
                wait: NextUserMessageWait,
            })
        );
        assert_eq!(next, state(true, 4, 0, ""));
    }

    #[tokio::test]
    async fn reconstructs_the_turn_id_when_the_cancelled_step_began_the_turn() {
        // A first-step cancellation aborts before the preamble's state update is persisted: the
        // persisted state still carries the between-turns turn id "", but `turn.started` for
        // `turn_${sequence}` is already on the stream.
        let (emit, events) = recording_emit();

        let next = emit_cancelled_turn(&emit, &state(false, 0, 0, ""), "")
            .await
            .expect("emitted");

        assert_eq!(
            events.lock()[0],
            StreamEventBody::TurnCancelled(TurnCancelledData {
                sequence: 0,
                turn_id: "turn_0".into(),
            })
        );
        // `session.started` was already emitted by the preamble.
        assert!(next.session_started);
        assert_eq!(next.sequence, 1);
        assert_eq!(next.turn_id, "");
    }
}
