//! A replacement failure cannot contradict this owner's already published terminal outcome.

use crate::error::{SessionError, SessionResult};
use adam_harness::emission_state::HarnessEmissionState;
use adam_protocol::{StreamEventBody, normalize_persisted_message_stream_event};
use adam_workflow::RunWritable;

fn check_line(bytes: &[u8], session_id: &str, turn: &HarnessEmissionState) -> SessionResult<()> {
    if bytes.iter().all(u8::is_ascii_whitespace) {
        return Ok(());
    }
    // Parse bytes directly: lossy UTF-8 decoding cannot establish the absence of an outcome.
    let value = serde_json::from_slice(bytes).map_err(|_| SessionError::UnsupportedCheckpoint)?;
    let event = normalize_persisted_message_stream_event(value)
        .map_err(|_| SessionError::UnsupportedCheckpoint)?;
    let ended = match event.body {
        StreamEventBody::TurnCompleted(data) => {
            data.turn_id == turn.turn_id && data.sequence == turn.sequence
        }
        StreamEventBody::TurnFailed(data) => {
            data.turn_id == turn.turn_id && data.sequence == turn.sequence
        }
        StreamEventBody::TurnCancelled(data) => {
            data.turn_id == turn.turn_id && data.sequence == turn.sequence
        }
        StreamEventBody::SessionCompleted => true,
        StreamEventBody::SessionFailed(data) => data.session_id == session_id,
        _ => false,
    };
    if ended {
        Err(SessionError::UnsupportedCheckpoint)
    } else {
        Ok(())
    }
}

/// Read the owning default stream to one fixed physical end, in finite pages. This grants no
/// outcome, retirement, replay or model authority. Uncertain history refuses settlement.
pub(super) async fn ensure_unsettled(
    writer: &RunWritable,
    session_id: &str,
    turn: &HarnessEmissionState,
) -> SessionResult<()> {
    if writer.run_id() != session_id || writer.name() != "default" || session_id.is_empty() {
        return Err(SessionError::UnsupportedCheckpoint);
    }
    let end = writer
        .tail_index()
        .await?
        .checked_add(1)
        .and_then(|index| u64::try_from(index).ok())
        .ok_or(SessionError::UnsupportedCheckpoint)?;
    let mut next = 0;
    let mut line = Vec::new();
    while next < end {
        let limit = (end - next).min(128) as usize;
        let page = writer.read_chunks(next, limit).await?;
        if page.start_index != next || page.chunks.is_empty() || page.chunks.len() > limit {
            return Err(SessionError::UnsupportedCheckpoint);
        }
        next += page.chunks.len() as u64;
        for chunk in page.chunks {
            for fragment in chunk.split_inclusive(|byte| *byte == b'\n') {
                line.extend_from_slice(fragment);
                if fragment.last() == Some(&b'\n') {
                    check_line(&line, session_id, turn)?;
                    line.clear();
                }
            }
        }
    }
    check_line(&line, session_id, turn)?;
    // Reads do not confer a lease. Reconfirm the native owner's write fence before settling.
    writer.write_many(Vec::new()).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn terminal_history_requires_exact_turn_sequence_or_session_identity() {
        let turn = HarnessEmissionState {
            turn_id: "turn_0".into(),
            sequence: 7,
            ..Default::default()
        };
        for (id, sequence, accepted) in [
            ("turn_0", 7, false),
            ("foreign", 7, true),
            ("turn_0", 6, true),
            ("turn_0", 8, true),
        ] {
            for kind in ["turn.completed", "turn.cancelled", "turn.failed"] {
                let event = json!({"type":kind,"data":{"turnId":id,"sequence":sequence,"code":"original","message":"original"}});
                assert_eq!(
                    check_line(&serde_json::to_vec(&event).unwrap(), "session", &turn).is_ok(),
                    accepted
                );
            }
        }
        for id in ["session", "foreign"] {
            let event = json!({"type":"session.failed","data":{"sessionId":id,"code":"original","message":"original"}});
            assert_eq!(
                check_line(&serde_json::to_vec(&event).unwrap(), "session", &turn).is_ok(),
                id != "session"
            );
        }
        assert!(check_line(br#"{"type":"session.completed"}"#, "session", &turn).is_err());
    }

    #[test]
    fn missing_malformed_and_non_utf8_history_cannot_prove_absence() {
        let turn = HarnessEmissionState::default();
        for line in [
            &b"{"[..],
            &b"null"[..],
            &b"{}"[..],
            &b"{\"type\":\"unknown\"}"[..],
            &b"{\"type\":\"turn.completed\",\"data\":{\"turnId\":\"\xff\",\"sequence\":0}}"[..],
        ] {
            assert!(check_line(line, "session", &turn).is_err());
        }
        assert!(check_line(b" \r\n\t", "session", &turn).is_ok());
    }
}
