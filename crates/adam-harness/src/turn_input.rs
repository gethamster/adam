//! Private, framework-owned positions for removing only a provider-refused turn's input.
use adam_protocol::{ModelMessage, UserMessageKind};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::messages::create_framework_user_message;
use crate::types::HarnessSession;

const STATE_KEY: &str = "eve.harness.admittedTurnInput";
const MARKER: &str = "eve.harness.compactingInput";
const REFUSED_NOTE: &str = "The model provider refused a response in this turn, so the turn ended with an error and the request that started it was removed from this conversation. Any tool calls that follow ran before the refusal.";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct OwnedInput {
    turn: String,
    messages: Vec<OwnedMessage>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct OwnedMessage {
    index: usize,
    digest: String,
}
fn digest(message: &ModelMessage) -> String {
    format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(message).expect("model message serializes"))
    )
}
fn owned(session: &HarnessSession) -> Option<OwnedInput> {
    serde_json::from_value(session.state_value(STATE_KEY)?.clone()).ok()
}
fn store(session: &HarnessSession, input: OwnedInput) -> HarnessSession {
    session.with_state_entry(
        STATE_KEY,
        serde_json::to_value(input).expect("owned input serializes"),
    )
}

pub(crate) fn admit(
    session: &HarnessSession,
    turn: &str,
    start: usize,
    messages: &[ModelMessage],
) -> HarnessSession {
    if messages.is_empty() {
        return session.clone();
    }
    let mut input = owned(session)
        .filter(|input| input.turn == turn)
        .unwrap_or_else(|| OwnedInput {
            turn: turn.into(),
            messages: Vec::new(),
        });
    input.messages.extend(
        messages
            .iter()
            .enumerate()
            .map(|(index, message)| OwnedMessage {
                index: start + index,
                digest: digest(message),
            }),
    );
    store(session, input)
}

pub(crate) fn inserted(session: &HarnessSession, positions: &[usize]) -> HarnessSession {
    let Some(mut input) = owned(session) else {
        return session.clone();
    };
    input.messages.retain(|message| {
        session
            .history
            .get(message.index)
            .is_some_and(|actual| digest(actual) == message.digest)
    });
    for position in positions {
        for message in &mut input.messages {
            if message.index >= *position {
                message.index += 1;
            }
        }
    }
    store(session, input)
}

/// Temporary markers are created from exact native slots, never from caller metadata.
pub(crate) struct CompactionInput {
    turn: String,
    markers: Vec<CompactionMarker>,
}
struct CompactionMarker {
    id: String,
    previous_value: Option<adam_protocol::JsonValue>,
    metadata_was_present: bool,
}
pub(crate) fn mark_compaction(
    session: &HarnessSession,
    history: &mut [ModelMessage],
) -> Option<CompactionInput> {
    let input = owned(session)?;
    let mut markers = Vec::new();
    for message in input.messages {
        let Some(actual) = history.get_mut(message.index) else {
            continue;
        };
        if digest(actual) != message.digest {
            continue;
        }
        if let ModelMessage::User { metadata, .. } = actual {
            let marker = uuid::Uuid::new_v4().to_string();
            let metadata_was_present = metadata.is_some();
            let previous_value = metadata
                .get_or_insert_with(Default::default)
                .insert(MARKER.into(), marker.clone().into());
            markers.push(CompactionMarker {
                id: marker,
                previous_value,
                metadata_was_present,
            });
        }
    }
    Some(CompactionInput {
        turn: input.turn,
        markers,
    })
}
pub(crate) fn finish_compaction(
    session: &HarnessSession,
    history: &mut [ModelMessage],
    input: Option<CompactionInput>,
) -> HarnessSession {
    let Some(input) = input else {
        return session.clone();
    };
    let mut messages = Vec::new();
    for (index, message) in history.iter_mut().enumerate() {
        if let ModelMessage::User {
            metadata: Some(metadata),
            ..
        } = message
        {
            let marker = metadata
                .get(MARKER)
                .and_then(|value| value.as_str())
                .and_then(|marker| input.markers.iter().find(|expected| expected.id == marker));
            let Some(marker) = marker else {
                continue;
            };
            if let Some(previous) = &marker.previous_value {
                metadata.insert(MARKER.into(), previous.clone());
            } else {
                metadata.remove(MARKER);
            }
            if metadata.is_empty()
                && !marker.metadata_was_present
                && let ModelMessage::User { metadata, .. } = message
            {
                *metadata = None;
            }
            messages.push(OwnedMessage {
                index,
                digest: digest(message),
            });
        }
    }
    store(
        session,
        OwnedInput {
            turn: input.turn,
            messages,
        },
    )
}

pub(crate) fn without_refused_input(session: &HarnessSession, turn: &str) -> HarnessSession {
    let Some(input) = owned(session).filter(|input| input.turn == turn) else {
        return session.clone();
    };
    let removed: std::collections::HashSet<usize> = input
        .messages
        .into_iter()
        .filter_map(|message| {
            session
                .history
                .get(message.index)
                .filter(|actual| digest(actual) == message.digest)
                .map(|_| message.index)
        })
        .collect();
    let mut noted = false;
    let mut history = Vec::with_capacity(session.history.len());
    for (index, message) in session.history.iter().enumerate() {
        if !removed.contains(&index) {
            history.push(message.clone());
        } else if !noted {
            noted = true;
            history.push(create_framework_user_message(
                UserMessageKind::ContextInstruction,
                REFUSED_NOTE,
            ));
        }
    }
    session.with_history(history)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn marker_roundtrip(
        metadata: Option<adam_protocol::JsonObject>,
        add_compaction_metadata: bool,
    ) {
        let original =
            ModelMessage::user_with_kind(UserMessageKind::User, "Owned input".into(), metadata);
        let input = vec![original.clone()];
        let session = admit(&HarnessSession::default(), "owned-turn", 0, &input);
        let mut history = input;
        let markers = mark_compaction(&session, &mut history);
        let mut expected = original;
        if add_compaction_metadata {
            for message in [&mut history[0], &mut expected] {
                if let ModelMessage::User { metadata, .. } = message {
                    metadata
                        .get_or_insert_with(Default::default)
                        .insert("compaction.note".into(), "Keep this new metadata".into());
                }
            }
        }
        let restored =
            finish_compaction(&session, &mut history, markers).with_history(history.clone());
        assert_eq!(history, vec![expected.clone()]);
        assert_eq!(
            without_refused_input(&restored, "owned-turn").history.len(),
            1
        );
        assert_ne!(
            without_refused_input(&restored, "owned-turn").history[0],
            expected
        );
    }

    #[test]
    fn compaction_marker_roundtrip_restores_caller_value_and_preserves_other_changes() {
        for add in [false, true] {
            marker_roundtrip(
                Some(
                    serde_json::json!({MARKER:{"caller":"must remain"},"other":17})
                        .as_object()
                        .unwrap()
                        .clone(),
                ),
                add,
            );
        }
    }

    #[test]
    fn compaction_marker_roundtrip_preserves_empty_metadata_presence() {
        for add in [false, true] {
            marker_roundtrip(Some(Default::default()), add);
            marker_roundtrip(None, add);
        }
    }

    #[test]
    fn compaction_marker_roundtrip_leaves_a_replaced_marker_without_granting_ownership() {
        let original = ModelMessage::user_text("Owned input");
        let session = admit(
            &HarnessSession::default(),
            "owned-turn",
            0,
            std::slice::from_ref(&original),
        );
        let mut history = vec![original];
        let markers = mark_compaction(&session, &mut history);
        if let ModelMessage::User {
            metadata: Some(metadata),
            ..
        } = &mut history[0]
        {
            metadata.insert(MARKER.into(), "A legitimate replacement".into());
            metadata.insert("compaction.note".into(), "Keep this metadata".into());
        }
        let expected = history.clone();
        let restored =
            finish_compaction(&session, &mut history, markers).with_history(history.clone());
        assert_eq!(history, expected);
        assert_eq!(
            without_refused_input(&restored, "owned-turn").history,
            expected
        );
    }

    #[test]
    fn untrusted_turn_tags_never_authorize_refusal_rewrite() {
        let old = ModelMessage::user_with_kind(
            UserMessageKind::User,
            "Keep prior input".into(),
            Some(
                serde_json::json!({"eve.turn":"turn"})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
        );
        let session = HarnessSession {
            history: vec![old.clone()].into(),
            ..Default::default()
        };
        assert_eq!(
            without_refused_input(&session, "turn").history,
            vec![old.clone()]
        );
        let input = vec![ModelMessage::user_text("Refused input")];
        let session = admit(&session, "turn", session.history.len(), &input);
        let mut history = session.history.clone();
        history.extend(input);
        let session = session.with_history(history);
        let rewritten = without_refused_input(&session, "turn");
        assert_eq!(rewritten.history[0], old);
        assert_eq!(rewritten.history.len(), 2);
        assert_eq!(
            without_refused_input(&rewritten, "turn").history,
            rewritten.history
        );
        assert_eq!(
            without_refused_input(&session, "other").history,
            session.history
        );
    }

    #[test]
    fn compaction_rebases_private_slots_without_exposing_markers_or_removing_prior_equal_text() {
        let prior = ModelMessage::user_text("Same human request");
        let input = vec![prior.clone()];
        let session = HarnessSession {
            history: vec![prior.clone()].into(),
            ..Default::default()
        };
        let session = admit(&session, "owned-turn", 1, &input);
        let mut history = vec![prior.clone(), input[0].clone()];
        let markers = mark_compaction(&session, &mut history);
        let summary = crate::compaction_prompt::create_compaction_prompt(&history, None, None);
        assert!(!summary.prompt.contains(MARKER));
        for marker in &markers.as_ref().unwrap().markers {
            assert!(!summary.prompt.contains(&marker.id));
        }
        history.insert(0, ModelMessage::assistant_text("Native summary"));
        let session =
            finish_compaction(&session, &mut history, markers).with_history(history.clone());
        assert!(!serde_json::to_string(&session).unwrap().contains(MARKER));
        assert_eq!(history[1], prior);
        assert_eq!(history[2], prior);
        let rewritten = without_refused_input(&session, "owned-turn");
        assert_eq!(rewritten.history[1], prior);
        assert_eq!(rewritten.history.len(), 3);
        assert_ne!(rewritten.history[2], prior);
    }
}
