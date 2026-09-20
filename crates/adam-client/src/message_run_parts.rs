//! Folds streamed text/reasoning deltas into a message's `parts` array (`client/message-run-parts.ts`).

use crate::message_reducer_types::{
    EveMessage, EveMessageMetadata, EveMessagePart, MessageStatus, RunState,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunPartKind {
    Text,
    Reasoning,
}

pub struct RunAppend {
    pub delta: String,
    pub step_index: u64,
    pub kind: RunPartKind,
}

pub struct RunUpsert {
    pub text: String,
    pub step_index: u64,
    pub kind: RunPartKind,
    pub state: RunState,
}

/// Appends a delta onto the latest open run of `kind` at `step_index`, or starts a new one.
pub fn append(message: EveMessage, input: RunAppend) -> EveMessage {
    let current_text = latest_streaming_run(&message, input.kind, input.step_index);
    let text = current_text.unwrap_or_default() + &input.delta;
    upsert(
        message,
        RunUpsert {
            text,
            step_index: input.step_index,
            kind: input.kind,
            state: RunState::Streaming,
        },
    )
}

fn latest_streaming_run(
    message: &EveMessage,
    kind: RunPartKind,
    step_index: u64,
) -> Option<String> {
    for part in message.parts.iter().rev() {
        match (part, kind) {
            (
                EveMessagePart::Text {
                    text,
                    state,
                    step_index: si,
                },
                RunPartKind::Text,
            ) if si.unwrap_or(0) == step_index => {
                return if *state == Some(RunState::Streaming) {
                    Some(text.clone())
                } else {
                    None
                };
            }
            (
                EveMessagePart::Reasoning {
                    text,
                    state,
                    step_index: si,
                },
                RunPartKind::Reasoning,
            ) if si.unwrap_or(0) == step_index => {
                return if *state == Some(RunState::Streaming) {
                    Some(text.clone())
                } else {
                    None
                };
            }
            _ => {}
        }
    }
    None
}

/// One step can produce text, call tools, then produce more text. Replace its open run in place;
/// after completion, append a new run in arrival order.
pub fn upsert(mut message: EveMessage, next: RunUpsert) -> EveMessage {
    let mut last_index = None;
    for (index, part) in message.parts.iter().enumerate().rev() {
        let matches = match (part, next.kind) {
            (EveMessagePart::Text { step_index, .. }, RunPartKind::Text) => {
                step_index.unwrap_or(0) == next.step_index
            }
            (EveMessagePart::Reasoning { step_index, .. }, RunPartKind::Reasoning) => {
                step_index.unwrap_or(0) == next.step_index
            }
            _ => false,
        };
        if matches {
            last_index = Some(index);
            break;
        }
    }

    let next_part = match next.kind {
        RunPartKind::Text => EveMessagePart::Text {
            text: next.text.clone(),
            state: Some(next.state),
            step_index: Some(next.step_index),
        },
        RunPartKind::Reasoning => EveMessagePart::Reasoning {
            text: next.text.clone(),
            state: Some(next.state),
            step_index: Some(next.step_index),
        },
    };

    let open_run = last_index.is_some_and(|index| {
        matches!(
            &message.parts[index],
            EveMessagePart::Text {
                state: Some(RunState::Streaming),
                ..
            } | EveMessagePart::Reasoning {
                state: Some(RunState::Streaming),
                ..
            }
        )
    });

    if open_run {
        message.parts[last_index.unwrap()] = next_part;
    } else {
        message.parts.push(next_part);
    }

    let status = if next.kind == RunPartKind::Text && next.state == RunState::Done {
        Some(MessageStatus::Complete)
    } else {
        Some(MessageStatus::Streaming)
    };
    message.metadata = EveMessageMetadata {
        status,
        ..message.metadata
    };
    message
}
