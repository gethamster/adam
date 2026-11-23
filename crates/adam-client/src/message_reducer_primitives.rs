//! Small pure helpers shared by the message reducer (`client/message-reducer-primitives.ts`).

use adam_protocol::message::MessageReceivedPart;

use crate::message_reducer_types::{EveMessage, EveMessageData, EveMessagePart, RunState};

pub fn project_received_parts(
    parts: Option<&[MessageReceivedPart]>,
    message: &str,
) -> Vec<EveMessagePart> {
    match parts {
        Some(parts) => parts
            .iter()
            .map(|part| match part {
                MessageReceivedPart::Text { text } => EveMessagePart::Text {
                    text: text.clone(),
                    state: Some(RunState::Done),
                    step_index: None,
                },
                MessageReceivedPart::File {
                    media_type,
                    filename,
                    size,
                    url,
                } => EveMessagePart::File {
                    filename: filename.clone(),
                    media_type: media_type.clone(),
                    size: *size,
                    url: url.clone(),
                    step_index: None,
                },
            })
            .collect(),
        None => vec![EveMessagePart::Text {
            text: message.to_string(),
            state: Some(RunState::Done),
            step_index: None,
        }],
    }
}

/// Complete reducer identity; child observations and actual calls use separate namespaces.
#[derive(Debug, PartialEq, Eq)]
pub enum MessagePartIdentity<'a> {
    Authorization {
        name: &'a str,
        attempt_id: Option<&'a str>,
        sequence: u64,
        turn_id: &'a str,
        step_index: u64,
    },
    Tool {
        parent_call_id: Option<&'a str>,
        call_id: &'a str,
    },
    Other(String),
}

pub fn part_identity(part: &EveMessagePart) -> MessagePartIdentity<'_> {
    match part {
        EveMessagePart::Authorization(part) => MessagePartIdentity::Authorization {
            name: &part.name,
            attempt_id: part.attempt_id.as_deref(),
            sequence: part.sequence,
            turn_id: &part.turn_id,
            step_index: part.step_index,
        },
        EveMessagePart::DynamicTool(tool) => MessagePartIdentity::Tool {
            parent_call_id: tool.parent_call_id.as_deref(),
            call_id: &tool.tool_call_id,
        },
        other => MessagePartIdentity::Other(part_key(other)),
    }
}

/// Historical flat display key. Use [`part_identity`] for reducer upserts and correlation.
pub fn part_key(part: &EveMessagePart) -> String {
    match part {
        EveMessagePart::Text { step_index, .. } => format!("text:{}", step_index.unwrap_or(0)),
        EveMessagePart::Reasoning { step_index, .. } => {
            format!("reasoning:{}", step_index.unwrap_or(0))
        }
        EveMessagePart::File {
            step_index,
            filename,
            url,
            media_type,
            ..
        } => {
            let ident = filename
                .clone()
                .or_else(|| url.clone())
                .unwrap_or_else(|| media_type.clone());
            format!("file:{}:{ident}", step_index.unwrap_or(0))
        }
        EveMessagePart::StepStart => "step-start".to_string(),
        EveMessagePart::Authorization(part) => format!(
            "authorization:{}:{}:{}",
            part.turn_id, part.step_index, part.name
        ),
        EveMessagePart::DynamicTool(part) => format!("dynamic-tool:{}", part.tool_call_id),
    }
}

pub fn upsert_message(mut data: EveMessageData, next: EveMessage) -> EveMessageData {
    match data.messages.iter().position(|m| m.id == next.id) {
        Some(index) => data.messages[index] = next,
        None => data.messages.push(next),
    }
    data
}

pub fn remove_streaming_tool_parts_for_turn(data: EveMessageData, turn_id: &str) -> EveMessageData {
    let Some(index) = data.messages.iter().position(|m| {
        m.role == crate::message_reducer_types::MessageRole::Assistant
            && m.metadata.turn_id.as_deref() == Some(turn_id)
    }) else {
        return data;
    };
    let mut message = data.messages[index].clone();
    message.parts = crate::message_reducer::remove_unsettled_tool_parts(
        message.parts,
        &data.call_work,
        turn_id,
    );
    upsert_message(data, message)
}

pub fn optimistic_user_message_id(submission_id: &str) -> String {
    format!("optimistic:{submission_id}:user")
}
