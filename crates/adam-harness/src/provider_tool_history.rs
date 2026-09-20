//! `harness/provider-tool-history.ts`.

use std::collections::HashSet;

use adam_protocol::{AssistantContentPart, AssistantMessageContent, ModelMessage, ToolContentPart};

#[derive(Clone, Debug, PartialEq)]
pub struct NormalizedProviderHistory {
    pub messages: Vec<ModelMessage>,
    pub outcome_ends_response: bool,
}

/// Converts provider-executed tool outcomes into replay-safe model messages. Each matching call
/// is rewritten as a normal call and consecutive results move into a tool message at their
/// original position when the call lacks the marker or shares an assistant message with a local
/// call. Native provider-only pairs remain untouched.
pub fn normalize_provider_tool_history(
    messages: &[ModelMessage],
    provider_executed_outcome_ids: &HashSet<String>,
) -> NormalizedProviderHistory {
    let to_normalize =
        find_provider_tool_calls_to_normalize(messages, provider_executed_outcome_ids);
    if provider_executed_outcome_ids.is_empty() {
        return NormalizedProviderHistory {
            messages: messages.to_vec(),
            outcome_ends_response: false,
        };
    }
    let mut normalized = Vec::new();
    let mut last_outcome_position: i64 = -1;
    let mut last_text_position: i64 = -1;
    let mut position: i64 = 0;

    for message in messages {
        let (parts, provider_options) = match message {
            ModelMessage::Assistant {
                content: AssistantMessageContent::Parts(parts),
                provider_options,
            } => (parts, provider_options),
            other => {
                normalized.push(other.clone());
                if let ModelMessage::Assistant {
                    content: AssistantMessageContent::Text(text),
                    ..
                } = other
                    && !text.trim().is_empty()
                {
                    last_text_position = position;
                }
                position += 1;
                continue;
            }
        };
        let mut assistant_content: Vec<AssistantContentPart> = Vec::new();
        let mut tool_content: Vec<ToolContentPart> = Vec::new();
        for part in parts {
            match part {
                AssistantContentPart::ToolResult {
                    tool_call_id,
                    tool_name,
                    output,
                    provider_options: part_options,
                    ..
                } if to_normalize.contains(tool_call_id) => {
                    if !assistant_content.is_empty() {
                        normalized.push(ModelMessage::Assistant {
                            content: AssistantMessageContent::Parts(std::mem::take(
                                &mut assistant_content,
                            )),
                            provider_options: provider_options.clone(),
                        });
                    }
                    tool_content.push(ToolContentPart::ToolResult {
                        tool_call_id: tool_call_id.clone(),
                        tool_name: tool_name.clone(),
                        output: output.clone(),
                        provider_options: part_options.clone(),
                    });
                }
                other => {
                    if !tool_content.is_empty() {
                        normalized.push(ModelMessage::Tool {
                            content: std::mem::take(&mut tool_content),
                            provider_options: None,
                        });
                    }
                    let part = match other {
                        AssistantContentPart::ToolCall {
                            tool_call_id,
                            tool_name,
                            input,
                            provider_options,
                            ..
                        } if to_normalize.contains(tool_call_id) => {
                            AssistantContentPart::ToolCall {
                                tool_call_id: tool_call_id.clone(),
                                tool_name: tool_name.clone(),
                                input: input.clone(),
                                provider_executed: Some(false),
                                provider_options: provider_options.clone(),
                            }
                        }
                        other => other.clone(),
                    };
                    assistant_content.push(part);
                }
            }
            match part {
                AssistantContentPart::ToolResult { tool_call_id, .. }
                    if provider_executed_outcome_ids.contains(tool_call_id) =>
                {
                    last_outcome_position = position;
                }
                AssistantContentPart::Text { text, .. } if !text.trim().is_empty() => {
                    last_text_position = position;
                }
                _ => {}
            }
            position += 1;
        }
        if !assistant_content.is_empty() {
            normalized.push(ModelMessage::Assistant {
                content: AssistantMessageContent::Parts(assistant_content),
                provider_options: provider_options.clone(),
            });
        }
        if !tool_content.is_empty() {
            normalized.push(ModelMessage::Tool {
                content: tool_content,
                provider_options: None,
            });
        }
    }

    NormalizedProviderHistory {
        messages: normalized,
        outcome_ends_response: last_outcome_position >= 0
            && last_outcome_position > last_text_position,
    }
}

fn find_provider_tool_calls_to_normalize(
    messages: &[ModelMessage],
    provider_executed_outcome_ids: &HashSet<String>,
) -> HashSet<String> {
    let mut result = HashSet::new();
    for message in messages {
        let ModelMessage::Assistant {
            content: AssistantMessageContent::Parts(parts),
            ..
        } = message
        else {
            continue;
        };
        let has_local_tool_call = parts.iter().any(|part| {
            matches!(
                part,
                AssistantContentPart::ToolCall { tool_call_id, provider_executed, .. }
                    if *provider_executed != Some(true) && !provider_executed_outcome_ids.contains(tool_call_id)
            )
        });
        for part in parts {
            if let AssistantContentPart::ToolCall {
                tool_call_id,
                provider_executed,
                ..
            } = part
                && provider_executed_outcome_ids.contains(tool_call_id)
                && (*provider_executed != Some(true) || has_local_tool_call)
            {
                result.insert(tool_call_id.clone());
            }
        }
    }
    result
}
