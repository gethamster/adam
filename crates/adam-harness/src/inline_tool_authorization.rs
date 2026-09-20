//! `harness/inline-tool-authorization.ts`.

use std::collections::HashSet;

use adam_protocol::{AssistantContentPart, AssistantMessageContent, ModelMessage, ToolContentPart};

use crate::authorization::{
    AuthorizationChallenge, AuthorizationSignal, is_pending_authorization_tool_output,
    parse_authorization_signal, resolve_active_authorization_challenges,
};
use crate::step_hooks::StepToolResult;
use crate::tool_interrupts::read_ambient_tool_interrupt;

/// Whether an inline tool result represents a pending authorization interrupt.
pub fn is_inline_authorization_tool_result(tool_result: &StepToolResult) -> bool {
    is_pending_authorization_tool_output(&tool_result.output)
        || read_authorization_signal(tool_result).is_some()
}

pub struct AuthorizationInterrupt {
    pub challenges: Vec<AuthorizationChallenge>,
    pub history: Vec<ModelMessage>,
}

/// Resolves authorization interrupts and keeps only protocol-complete sibling calls from the
/// response that produced them.
pub fn resolve_inline_authorization_interrupt(
    messages: &[ModelMessage],
    tool_results: &[StepToolResult],
) -> Option<AuthorizationInterrupt> {
    let mut signals: Vec<AuthorizationSignal> = Vec::new();
    let mut interrupted: HashSet<String> = HashSet::new();
    for tool_result in tool_results {
        let Some(signal) = read_authorization_signal(tool_result) else {
            continue;
        };
        signals.push(signal);
        interrupted.insert(tool_result.tool_call_id.clone());
    }
    if signals.is_empty() {
        return None;
    }
    let all: Vec<AuthorizationChallenge> = signals.into_iter().flat_map(|s| s.challenges).collect();
    Some(AuthorizationInterrupt {
        challenges: resolve_active_authorization_challenges(&all),
        history: project_completed_sibling_calls(messages, &interrupted),
    })
}

fn read_authorization_signal(tool_result: &StepToolResult) -> Option<AuthorizationSignal> {
    if let Some(stashed) = read_ambient_tool_interrupt(&tool_result.tool_call_id) {
        return Some(stashed);
    }
    parse_authorization_signal(&tool_result.output)
}

fn project_completed_sibling_calls(
    messages: &[ModelMessage],
    interrupted: &HashSet<String>,
) -> Vec<ModelMessage> {
    messages
        .iter()
        .filter_map(|message| match message {
            ModelMessage::Assistant {
                content: AssistantMessageContent::Parts(parts),
                provider_options,
            } => {
                let was_interrupted = parts.iter().any(|part| {
                    matches!(part, AssistantContentPart::ToolCall { tool_call_id, .. } if interrupted.contains(tool_call_id))
                });
                let content: Vec<AssistantContentPart> = parts
                    .iter()
                    .filter(|part| {
                        !matches!(part, AssistantContentPart::ToolCall { tool_call_id, .. } if interrupted.contains(tool_call_id))
                    })
                    .cloned()
                    .collect();
                let has_sibling_call = content.iter().any(|part| matches!(part, AssistantContentPart::ToolCall { .. }));
                if content.is_empty() || (was_interrupted && !has_sibling_call) {
                    None
                } else {
                    Some(ModelMessage::Assistant {
                        content: AssistantMessageContent::Parts(content),
                        provider_options: provider_options.clone(),
                    })
                }
            }
            ModelMessage::Tool {
                content,
                provider_options,
            } => {
                let content: Vec<ToolContentPart> = content
                    .iter()
                    .filter(|part| {
                        !matches!(part, ToolContentPart::ToolResult { tool_call_id, .. } if interrupted.contains(tool_call_id))
                    })
                    .cloned()
                    .collect();
                if content.is_empty() {
                    None
                } else {
                    Some(ModelMessage::Tool {
                        content,
                        provider_options: provider_options.clone(),
                    })
                }
            }
            other => Some(other.clone()),
        })
        .collect()
}
