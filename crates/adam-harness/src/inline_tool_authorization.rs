//! `harness/inline-tool-authorization.ts`.

use std::collections::HashSet;

use adam_protocol::{AssistantContentPart, AssistantMessageContent, ModelMessage, ToolContentPart};

use crate::authorization::{
    AuthorizationChallenge, AuthorizationSignal, resolve_active_authorization_challenges,
};
use crate::step_hooks::StepToolResult;
use crate::tool_interrupts::read_ambient_tool_interrupt;

/// Whether an inline tool result represents a pending authorization interrupt.
pub fn is_inline_authorization_tool_result(tool_result: &StepToolResult) -> bool {
    read_authorization_signal(tool_result).is_some()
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
    read_ambient_tool_interrupt(&tool_result.tool_call_id)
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

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::ConnectionAuthorizationChallenge;
    use serde_json::json;

    use adam_context::{ContextContainer, current_context, share, with_context};

    use crate::authorization::{model_facing_authorization_output, request_authorization};
    use crate::tool_interrupts::stash_tool_interrupt;

    fn authorization_signal(attempt_id: &str) -> AuthorizationSignal {
        request_authorization(vec![AuthorizationChallenge {
            principal_identity: None,
            attempt_id: Some(attempt_id.into()),
            candidate_id: None,
            instance_id: None,
            name: "protected_action".into(),
            challenge: ConnectionAuthorizationChallenge {
                url: Some(format!("https://idp.example/{attempt_id}")),
                ..Default::default()
            },
            hook_url: format!("https://app.example/{attempt_id}"),
            principal: Some(adam_definitions::connection::ConnectionPrincipal::App),
            resume: None,
        }])
    }

    fn authorization_result(tool_call_id: &str, attempt_id: &str) -> StepToolResult {
        let signal = authorization_signal(attempt_id);
        stash_tool_interrupt(
            &mut current_context().expect("test context").lock(),
            tool_call_id,
            signal.clone(),
        );
        StepToolResult {
            tool_call_id: tool_call_id.into(),
            tool_name: "protected_action".into(),
            input: json!({"action": "authorize"}),
            output: model_facing_authorization_output(&signal),
            provider_executed: false,
            preliminary: false,
        }
    }

    fn tool_call(tool_call_id: &str, action: &str) -> AssistantContentPart {
        AssistantContentPart::ToolCall {
            tool_call_id: tool_call_id.into(),
            tool_name: "protected_action".into(),
            input: json!({ "action": action }),
            provider_executed: None,
            provider_options: None,
        }
    }

    fn tool_result_part(tool_call_id: &str, value: &str) -> ToolContentPart {
        ToolContentPart::ToolResult {
            tool_call_id: tool_call_id.into(),
            tool_name: "protected_action".into(),
            output: adam_protocol::ToolResultOutput::Text {
                value: value.into(),
            },
            provider_options: None,
        }
    }

    fn sibling_result() -> StepToolResult {
        StepToolResult {
            tool_call_id: "call-sibling".into(),
            tool_name: "protected_action".into(),
            input: json!({"action": "complete"}),
            output: json!("completed"),
            provider_executed: false,
            preliminary: false,
        }
    }

    fn assistant(parts: Vec<AssistantContentPart>) -> ModelMessage {
        ModelMessage::Assistant {
            content: AssistantMessageContent::Parts(parts),
            provider_options: None,
        }
    }

    fn tool(parts: Vec<ToolContentPart>) -> ModelMessage {
        ModelMessage::Tool {
            content: parts,
            provider_options: None,
        }
    }

    #[test]
    fn removes_an_interrupted_call_its_result_and_its_orphaned_assistant_text() {
        with_context(&share(ContextContainer::new()), || {
            let messages = vec![
                assistant(vec![
                    AssistantContentPart::Text {
                        text: "I'll authorize this action.".into(),
                        provider_options: None,
                    },
                    tool_call("call-auth", "authorize"),
                ]),
                tool(vec![tool_result_part(
                    "call-auth",
                    "Authorization required.",
                )]),
            ];

            let interrupt = resolve_inline_authorization_interrupt(
                &messages,
                &[authorization_result("call-auth", "attempt-1")],
            )
            .expect("an interrupt");

            assert_eq!(
                interrupt
                    .challenges
                    .iter()
                    .map(|c| c.attempt_id.as_deref())
                    .collect::<Vec<_>>(),
                vec![Some("attempt-1")]
            );
            assert_eq!(interrupt.history, Vec::<ModelMessage>::new());
        });
    }

    #[test]
    fn preserves_protocol_complete_sibling_calls_and_results() {
        with_context(&share(ContextContainer::new()), || {
            let messages = vec![
                assistant(vec![
                    tool_call("call-auth", "authorize"),
                    tool_call("call-sibling", "complete"),
                ]),
                tool(vec![
                    tool_result_part("call-auth", "Authorization required."),
                    tool_result_part("call-sibling", "completed"),
                ]),
            ];

            let interrupt = resolve_inline_authorization_interrupt(
                &messages,
                &[
                    authorization_result("call-auth", "attempt-1"),
                    sibling_result(),
                ],
            )
            .expect("an interrupt");

            assert_eq!(
                interrupt.history,
                vec![
                    assistant(vec![tool_call("call-sibling", "complete")]),
                    tool(vec![tool_result_part("call-sibling", "completed")]),
                ]
            );
        });
    }

    #[test]
    fn keeps_only_the_latest_same_scope_challenge() {
        with_context(&share(ContextContainer::new()), || {
            let interrupt = resolve_inline_authorization_interrupt(
                &[],
                &[
                    authorization_result("call-first", "attempt-1"),
                    authorization_result("call-latest", "attempt-2"),
                ],
            )
            .expect("an interrupt");

            assert_eq!(
                interrupt
                    .challenges
                    .iter()
                    .map(|c| c.attempt_id.as_deref())
                    .collect::<Vec<_>>(),
                vec![Some("attempt-2")]
            );
        });
    }

    #[test]
    fn returns_none_without_an_authorization_result() {
        assert!(resolve_inline_authorization_interrupt(&[], &[sibling_result()]).is_none());
    }

    #[test]
    fn recognizes_an_inline_authorization_tool_result() {
        with_context(&share(ContextContainer::new()), || {
            assert!(is_inline_authorization_tool_result(&authorization_result(
                "call-auth",
                "attempt-1"
            )));
            assert!(!is_inline_authorization_tool_result(&sibling_result()));
        });
    }
}
