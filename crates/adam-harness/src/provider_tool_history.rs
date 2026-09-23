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

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::ToolResultOutput;
    use serde_json::json;

    fn ids(list: &[&str]) -> HashSet<String> {
        list.iter().map(|id| (*id).to_string()).collect()
    }

    fn text(text: &str) -> AssistantContentPart {
        AssistantContentPart::Text {
            text: text.into(),
            provider_options: None,
        }
    }

    fn call(id: &str, name: &str, input: serde_json::Value) -> AssistantContentPart {
        AssistantContentPart::ToolCall {
            tool_call_id: id.into(),
            tool_name: name.into(),
            input,
            provider_executed: None,
            provider_options: None,
        }
    }

    fn provider_call(id: &str, name: &str, input: serde_json::Value) -> AssistantContentPart {
        AssistantContentPart::ToolCall {
            tool_call_id: id.into(),
            tool_name: name.into(),
            input,
            provider_executed: Some(true),
            provider_options: None,
        }
    }

    fn inline_result(id: &str, name: &str, value: serde_json::Value) -> AssistantContentPart {
        AssistantContentPart::ToolResult {
            tool_call_id: id.into(),
            tool_name: name.into(),
            output: ToolResultOutput::Json { value },
            provider_executed: None,
            provider_options: None,
        }
    }

    fn tool_result(id: &str, name: &str, value: serde_json::Value) -> ToolContentPart {
        ToolContentPart::ToolResult {
            tool_call_id: id.into(),
            tool_name: name.into(),
            output: ToolResultOutput::Json { value },
            provider_options: None,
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
    fn preserves_text_ordering_around_provider_executed_tool_results() {
        let messages = vec![assistant(vec![
            text("I will look that up."),
            call(
                "search-1",
                "web_search",
                json!({"objective": "Current result"}),
            ),
            inline_result("search-1", "web_search", json!({"results": []})),
            text("The search returned no results."),
        ])];

        let normalized = normalize_provider_tool_history(&messages, &ids(&["search-1"]));

        assert_eq!(
            normalized.messages,
            vec![
                assistant(vec![
                    text("I will look that up."),
                    AssistantContentPart::ToolCall {
                        tool_call_id: "search-1".into(),
                        tool_name: "web_search".into(),
                        input: json!({"objective": "Current result"}),
                        provider_executed: Some(false),
                        provider_options: None,
                    },
                ]),
                tool(vec![tool_result(
                    "search-1",
                    "web_search",
                    json!({"results": []})
                )]),
                assistant(vec![text("The search returned no results.")]),
            ]
        );
        assert!(!normalized.outcome_ends_response);
    }

    /// `harness/tool-loop.test.ts` "normalizes an unmarked provider call without assistant
    /// text". eve's AI SDK mock returns a response message whose `web_search` call lost its
    /// `providerExecuted` marker; adam's stream always carries the marker, so the case is ported
    /// at the normalizer the harness runs on that response message. The provider outcome ends
    /// the response, which is what makes eve's step continue.
    #[test]
    fn normalizes_an_unmarked_provider_call_without_assistant_text() {
        let id = "parallel_search_unmarked";
        let output = json!({ "results": [], "searchId": "search-1" });
        let messages = vec![assistant(vec![
            call(id, "web_search", json!({ "objective": "Search the web." })),
            inline_result(id, "web_search", output.clone()),
        ])];

        let normalized = normalize_provider_tool_history(&messages, &ids(&[id]));

        assert_eq!(
            normalized.messages,
            vec![
                assistant(vec![AssistantContentPart::ToolCall {
                    tool_call_id: id.into(),
                    tool_name: "web_search".into(),
                    input: json!({ "objective": "Search the web." }),
                    provider_executed: Some(false),
                    provider_options: None,
                }]),
                tool(vec![tool_result(id, "web_search", output)]),
            ]
        );
        assert!(normalized.outcome_ends_response);
    }

    /// `harness/tool-loop.test.ts` "continues after provider-executed web_search follows
    /// assistant narration". As for the unmarked case above, eve's mocked response message
    /// lost the call's `providerExecuted` marker, which adam's stream always carries, so the case
    /// is ported at the normalizer: the narration stays on the assistant message ahead of the
    /// call, the result moves to a tool message, and the provider outcome ends the response
    /// (what makes eve's step continue).
    #[test]
    fn continues_after_provider_executed_web_search_follows_assistant_narration() {
        let id = "parallel_search_narrated";
        let output = json!({
            "search_id": "search-1",
            "results": [{ "excerpts": ["Current result"], "title": "Current result", "url": "https://example.com" }],
            "usage": [{ "count": 1, "name": "sku_search" }],
        });
        let messages = vec![assistant(vec![
            text("I will look that up."),
            call(id, "web_search", json!({ "objective": "Search the web." })),
            inline_result(id, "web_search", output.clone()),
        ])];

        let normalized = normalize_provider_tool_history(&messages, &ids(&[id]));

        assert_eq!(
            normalized.messages,
            vec![
                assistant(vec![
                    text("I will look that up."),
                    AssistantContentPart::ToolCall {
                        tool_call_id: id.into(),
                        tool_name: "web_search".into(),
                        input: json!({ "objective": "Search the web." }),
                        provider_executed: Some(false),
                        provider_options: None,
                    },
                ]),
                tool(vec![tool_result(id, "web_search", output)]),
            ]
        );
        assert!(normalized.outcome_ends_response);
    }

    #[test]
    fn groups_consecutive_provider_results_without_changing_their_order() {
        let messages = vec![assistant(vec![
            call("search-1", "web_search", json!({"objective": "First"})),
            call("search-2", "web_search", json!({"objective": "Second"})),
            inline_result("search-2", "web_search", json!({"results": [2]})),
            inline_result("search-1", "web_search", json!({"results": [1]})),
        ])];

        let normalized =
            normalize_provider_tool_history(&messages, &ids(&["search-1", "search-2"]));

        assert_eq!(
            normalized
                .messages
                .iter()
                .map(ModelMessage::role)
                .collect::<Vec<_>>(),
            vec!["assistant", "tool"]
        );
        let ModelMessage::Tool { content, .. } = &normalized.messages[1] else {
            panic!("expected a tool message");
        };
        let result_ids = content
            .iter()
            .map(|part| match part {
                ToolContentPart::ToolResult { tool_call_id, .. } => tool_call_id.as_str(),
                _ => panic!("expected a tool result"),
            })
            .collect::<Vec<_>>();
        assert_eq!(result_ids, vec!["search-2", "search-1"]);
        assert!(normalized.outcome_ends_response);
    }

    #[test]
    fn preserves_native_provider_owned_tool_history() {
        let messages = vec![assistant(vec![
            provider_call("search-1", "web_search", json!({"query": "Current result"})),
            inline_result("search-1", "web_search", json!({"results": []})),
        ])];

        let normalized = normalize_provider_tool_history(&messages, &ids(&["search-1"]));

        assert_eq!(normalized.messages, messages);
        assert!(normalized.outcome_ends_response);
    }

    #[test]
    fn normalizes_provider_owned_results_when_the_turn_also_calls_a_local_tool() {
        let messages = vec![
            assistant(vec![
                provider_call("search-1", "web_search", json!({"query": "Current result"})),
                inline_result("search-1", "web_search", json!({"results": []})),
                call("todo-1", "todo", json!({"todos": []})),
            ]),
            tool(vec![tool_result("todo-1", "todo", json!({"todos": []}))]),
        ];

        let normalized = normalize_provider_tool_history(&messages, &ids(&["search-1"]));

        assert_eq!(
            normalized.messages,
            vec![
                assistant(vec![AssistantContentPart::ToolCall {
                    tool_call_id: "search-1".into(),
                    tool_name: "web_search".into(),
                    input: json!({"query": "Current result"}),
                    provider_executed: Some(false),
                    provider_options: None,
                }]),
                tool(vec![tool_result(
                    "search-1",
                    "web_search",
                    json!({"results": []})
                )]),
                assistant(vec![call("todo-1", "todo", json!({"todos": []}))]),
                tool(vec![tool_result("todo-1", "todo", json!({"todos": []}))]),
            ]
        );
    }

    #[test]
    fn returns_messages_unchanged_when_there_are_no_provider_outcomes() {
        let messages = vec![assistant(vec![text("hello")])];
        let normalized = normalize_provider_tool_history(&messages, &HashSet::new());
        assert_eq!(normalized.messages, messages);
        assert!(!normalized.outcome_ends_response);
    }
}
