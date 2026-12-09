//! `harness/provider-tool-history.ts`.

use crate::session_history::SessionHistory;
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
/// call. Local calls and their approval requests stay together in the final assistant fragment,
/// immediately before their results. Native provider-only pairs remain inline together, but
/// content after their results starts a new assistant message so replay keeps that order.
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
        let mut after_provider_result = false;
        let splits = parts.iter().any(|part| {
            matches!(part, AssistantContentPart::ToolResult { tool_call_id, .. }
                if to_normalize.contains(tool_call_id))
        });
        let local_call_ids: HashSet<&str> = if splits {
            parts
                .iter()
                .filter_map(|part| match part {
                    AssistantContentPart::ToolCall {
                        tool_call_id,
                        provider_executed,
                        ..
                    } if *provider_executed != Some(true)
                        && !to_normalize.contains(tool_call_id) =>
                    {
                        Some(tool_call_id.as_str())
                    }
                    _ => None,
                })
                .collect()
        } else {
            HashSet::new()
        };
        let mut local_parts = Vec::new();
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
                AssistantContentPart::ToolCall { tool_call_id, .. }
                | AssistantContentPart::ToolApprovalRequest { tool_call_id, .. }
                    if local_call_ids.contains(tool_call_id.as_str()) =>
                {
                    // These results follow the whole response, rather than an intermediate
                    // provider result. Preserve the complete native parts and their order.
                    local_parts.push(part.clone());
                }
                other => {
                    if !tool_content.is_empty() {
                        normalized.push(ModelMessage::Tool {
                            content: std::mem::take(&mut tool_content),
                            provider_options: None,
                        });
                    }
                    // Keep parallel native results together; later content starts a new
                    // assistant message rather than replaying ahead of the provider result.
                    if after_provider_result
                        && !matches!(other, AssistantContentPart::ToolResult { .. })
                        && !assistant_content.is_empty()
                    {
                        normalized.push(ModelMessage::Assistant {
                            content: AssistantMessageContent::Parts(std::mem::take(
                                &mut assistant_content,
                            )),
                            provider_options: provider_options.clone(),
                        });
                    }
                    after_provider_result =
                        matches!(other, AssistantContentPart::ToolResult { .. });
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
        if !tool_content.is_empty() {
            normalized.push(ModelMessage::Tool {
                content: tool_content,
                provider_options: None,
            });
        }
        assistant_content.extend(local_parts);
        if !assistant_content.is_empty() {
            normalized.push(ModelMessage::Assistant {
                content: AssistantMessageContent::Parts(assistant_content),
                provider_options: provider_options.clone(),
            });
        }
    }

    NormalizedProviderHistory {
        messages: normalized,
        outcome_ends_response: last_outcome_position >= 0
            && last_outcome_position > last_text_position,
    }
}

/// Native provider calls whose next response must follow the trailing local results.
/// This is message framing, not evidence that a provider operation succeeded or failed.
pub(crate) fn awaited_provider_tool_call_ids(messages: &[ModelMessage]) -> HashSet<String> {
    let index = messages
        .iter()
        .rposition(|message| !matches!(message, ModelMessage::Tool { .. }));
    let Some(index) = index.filter(|index| *index + 1 < messages.len()) else {
        return HashSet::new();
    };
    let ModelMessage::Assistant {
        content: AssistantMessageContent::Parts(parts),
        ..
    } = &messages[index]
    else {
        return HashSet::new();
    };
    let answered = crate::tool_loop::extract_tool_result_call_ids(&messages[index..]);
    parts
        .iter()
        .filter_map(|part| match part {
            AssistantContentPart::ToolCall {
                tool_call_id,
                provider_executed: Some(true),
                ..
            } if !answered.contains(tool_call_id) => Some(tool_call_id.clone()),
            _ => None,
        })
        .collect()
}

pub(crate) fn awaits_provider_tool_result(messages: &[ModelMessage]) -> bool {
    !awaited_provider_tool_call_ids(messages).is_empty()
}

pub(crate) struct RepairedToolHistory {
    pub messages: SessionHistory,
    /// Actual message insertions; owners use these to retain their existing input positions.
    pub insertions: Vec<usize>,
}

/// Close only historical mixed provider calls that can no longer open the next response.
/// Actual results and pending approvals remain authoritative. This pure history repair never
/// executes a tool or publishes an action settlement (an abandoned attempt has its own owner).
pub(crate) fn repair_deferred_provider_calls(
    messages: impl Into<SessionHistory>,
    ends_request: bool,
) -> RepairedToolHistory {
    let messages = messages.into();
    let answered = crate::tool_loop::extract_tool_result_call_ids(&messages);
    let awaited = if ends_request {
        awaited_provider_tool_call_ids(&messages)
    } else {
        HashSet::new()
    };
    let asked: HashSet<_> = messages
        .iter()
        .filter_map(|message| match message {
            ModelMessage::Assistant {
                content: AssistantMessageContent::Parts(parts),
                ..
            } => Some(parts),
            _ => None,
        })
        .flatten()
        .filter_map(|part| match part {
            AssistantContentPart::ToolApprovalRequest { tool_call_id, .. } => {
                Some(tool_call_id.clone())
            }
            _ => None,
        })
        .collect();
    // An ambiguous repeated ID cannot select one historical operation for repair.
    let mut seen = HashSet::new();
    let mut repeated = HashSet::new();
    for message in &messages {
        if let ModelMessage::Assistant {
            content: AssistantMessageContent::Parts(parts),
            ..
        } = message
        {
            for part in parts {
                if let AssistantContentPart::ToolCall { tool_call_id, .. } = part
                    && !seen.insert(tool_call_id.clone())
                {
                    repeated.insert(tool_call_id.clone());
                }
            }
        }
    }
    let mut repaired = messages.clone();
    let mut insertions = Vec::new();
    let mut index = 0;
    while index < repaired.len() {
        let ModelMessage::Assistant {
            content: AssistantMessageContent::Parts(parts),
            ..
        } = &repaired[index]
        else {
            index += 1;
            continue;
        };
        let mut parts = parts.clone();
        let has_local = parts.iter().any(|part| matches!(part, AssistantContentPart::ToolCall { provider_executed, .. } if *provider_executed != Some(true)));
        let mut results = Vec::new();
        if has_local {
            for part in &mut parts {
                let AssistantContentPart::ToolCall {
                    tool_call_id,
                    tool_name,
                    provider_executed: Some(provider_executed),
                    provider_options,
                    ..
                } = part
                else {
                    continue;
                };
                let parent_answered = provider_options
                    .as_ref()
                    .and_then(|options| options.get("anthropic"))
                    .and_then(|options| options.get("caller"))
                    .and_then(|caller| caller.get("toolId"))
                    .and_then(|id| id.as_str())
                    .is_some_and(|id| answered.contains(id));
                if !*provider_executed
                    || answered.contains(tool_call_id)
                    || repeated.contains(tool_call_id)
                    || awaited.contains(tool_call_id)
                    || asked.contains(tool_call_id)
                    || parent_answered
                {
                    continue;
                }
                *provider_executed = false;
                results.push(ToolContentPart::ToolResult {
                    tool_call_id: tool_call_id.clone(), tool_name: tool_name.clone(),
                    output: adam_protocol::ToolResultOutput::ErrorText { value: "The previous attempt ended without a recorded result; execution outcome is unknown; verify external state before repeating side effects.".into() },
                    provider_options: None,
                });
            }
        }
        if !results.is_empty() {
            if let Some(ModelMessage::Assistant { content, .. }) = repaired.get_mut(index) {
                *content = AssistantMessageContent::Parts(parts);
            }
            match repaired.get_mut(index + 1) {
                Some(ModelMessage::Tool { content, .. }) => content.extend(results),
                _ => {
                    repaired.insert(
                        index + 1,
                        ModelMessage::Tool {
                            content: results,
                            provider_options: None,
                        },
                    );
                    insertions.push(index + 1);
                }
            }
        }
        index += 1;
    }
    RepairedToolHistory {
        messages: repaired,
        insertions,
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
    fn starts_a_new_assistant_fragment_after_consecutive_native_provider_results() {
        for parallel in [false, true] {
            let mut before = vec![
                text("I will search."),
                provider_call("search-1", "web_search", json!({"query":"First"})),
            ];
            if parallel {
                before.push(provider_call(
                    "search-2",
                    "web_search",
                    json!({"query":"Second"}),
                ));
            }
            before.push(inline_result(
                "search-1",
                "web_search",
                json!({"results":[1]}),
            ));
            if parallel {
                before.push(inline_result(
                    "search-2",
                    "web_search",
                    json!({"results":[2]}),
                ));
            }
            let after = vec![
                AssistantContentPart::Reasoning {
                    text: "The results agree.".into(),
                    provider_options: Some(
                        serde_json::from_value(
                            json!({"anthropic":{"signature":"fixture-signature"}}),
                        )
                        .unwrap(),
                    ),
                },
                text("Here is the answer."),
            ];
            let options =
                Some(serde_json::from_value(json!({"fixture":{"preserved":true}})).unwrap());
            let messages = vec![ModelMessage::Assistant {
                content: AssistantMessageContent::Parts(
                    before.iter().chain(&after).cloned().collect(),
                ),
                provider_options: options.clone(),
            }];
            let normalized =
                normalize_provider_tool_history(&messages, &ids(&["search-1", "search-2"]));
            assert_eq!(
                normalized.messages,
                vec![
                    ModelMessage::Assistant {
                        content: AssistantMessageContent::Parts(before),
                        provider_options: options.clone()
                    },
                    ModelMessage::Assistant {
                        content: AssistantMessageContent::Parts(after),
                        provider_options: options
                    },
                ]
            );
            assert!(!normalized.outcome_ends_response);
        }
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
    fn keeps_local_calls_and_approvals_after_later_provider_results() {
        let local = AssistantContentPart::ToolCall {
            tool_call_id: "fetch-1".into(),
            tool_name: "web_fetch".into(),
            input: json!({"url":"https://example.com/first"}),
            provider_executed: Some(false),
            provider_options: Some(
                json!({"fixture":{"call":"retained"}})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
        };
        let approval = AssistantContentPart::ToolApprovalRequest {
            approval_id: "approval-fetch-1".into(),
            tool_call_id: "fetch-1".into(),
            is_automatic: Some(false),
        };
        let second_local = call(
            "fetch-2",
            "web_fetch",
            json!({"url":"https://example.com/second"}),
        );
        let automatic = AssistantContentPart::ToolApprovalRequest {
            approval_id: "approval-fetch-2".into(),
            tool_call_id: "fetch-2".into(),
            is_automatic: Some(true),
        };
        for after in [vec![], vec![text("After the second result.")]] {
            let mut content = vec![
                text("Before the first result."),
                provider_call("search-1", "web_search", json!({"query":"First"})),
                inline_result("search-1", "web_search", json!({"results":[1]})),
                local.clone(),
                approval.clone(),
                text("Between the results."),
                provider_call("search-2", "web_search", json!({"query":"Second"})),
                inline_result("search-2", "web_search", json!({"results":[2]})),
                second_local.clone(),
                automatic.clone(),
            ];
            content.extend(after.clone());
            let local_results = tool(vec![
                tool_result("fetch-1", "web_fetch", json!("First page")),
                tool_result("fetch-2", "web_fetch", json!("Second page")),
            ]);
            let message_options = Some(
                json!({"fixture":{"message":"retained"}})
                    .as_object()
                    .unwrap()
                    .clone(),
            );
            let messages = vec![
                ModelMessage::Assistant {
                    content: AssistantMessageContent::Parts(content),
                    provider_options: message_options.clone(),
                },
                local_results.clone(),
            ];
            let marked_assistant = |parts| ModelMessage::Assistant {
                content: AssistantMessageContent::Parts(parts),
                provider_options: message_options.clone(),
            };
            let unmarked = |id, query| AssistantContentPart::ToolCall {
                tool_call_id: id,
                tool_name: "web_search".into(),
                input: json!({"query":query}),
                provider_executed: Some(false),
                provider_options: None,
            };
            let mut final_parts = after.clone();
            final_parts.extend([
                local.clone(),
                approval.clone(),
                second_local.clone(),
                automatic.clone(),
            ]);
            let normalized =
                normalize_provider_tool_history(&messages, &ids(&["search-1", "search-2"]));
            assert_eq!(
                normalized.messages,
                vec![
                    marked_assistant(vec![
                        text("Before the first result."),
                        unmarked("search-1".into(), "First")
                    ]),
                    tool(vec![tool_result(
                        "search-1",
                        "web_search",
                        json!({"results":[1]})
                    )]),
                    marked_assistant(vec![
                        text("Between the results."),
                        unmarked("search-2".into(), "Second")
                    ]),
                    tool(vec![tool_result(
                        "search-2",
                        "web_search",
                        json!({"results":[2]})
                    )]),
                    marked_assistant(final_parts),
                    local_results,
                ]
            );
            assert_eq!(
                normalized.outcome_ends_response,
                after.is_empty(),
                "Original text/result positions decide continuation."
            );
        }
    }

    #[test]
    fn leaves_local_parts_and_native_provider_pairs_unchanged_without_a_split() {
        let messages = vec![
            assistant(vec![
                provider_call("search-1", "web_search", json!({"query":"First"})),
                inline_result("search-1", "web_search", json!({"results":[]})),
            ]),
            assistant(vec![
                call("fetch-1", "web_fetch", json!({"url":"https://example.com"})),
                AssistantContentPart::ToolApprovalRequest {
                    approval_id: "approval-fetch-1".into(),
                    tool_call_id: "fetch-1".into(),
                    is_automatic: None,
                },
                text("Waiting for the page."),
            ]),
            tool(vec![tool_result("fetch-1", "web_fetch", json!("Page"))]),
        ];
        let normalized = normalize_provider_tool_history(&messages, &ids(&["search-1"]));
        assert_eq!(normalized.messages, messages);
        assert!(!normalized.outcome_ends_response);
    }

    #[test]
    fn returns_messages_unchanged_when_there_are_no_provider_outcomes() {
        let messages = vec![assistant(vec![text("hello")])];
        let normalized = normalize_provider_tool_history(&messages, &HashSet::new());
        assert_eq!(normalized.messages, messages);
        assert!(!normalized.outcome_ends_response);
    }
}

#[cfg(test)]
#[path = "provider_tool_history/deferred_tests.rs"]
mod deferred_tests;
