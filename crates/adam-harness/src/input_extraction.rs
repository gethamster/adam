//! Input request extraction from step content and history (`harness/input-extraction.ts`).
//!
//! `harness/input-extraction.integration.test.ts` is **adapted** (no dedicated adam port): its 3
//! cases drive the real `ai` package's `generateText`/`toolApproval` automatic-approval feature
//! end to end and assert the content shapes it produces are filtered correctly. adam has no `ai`
//! package dependency and never wraps that AI SDK feature; the same filtering semantics are
//! covered directly against this module's own types below. By eve title:
//! - "keeps automatic approval records out of the human input queue" and "keeps automatic denial
//!   records out of the human input queue": `skips_automatic_approval_decisions` (the filter keys
//!   only on `is_automatic`, not on the approve/deny outcome, so one test covers both).
//! - "continues to queue unresolved user approval requests":
//!   `extracts_an_approval_request_from_a_sibling_tool_call`.

use std::collections::{HashMap, HashSet};

use adam_definitions::tool::RequestInputKind;
use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, InputDisplay, InputOption, InputRequest,
    InputRequestKind, JsonValue, ModelMessage,
};

use crate::error::HarnessResult;
use crate::execute_tool::PreparedToolHandling;
use crate::step_hooks::{StepContentPart, StepToolCall};
use crate::tool_call_action::create_runtime_tool_call_action_from_tool_call;
use crate::types::HarnessToolMap;

/// A tool call descriptor as persisted in history or produced by the step.
#[derive(Clone, Debug, PartialEq)]
struct ToolCallDescriptor {
    input: JsonValue,
    tool_call_id: String,
    tool_name: String,
}

#[derive(Clone, Debug, PartialEq)]
struct ApprovalRequestDescriptor {
    approval_id: String,
    is_automatic: Option<bool>,
    tool_call_id: Option<String>,
}

/// Extracts question input requests from tool calls that target the `ask_question` tool.
pub fn extract_question_input_requests(
    tool_calls: &[StepToolCall],
    excluded_call_ids: &HashSet<String>,
    tools: &HarnessToolMap,
) -> HarnessResult<Vec<InputRequest>> {
    let descriptors: Vec<ToolCallDescriptor> = tool_calls
        .iter()
        .map(|call| ToolCallDescriptor {
            input: call.input.clone(),
            tool_call_id: call.tool_call_id.clone(),
            tool_name: call.tool_name.clone(),
        })
        .collect();
    extract_question_requests(&descriptors, excluded_call_ids, tools)
}

fn extract_question_requests(
    tool_calls: &[ToolCallDescriptor],
    excluded_call_ids: &HashSet<String>,
    tools: &HarnessToolMap,
) -> HarnessResult<Vec<InputRequest>> {
    let mut requests = Vec::new();
    for tool_call in tool_calls {
        let is_question = matches!(
            tools
                .get(&tool_call.tool_name)
                .and_then(|tool| tool.handling()),
            Some(PreparedToolHandling::RequestInput {
                request: RequestInputKind::Question
            })
        );
        if !is_question || excluded_call_ids.contains(&tool_call.tool_call_id) {
            continue;
        }
        let action = create_runtime_tool_call_action_from_tool_call(
            &tool_call.tool_call_id,
            &tool_call.tool_name,
            &tool_call.input,
        )?;
        let prompt = action
            .input
            .get("prompt")
            .map(|value| match value {
                JsonValue::String(text) => text.clone(),
                other => other.to_string(),
            })
            .unwrap_or_else(|| "undefined".into());
        let allow_freeform = action
            .input
            .get("allowFreeform")
            .and_then(JsonValue::as_bool);
        let options: Option<Vec<InputOption>> = action
            .input
            .get("options")
            .and_then(|value| serde_json::from_value(value.clone()).ok());
        let request_id = action.call_id.clone();
        requests.push(InputRequest {
            action,
            allow_freeform,
            display: Some(if options.is_some() {
                InputDisplay::Select
            } else {
                InputDisplay::Text
            }),
            kind: InputRequestKind::Question,
            options,
            prompt,
            request_id,
        });
    }
    Ok(requests)
}

/// Extracts tool approval input requests from step content parts that contain
/// `tool-approval-request` entries.
pub fn extract_tool_approval_input_requests(
    content: &[StepContentPart],
    excluded_call_ids: Option<&HashSet<String>>,
) -> HarnessResult<Vec<InputRequest>> {
    let mut tool_calls = HashMap::new();
    let mut approvals = Vec::new();
    for part in content {
        match part {
            StepContentPart::ToolCall(call) => {
                tool_calls.insert(
                    call.tool_call_id.clone(),
                    ToolCallDescriptor {
                        input: call.input.clone(),
                        tool_call_id: call.tool_call_id.clone(),
                        tool_name: call.tool_name.clone(),
                    },
                );
            }
            StepContentPart::ToolApprovalRequest {
                approval_id,
                tool_call_id,
                is_automatic,
            } => approvals.push(ApprovalRequestDescriptor {
                approval_id: approval_id.clone(),
                is_automatic: *is_automatic,
                tool_call_id: Some(tool_call_id.clone()),
            }),
            _ => {}
        }
    }
    extract_approval_requests(&tool_calls, &approvals, excluded_call_ids, None)
}

fn extract_approval_requests(
    tool_calls_by_id: &HashMap<String, ToolCallDescriptor>,
    approvals: &[ApprovalRequestDescriptor],
    excluded_call_ids: Option<&HashSet<String>>,
    included_request_ids: Option<&HashSet<String>>,
) -> HarnessResult<Vec<InputRequest>> {
    let mut requests = Vec::new();
    for approval in approvals {
        if let Some(included) = included_request_ids
            && !included.contains(&approval.approval_id)
        {
            continue;
        }
        // Automatic decisions are request/response pairs for history; only unresolved
        // requests become eve input.
        if approval.is_automatic == Some(true) {
            continue;
        }
        let Some(tool_call) = approval
            .tool_call_id
            .as_ref()
            .and_then(|id| tool_calls_by_id.get(id))
        else {
            continue;
        };
        if excluded_call_ids.is_some_and(|excluded| excluded.contains(&tool_call.tool_call_id)) {
            continue;
        }
        requests.push(InputRequest {
            action: create_runtime_tool_call_action_from_tool_call(
                &tool_call.tool_call_id,
                &tool_call.tool_name,
                &tool_call.input,
            )?,
            allow_freeform: Some(false),
            display: Some(InputDisplay::Confirmation),
            kind: InputRequestKind::ToolApproval,
            options: Some(vec![
                InputOption {
                    description: None,
                    id: "approve".into(),
                    label: "Approve".into(),
                    style: None,
                },
                InputOption {
                    description: None,
                    id: "cancel".into(),
                    label: "Cancel".into(),
                    style: None,
                },
            ]),
            prompt: format!("Approve tool call: {}", tool_call.tool_name),
            request_id: approval.approval_id.clone(),
        });
    }
    Ok(requests)
}

/// Recovers request metadata for submitted input response ids from model history. The newest
/// occurrence wins.
pub fn extract_historical_input_requests(
    history: &[ModelMessage],
    request_ids: &HashSet<String>,
    tools: &HarnessToolMap,
) -> HarnessResult<HashMap<String, InputRequest>> {
    let mut requests: HashMap<String, InputRequest> = HashMap::new();
    for message in history.iter().rev() {
        let ModelMessage::Assistant {
            content: AssistantMessageContent::Parts(parts),
            ..
        } = message
        else {
            continue;
        };
        let mut tool_calls_by_id = HashMap::new();
        let mut matching_calls = Vec::new();
        let mut approvals = Vec::new();
        for part in parts {
            match part {
                AssistantContentPart::ToolCall {
                    tool_call_id,
                    tool_name,
                    input,
                    ..
                } => {
                    let descriptor = ToolCallDescriptor {
                        input: input.clone(),
                        tool_call_id: tool_call_id.clone(),
                        tool_name: tool_name.clone(),
                    };
                    if request_ids.contains(tool_call_id) {
                        matching_calls.push(descriptor.clone());
                    }
                    tool_calls_by_id.insert(tool_call_id.clone(), descriptor);
                }
                AssistantContentPart::ToolApprovalRequest {
                    approval_id,
                    tool_call_id,
                    is_automatic,
                } => approvals.push(ApprovalRequestDescriptor {
                    approval_id: approval_id.clone(),
                    is_automatic: *is_automatic,
                    tool_call_id: Some(tool_call_id.clone()),
                }),
                _ => {}
            }
        }
        let mut candidates = extract_question_requests(&matching_calls, &HashSet::new(), tools)?;
        candidates.extend(extract_approval_requests(
            &tool_calls_by_id,
            &approvals,
            None,
            Some(request_ids),
        )?);
        for request in candidates {
            if !request_ids.contains(&request.request_id)
                || requests.contains_key(&request.request_id)
            {
                continue;
            }
            requests.insert(request.request_id.clone(), request);
        }
        if requests.len() == request_ids.len() {
            break;
        }
    }
    Ok(requests)
}

#[cfg(test)]
mod tests {
    //! Port of `harness/input-extraction.test.ts`.
    //!
    //! eve's AI SDK `tool-approval-request` part may carry a nested `toolCall`; adam's
    //! [`StepContentPart::ToolApprovalRequest`] only carries the sibling `toolCallId`, so the
    //! nested-descriptor case has no adam counterpart.

    use super::*;
    use crate::execute_tool::{HarnessToolDefinition, PreparedToolBehavior};
    use adam_definitions::tool::ToolAvailabilityCondition;
    use serde_json::json;

    fn question_tools() -> HarnessToolMap {
        let mut tools = HarnessToolMap::new();
        let mut definition =
            HarnessToolDefinition::new("ask_question", "Ask a question.", serde_json::Map::new());
        definition.behavior = Some(PreparedToolBehavior {
            availability: vec![ToolAvailabilityCondition::RequiresRequestInput],
            handling: Some(PreparedToolHandling::RequestInput {
                request: RequestInputKind::Question,
            }),
            presentation: None,
        });
        tools.insert("ask_question".into(), definition);
        tools
    }

    fn tool_call(tool_call_id: &str, tool_name: &str, input: JsonValue) -> StepToolCall {
        StepToolCall {
            tool_call_id: tool_call_id.into(),
            tool_name: tool_name.into(),
            input,
            raw_input: None,
            provider_executed: false,
            invalid: None,
            dynamic: false,
            provider_metadata: None,
        }
    }

    fn approval_part(
        approval_id: &str,
        tool_call_id: &str,
        is_automatic: Option<bool>,
    ) -> StepContentPart {
        StepContentPart::ToolApprovalRequest {
            approval_id: approval_id.into(),
            tool_call_id: tool_call_id.into(),
            is_automatic,
        }
    }

    fn approve_options() -> Vec<InputOption> {
        vec![
            InputOption {
                description: None,
                id: "approve".into(),
                label: "Approve".into(),
                style: None,
            },
            InputOption {
                description: None,
                id: "cancel".into(),
                label: "Cancel".into(),
                style: None,
            },
        ]
    }

    #[test]
    fn extracts_a_question_request_from_an_ask_question_tool_call() {
        let result = extract_question_input_requests(
            &[tool_call(
                "call-1",
                "ask_question",
                json!({ "options": [{ "id": "yes", "label": "Approve" }], "prompt": "Continue?" }),
            )],
            &HashSet::new(),
            &question_tools(),
        )
        .expect("extracts");

        assert_eq!(
            result,
            vec![InputRequest {
                action: adam_protocol::ToolCallActionRequest {
                    parent_call_id: None,
                    call_id: "call-1".into(),
                    input: json!({
                        "options": [{ "id": "yes", "label": "Approve" }],
                        "prompt": "Continue?",
                    })
                    .as_object()
                    .cloned()
                    .expect("object"),
                    kind: Default::default(),
                    tool_name: "ask_question".into(),
                },
                allow_freeform: None,
                display: Some(InputDisplay::Select),
                kind: InputRequestKind::Question,
                options: Some(vec![InputOption {
                    description: None,
                    id: "yes".into(),
                    label: "Approve".into(),
                    style: None,
                }]),
                prompt: "Continue?".into(),
                request_id: "call-1".into(),
            }]
        );
    }

    #[test]
    fn includes_allow_freeform_when_present_in_the_tool_input() {
        let result = extract_question_input_requests(
            &[tool_call(
                "call-1",
                "ask_question",
                json!({ "allowFreeform": true, "prompt": "What do you want?" }),
            )],
            &HashSet::new(),
            &question_tools(),
        )
        .expect("extracts");

        assert_eq!(result[0].allow_freeform, Some(true));
        assert_eq!(result[0].display, Some(InputDisplay::Text));
    }

    #[test]
    fn skips_non_ask_question_tool_calls() {
        let result = extract_question_input_requests(
            &[tool_call("call-1", "add", json!({ "a": 1 }))],
            &HashSet::new(),
            &question_tools(),
        )
        .expect("extracts");

        assert_eq!(result, Vec::new());
    }

    #[test]
    fn skips_tool_calls_present_in_the_excluded_set() {
        let result = extract_question_input_requests(
            &[tool_call(
                "call-1",
                "ask_question",
                json!({ "prompt": "Continue?" }),
            )],
            &HashSet::from(["call-1".to_string()]),
            &question_tools(),
        )
        .expect("extracts");

        assert_eq!(result, Vec::new());
    }

    #[test]
    fn extracts_an_approval_request_from_a_sibling_tool_call() {
        let result = extract_tool_approval_input_requests(
            &[
                StepContentPart::ToolCall(tool_call(
                    "call-1",
                    "bash",
                    json!({ "command": "rm -rf /tmp" }),
                )),
                approval_part("approval-1", "call-1", None),
            ],
            None,
        )
        .expect("extracts");

        assert_eq!(
            result,
            vec![InputRequest {
                action: adam_protocol::ToolCallActionRequest {
                    parent_call_id: None,
                    call_id: "call-1".into(),
                    input: json!({ "command": "rm -rf /tmp" })
                        .as_object()
                        .cloned()
                        .expect("object"),
                    kind: Default::default(),
                    tool_name: "bash".into(),
                },
                allow_freeform: Some(false),
                display: Some(InputDisplay::Confirmation),
                kind: InputRequestKind::ToolApproval,
                options: Some(approve_options()),
                prompt: "Approve tool call: bash".into(),
                request_id: "approval-1".into(),
            }]
        );
    }

    #[test]
    fn skips_automatic_approval_decisions() {
        let result = extract_tool_approval_input_requests(
            &[
                StepContentPart::ToolCall(tool_call(
                    "call-1",
                    "bash",
                    json!({ "command": "rm -rf /tmp" }),
                )),
                approval_part("approval-1", "call-1", Some(true)),
            ],
            None,
        )
        .expect("extracts");

        assert_eq!(result, Vec::new());
    }

    #[test]
    fn skips_approval_requests_without_matching_tool_call_data() {
        let result = extract_tool_approval_input_requests(
            &[approval_part("approval-1", "missing-call", None)],
            None,
        )
        .expect("extracts");

        assert_eq!(result, Vec::new());
    }

    #[test]
    fn skips_approval_requests_for_excluded_tool_calls_before_parsing_input() {
        let excluded = HashSet::from(["call-1".to_string()]);
        let result = extract_tool_approval_input_requests(
            &[
                StepContentPart::ToolCall(tool_call("call-1", "bash", json!([]))),
                approval_part("approval-1", "call-1", None),
            ],
            Some(&excluded),
        )
        .expect("extracts");

        assert_eq!(result, Vec::new());
    }

    #[test]
    fn skips_non_approval_content_parts() {
        let result = extract_tool_approval_input_requests(
            &[
                StepContentPart::Text {
                    text: "Some text.".into(),
                },
                StepContentPart::ToolCall(tool_call("call-1", "add", json!({}))),
            ],
            None,
        )
        .expect("extracts");

        assert_eq!(result, Vec::new());
    }

    #[test]
    fn returns_an_empty_array_for_empty_content() {
        assert_eq!(
            extract_tool_approval_input_requests(&[], None).expect("extracts"),
            Vec::new()
        );
    }
}
