//! Input request extraction from step content and history (`harness/input-extraction.ts`).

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
