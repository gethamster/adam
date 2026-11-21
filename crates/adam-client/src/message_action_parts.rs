//! Normalizes runtime action requests/results into UI tool descriptors (`client/message-action-parts.ts`).

use adam_protocol::action_types::{RuntimeActionRequest, RuntimeActionResult};
use adam_protocol::input::InputRequest;

use crate::message_reducer_types::{
    EveDynamicToolPart, EveInputOption, EveMessageInputRequest, EveMessageToolMetadata,
    EveToolMetadataInner, ToolMetadataKind,
};

/// Normalized tool descriptor derived from a runtime action request or result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActionDescriptor {
    pub kind: ToolMetadataKind,
    pub name: String,
    pub tool_name: String,
}

/// Projects a runtime input request onto its UI-facing subset.
pub fn to_message_input_request(request: &InputRequest) -> EveMessageInputRequest {
    EveMessageInputRequest {
        allow_freeform: request.allow_freeform,
        display: request.display.map(|d| match d {
            adam_protocol::input::InputDisplay::Confirmation => "confirmation".to_string(),
            adam_protocol::input::InputDisplay::Select => "select".to_string(),
            adam_protocol::input::InputDisplay::Text => "text".to_string(),
        }),
        kind: request.kind,
        options: request.options.as_ref().map(|options| {
            options
                .iter()
                .map(|o| EveInputOption {
                    description: o.description.clone(),
                    id: o.id.clone(),
                    label: o.label.clone(),
                    style: o.style.map(|s| match s {
                        adam_protocol::input::InputOptionStyle::Primary => "primary".to_string(),
                        adam_protocol::input::InputOptionStyle::Danger => "danger".to_string(),
                        adam_protocol::input::InputOptionStyle::Default => "default".to_string(),
                    }),
                })
                .collect()
        }),
        prompt: request.prompt.clone(),
        request_id: request.request_id.clone(),
    }
}

/// Builds tool metadata for a freshly projected tool part.
pub fn create_tool_metadata(
    descriptor: &ActionDescriptor,
    input_request: Option<EveMessageInputRequest>,
) -> EveMessageToolMetadata {
    EveMessageToolMetadata {
        eve: Some(EveToolMetadataInner {
            task_id: None,
            input_request,
            input_response: None,
            kind: descriptor.kind,
            name: descriptor.name.clone(),
        }),
    }
}

/// Merges freshly derived tool metadata over any metadata already attached to a tool part.
pub fn merge_tool_metadata(
    current: Option<&EveMessageToolMetadata>,
    next: EveMessageToolMetadata,
) -> EveMessageToolMetadata {
    let current_inner = current.and_then(|c| c.eve.as_ref());
    let next_inner = next.eve;
    let kind = next_inner
        .as_ref()
        .map(|n| n.kind)
        .or(current_inner.map(|c| c.kind))
        .unwrap_or(ToolMetadataKind::Unknown);
    let name = next_inner
        .as_ref()
        .map(|n| n.name.clone())
        .or_else(|| current_inner.map(|c| c.name.clone()))
        .unwrap_or_else(|| "unknown".to_string());
    let input_request = next_inner
        .as_ref()
        .and_then(|n| n.input_request.clone())
        .or_else(|| current_inner.and_then(|c| c.input_request.clone()));
    let input_response = next_inner
        .as_ref()
        .and_then(|n| n.input_response.clone())
        .or_else(|| current_inner.and_then(|c| c.input_response.clone()));
    EveMessageToolMetadata {
        eve: Some(EveToolMetadataInner {
            task_id: next_inner
                .as_ref()
                .and_then(|next| next.task_id.clone())
                .or_else(|| current_inner.and_then(|current| current.task_id.clone())),
            input_request,
            input_response,
            kind,
            name,
        }),
    }
}

/// Derives the approved-approval descriptor a resolved tool result carries forward.
pub fn approved_approval(
    part: Option<&EveDynamicToolPart>,
) -> Option<crate::message_reducer_types::ToolApproval> {
    let approval = part?.approval()?;
    Some(crate::message_reducer_types::ToolApproval {
        id: approval.id.clone(),
        approved: Some(true),
        reason: approval.reason.clone(),
        is_automatic: approval.is_automatic,
    })
}

/// Maps a runtime action request onto its normalized tool descriptor.
pub fn normalize_action_request(action: &RuntimeActionRequest) -> ActionDescriptor {
    match action {
        RuntimeActionRequest::LoadSkill { .. } => ActionDescriptor {
            kind: ToolMetadataKind::LoadSkill,
            name: "load_skill".into(),
            tool_name: "eve:load-skill".into(),
        },
        RuntimeActionRequest::ToolCall { tool_name, .. }
        | RuntimeActionRequest::WorkflowToolCall { tool_name, .. } => ActionDescriptor {
            kind: ToolMetadataKind::ToolCall,
            name: tool_name.clone(),
            tool_name: tool_name.clone(),
        },
        RuntimeActionRequest::SubagentCall { subagent_name, .. } => ActionDescriptor {
            kind: ToolMetadataKind::SubagentCall,
            name: subagent_name.clone(),
            tool_name: format!("eve:subagent:{subagent_name}"),
        },
        RuntimeActionRequest::RemoteAgentCall {
            remote_agent_name, ..
        } => ActionDescriptor {
            kind: ToolMetadataKind::SubagentCall,
            name: remote_agent_name.clone(),
            tool_name: format!("eve:subagent:{remote_agent_name}"),
        },
    }
}

/// Maps a runtime action result onto its normalized tool descriptor.
pub fn normalize_action_result(result: &RuntimeActionResult) -> ActionDescriptor {
    match result {
        RuntimeActionResult::LoadSkillResult(r) => ActionDescriptor {
            kind: ToolMetadataKind::LoadSkill,
            name: r.name.clone().unwrap_or_else(|| "load_skill".to_string()),
            tool_name: "eve:load-skill".into(),
        },
        RuntimeActionResult::ToolResult(r) => ActionDescriptor {
            kind: ToolMetadataKind::ToolCall,
            name: r.tool_name.clone(),
            tool_name: r.tool_name.clone(),
        },
        RuntimeActionResult::SubagentResult(r) => {
            let name = r.subagent_name().to_string();
            ActionDescriptor {
                kind: ToolMetadataKind::SubagentCall,
                tool_name: format!("eve:subagent:{name}"),
                name,
            }
        }
    }
}

/// Best-effort string rendering of an unknown tool output for error display.
pub fn stringify_unknown(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(s) => s.clone(),
        other => serde_json::to_string(other).unwrap_or_else(|_| "Action failed.".to_string()),
    }
}
