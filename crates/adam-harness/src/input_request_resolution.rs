//! `harness/input-request-resolution.ts`.

use adam_protocol::{InputRequest, InputResolutionOutcome, InputResponse};
use serde::{Deserialize, Serialize};

use crate::input_request_class::is_approval_request;
use crate::pending_input_batches::PendingInputBatchEvent;

pub const IGNORED_INPUT_REASON: &str = "Ignored because the user continued without responding.";
pub const TOOL_EXECUTION_DENIED_MESSAGE: &str = "Tool execution was denied.";
const TOOL_EXECUTION_INVALID_APPROVAL_MESSAGE: &str = "Invalid approval response.";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedInput {
    pub outcome: InputResolutionOutcome,
    pub request: InputRequest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response: Option<InputResponse>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedInputBatch {
    pub event: PendingInputBatchEvent,
    pub inputs: Vec<ResolvedInput>,
}

pub fn build_resolved_input_batch(
    event: Option<&PendingInputBatchEvent>,
    requests: &[InputRequest],
    responses: &[InputResponse],
) -> Option<ResolvedInputBatch> {
    let event = event?.clone();
    let inputs = requests
        .iter()
        .map(|request| {
            let response = responses
                .iter()
                .find(|response| response.request_id == request.request_id)
                .cloned();
            let outcome = if is_approval_request(request) {
                resolve_approval_outcome(response.as_ref()).status
            } else if response.is_none() {
                InputResolutionOutcome::Ignored
            } else {
                InputResolutionOutcome::Answered
            };
            ResolvedInput {
                outcome,
                request: request.clone(),
                response,
            }
        })
        .collect();
    Some(ResolvedInputBatch { event, inputs })
}

#[derive(Clone, Debug, PartialEq)]
pub struct ApprovalOutcome {
    pub approved: bool,
    pub reason: Option<String>,
    pub status: InputResolutionOutcome,
}

pub fn resolve_approval_outcome(response: Option<&InputResponse>) -> ApprovalOutcome {
    let Some(response) = response else {
        return ApprovalOutcome {
            approved: false,
            reason: Some(IGNORED_INPUT_REASON.into()),
            status: InputResolutionOutcome::Ignored,
        };
    };
    match response.option_id.as_deref() {
        Some("approve") => ApprovalOutcome {
            approved: true,
            reason: None,
            status: InputResolutionOutcome::Approved,
        },
        // ACP uses "deny" while harness-owned approval prompts use "cancel".
        Some("cancel") | Some("deny") => ApprovalOutcome {
            approved: false,
            reason: Some(TOOL_EXECUTION_DENIED_MESSAGE.into()),
            status: InputResolutionOutcome::Denied,
        },
        _ => ApprovalOutcome {
            approved: false,
            reason: Some(TOOL_EXECUTION_INVALID_APPROVAL_MESSAGE.into()),
            status: InputResolutionOutcome::Invalid,
        },
    }
}
