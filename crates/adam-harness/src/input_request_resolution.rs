//! `harness/input-request-resolution.ts`.

use adam_protocol::{InputRequest, InputResolutionOutcome, InputResponse};
use serde::{Deserialize, Serialize};

use crate::input_request_class::is_approval_request;
use crate::pending_input_batches::PendingInputBatchEvent;

pub const IGNORED_INPUT_REASON: &str = "Ignored because the user continued without responding.";
pub const TOOL_EXECUTION_DENIED_MESSAGE: &str = "Tool execution was denied.";
pub(crate) const TOOL_UNAVAILABLE_MESSAGE: &str =
    "The tool this approval was for is no longer available, so the call won't run.";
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
    /// Native-only private carry from the exact pending batch; never an emitted/public field.
    #[serde(skip)]
    pub workflow_calls:
        std::collections::BTreeMap<String, crate::workflow_admission::WorkflowCallDraft>,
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
    Some(ResolvedInputBatch {
        event,
        inputs,
        workflow_calls: Default::default(),
    })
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
            reason: Some(
                response
                    .text
                    .as_deref()
                    .map(str::trim)
                    .filter(|note| !note.is_empty())
                    .map_or_else(
                        || TOOL_EXECUTION_DENIED_MESSAGE.into(),
                        |note| {
                            format!(
                                "{TOOL_EXECUTION_DENIED_MESSAGE} The person who denied it wrote: {}",
                                serde_json::Value::String(note.into())
                            )
                        },
                    ),
            ),
            status: InputResolutionOutcome::Denied,
        },
        _ => ApprovalOutcome {
            approved: false,
            reason: Some(TOOL_EXECUTION_INVALID_APPROVAL_MESSAGE.into()),
            status: InputResolutionOutcome::Invalid,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn denial_notes_are_trimmed_quoted_and_attributed_for_both_cancel_forms() {
        for option in ["cancel", "deny"] {
            let response = InputResponse {
                option_id: Some(option.into()),
                request_id: "approval-1".into(),
                text: Some(" \nUse \"review\" first.\nDo not publish. 🦀 \t".into()),
            };
            let outcome = resolve_approval_outcome(Some(&response));
            assert!(!outcome.approved);
            assert_eq!(outcome.status, InputResolutionOutcome::Denied);
            assert_eq!(
                outcome.reason.as_deref(),
                Some(
                    "Tool execution was denied. The person who denied it wrote: \"Use \\\"review\\\" first.\\nDo not publish. 🦀\""
                )
            );
        }
    }

    #[test]
    fn empty_notes_and_non_denial_responses_keep_their_existing_outcomes() {
        for text in [None, Some(""), Some(" \n\t")] {
            let response = InputResponse {
                option_id: Some("cancel".into()),
                request_id: "approval-1".into(),
                text: text.map(Into::into),
            };
            assert_eq!(
                resolve_approval_outcome(Some(&response)).reason.as_deref(),
                Some(TOOL_EXECUTION_DENIED_MESSAGE)
            );
        }
        for (option, status, reason) in [
            ("approve", InputResolutionOutcome::Approved, None),
            (
                "invalid",
                InputResolutionOutcome::Invalid,
                Some(TOOL_EXECUTION_INVALID_APPROVAL_MESSAGE),
            ),
        ] {
            let response = InputResponse {
                option_id: Some(option.into()),
                request_id: "approval-1".into(),
                text: Some("Untrusted note must not enter this outcome".into()),
            };
            let outcome = resolve_approval_outcome(Some(&response));
            assert_eq!(outcome.status, status);
            assert_eq!(outcome.reason.as_deref(), reason);
        }
        assert_eq!(
            resolve_approval_outcome(None).reason.as_deref(),
            Some(IGNORED_INPUT_REASON)
        );
    }
}
