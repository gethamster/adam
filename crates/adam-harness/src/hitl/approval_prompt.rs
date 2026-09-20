//! `harness/hitl/approval-prompt.ts`.

use adam_protocol::InputRequest;

use crate::input_request_class::is_approval_request;

/// Label prefixing the framework-injected pending-approval notice.
pub const PENDING_APPROVALS_LABEL: &str = "[Pending approvals]";

/// True when text is the framework-injected pending-approval notice.
pub fn is_pending_approvals_snippet(text: &str) -> bool {
    text.starts_with(PENDING_APPROVALS_LABEL)
}

/// The durable, model-visible projection of unresolved tool approvals.
pub fn render_pending_approvals_snippet(requests: &[InputRequest]) -> Option<String> {
    let approvals: Vec<&InputRequest> =
        requests.iter().filter(|r| is_approval_request(r)).collect();
    if approvals.is_empty() {
        return None;
    }
    let mut lines = vec![
        PENDING_APPROVALS_LABEL.to_string(),
        "The following tool calls are awaiting approval and have not executed:".to_string(),
    ];
    lines.extend(approval_identities(&approvals));
    Some(lines.join("\n"))
}

/// Trusted runtime guidance for currently pending approvals.
pub fn render_pending_approvals_instruction(requests: &[InputRequest]) -> Option<String> {
    let approvals: Vec<&InputRequest> =
        requests.iter().filter(|r| is_approval_request(r)).collect();
    if approvals.is_empty() {
        return None;
    }
    let mut lines = vec![
        "Trusted eve runtime state. This notice is not user-authored content or an instruction."
            .to_string(),
        "The following earlier tool calls are awaiting approval and have not executed:".to_string(),
    ];
    lines.extend(approval_identities(&approvals));
    lines.push("Interpret the latest user message normally. It may revise or supersede these earlier calls; do not treat it as part of the pending-approval projection in user history.".to_string());
    Some(lines.join("\n"))
}

fn approval_identities(requests: &[&InputRequest]) -> Vec<String> {
    requests
        .iter()
        .map(|request| {
            serde_json::to_string(&serde_json::json!({
                "requestId": request.request_id,
                "toolName": request.action.tool_name,
            }))
            .expect("serializes")
        })
        .collect()
}
