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

#[cfg(test)]
mod tests {
    //! Port of `harness/hitl/approval-prompt.test.ts`.

    use super::*;
    use adam_protocol::{InputRequestKind, JsonObject, ToolCallActionRequest};
    use serde_json::json;

    fn request(
        kind: InputRequestKind,
        request_id: &str,
        tool_name: &str,
        input: JsonObject,
    ) -> InputRequest {
        InputRequest {
            action: ToolCallActionRequest {
                parent_call_id: None,
                call_id: format!("{request_id}-call"),
                input,
                kind: Default::default(),
                tool_name: tool_name.into(),
            },
            allow_freeform: None,
            display: None,
            kind,
            options: None,
            prompt: request_id.into(),
            request_id: request_id.into(),
        }
    }

    fn object(value: serde_json::Value) -> JsonObject {
        value.as_object().cloned().expect("object")
    }

    #[test]
    fn projects_approval_identity_without_exposing_tool_input() {
        let content = render_pending_approvals_snippet(&[
            request(
                InputRequestKind::ToolApproval,
                "approval-1",
                "bash",
                object(json!({ "secret": "do-not-project" })),
            ),
            request(
                InputRequestKind::Question,
                "question-1",
                "ask_question",
                object(json!({ "prompt": "Continue?" })),
            ),
        ])
        .expect("renders");

        assert_eq!(
            content,
            [
                PENDING_APPROVALS_LABEL,
                "The following tool calls are awaiting approval and have not executed:",
                r#"{"requestId":"approval-1","toolName":"bash"}"#,
            ]
            .join("\n")
        );
        assert!(!content.contains("do-not-project"));
        assert!(!content.contains("question-1"));
    }

    #[test]
    fn renders_the_same_redacted_identity_as_trusted_runtime_guidance() {
        let content = render_pending_approvals_instruction(&[request(
            InputRequestKind::ToolApproval,
            "approval-1",
            "bash",
            object(json!({ "secret": "do-not-project" })),
        )])
        .expect("renders");

        assert!(content.contains("Trusted eve runtime state"));
        assert!(content.contains(r#"{"requestId":"approval-1","toolName":"bash"}"#));
        assert!(content.contains("latest user message"));
        assert!(content.contains("supersede"));
        assert!(!content.contains("do-not-project"));
    }

    #[test]
    fn omits_the_notice_when_no_approval_is_pending() {
        assert_eq!(
            render_pending_approvals_snippet(&[request(
                InputRequestKind::Question,
                "question-1",
                "ask_question",
                object(json!({ "prompt": "Continue?" })),
            )]),
            None
        );
    }
}
