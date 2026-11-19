//! `harness/input-request-class.ts`.

use adam_protocol::{InputRequest, InputRequestKind};

/// True when the request gates a tool call.
pub fn is_approval_request(request: &InputRequest) -> bool {
    request.kind == InputRequestKind::ToolApproval
}

/// Behavioral class of a pending input request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InputRequestClass {
    /// Must be explicitly answered before the turn can move on.
    Required,
    /// A plain follow-up message counts as the user moving on.
    Dismissable,
}

pub fn classify_input_request(request: &InputRequest) -> InputRequestClass {
    match request.kind {
        InputRequestKind::ToolApproval | InputRequestKind::SessionLimit => {
            InputRequestClass::Required
        }
        InputRequestKind::Question => InputRequestClass::Dismissable,
    }
}

#[cfg(test)]
mod tests {
    //! Port of `harness/input-request-class.test.ts`.

    use super::*;
    use crate::request_input_tool::ASK_QUESTION_TOOL_NAME;
    use crate::session_limit_continuation::create_session_limit_continuation_request;
    use crate::session_usage_limits::SessionUsageLimitViolation;
    use adam_protocol::{InputOption, ToolCallActionRequest};

    fn action(tool_name: &str) -> ToolCallActionRequest {
        ToolCallActionRequest {
            parent_call_id: None,
            call_id: "call_1".into(),
            input: Default::default(),
            kind: Default::default(),
            tool_name: tool_name.into(),
        }
    }

    fn option(id: &str, label: &str) -> InputOption {
        InputOption {
            description: None,
            id: id.into(),
            label: label.into(),
            style: None,
        }
    }

    fn request(
        tool_name: &str,
        kind: InputRequestKind,
        options: Option<Vec<InputOption>>,
        prompt: &str,
    ) -> InputRequest {
        InputRequest {
            action: action(tool_name),
            allow_freeform: None,
            display: None,
            kind,
            options,
            prompt: prompt.into(),
            request_id: "call_1".into(),
        }
    }

    fn session_limit_request() -> InputRequest {
        create_session_limit_continuation_request(
            "sess-test",
            0,
            &SessionUsageLimitViolation::Input {
                limit: 12,
                used_tokens: 12,
            },
        )
    }

    #[test]
    fn requires_an_explicit_answer_for_tool_approvals() {
        assert_eq!(
            classify_input_request(&request(
                "ask_user",
                InputRequestKind::ToolApproval,
                Some(vec![option("approve", "Approve"), option("deny", "Deny")]),
                "Run the tool?",
            )),
            InputRequestClass::Required
        );
    }

    #[test]
    fn requires_an_explicit_answer_for_session_limit_continuations() {
        assert_eq!(
            classify_input_request(&session_limit_request()),
            InputRequestClass::Required
        );
    }

    #[test]
    fn classifies_model_questions_as_dismissable() {
        let mut request = request(
            ASK_QUESTION_TOOL_NAME,
            InputRequestKind::Question,
            Some(vec![option("blue", "Blue")]),
            "Which color?",
        );
        request.allow_freeform = Some(true);
        assert_eq!(
            classify_input_request(&request),
            InputRequestClass::Dismissable
        );
    }

    #[test]
    fn does_not_mistake_non_approval_two_option_requests_for_approvals() {
        let request = request(
            ASK_QUESTION_TOOL_NAME,
            InputRequestKind::Question,
            Some(vec![option("approve", "Approve"), option("deny", "Deny")]),
            "Should we proceed?",
        );

        assert!(!is_approval_request(&request));
        assert_eq!(
            classify_input_request(&request),
            InputRequestClass::Dismissable
        );
    }

    #[test]
    fn uses_the_request_kind_rather_than_the_action_tool_name() {
        let request = request(
            "ask_user",
            InputRequestKind::Question,
            None,
            "What should happen next?",
        );

        assert!(!is_approval_request(&request));
        assert_eq!(
            classify_input_request(&request),
            InputRequestClass::Dismissable
        );
    }

    #[test]
    fn distinguishes_approval_requests_from_framework_owned_input_requests() {
        assert!(is_approval_request(&request(
            "bash",
            InputRequestKind::ToolApproval,
            Some(vec![option("approve", "Approve"), option("deny", "Deny")]),
            "?",
        )));
        assert!(!is_approval_request(&request(
            ASK_QUESTION_TOOL_NAME,
            InputRequestKind::Question,
            Some(vec![option("approve", "Approve"), option("deny", "Deny")]),
            "?",
        )));
        assert!(!is_approval_request(&session_limit_request()));
    }
}
