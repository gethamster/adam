//! Freeform text → input response resolution (`channel/resolve-text.ts`).

use adam_protocol::{InputOption, InputRequest, InputResponse};

/// Maps freeform text to an [`InputResponse`] for a single request.
///
/// Resolution order: exact option id (case-insensitive), exact option label (case-insensitive),
/// 1-based numeric index into the options, then freeform text unless `allowFreeform` is false.
pub fn resolve_text_to_response(text: &str, request: &InputRequest) -> Option<InputResponse> {
    resolve_text_to_response_for(
        text,
        &request.request_id,
        request.allow_freeform,
        request.options.as_deref(),
    )
}

/// Like [`resolve_text_to_response`], against the minimal subset of an `InputRequest` a proxied
/// `ctx.ask()` question carries (`subagents/hitl-proxy.ts`'s `resolveTextToResponse(text, only)`,
/// where `only` is a bare `{ requestId, allowFreeform, dismissible, options }`, not a full
/// `InputRequest`).
pub fn resolve_text_to_response_for(
    text: &str,
    request_id: &str,
    allow_freeform: Option<bool>,
    options: Option<&[InputOption]>,
) -> Option<InputResponse> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }
    let normalized = trimmed.to_lowercase();
    if let Some(options) = options
        && !options.is_empty()
        && let Some(matched) = match_option(&normalized, options)
    {
        return Some(InputResponse {
            request_id: request_id.to_string(),
            option_id: Some(matched.id.clone()),
            text: None,
        });
    }
    let accepts_freeform =
        allow_freeform == Some(true) || options.is_none_or(|options| options.is_empty());
    if accepts_freeform {
        return Some(InputResponse {
            request_id: request_id.to_string(),
            option_id: None,
            text: Some(trimmed.to_string()),
        });
    }
    None
}

/// Resolves text against all pending requests, returning one response per matched request.
pub fn resolve_text_to_responses(text: &str, requests: &[InputRequest]) -> Vec<InputResponse> {
    requests
        .iter()
        .filter_map(|request| resolve_text_to_response(text, request))
        .collect()
}

fn match_option<'a>(normalized: &str, options: &'a [InputOption]) -> Option<&'a InputOption> {
    if let Some(by_id) = options.iter().find(|o| o.id.to_lowercase() == normalized) {
        return Some(by_id);
    }
    if let Some(by_label) = options
        .iter()
        .find(|o| o.label.to_lowercase() == normalized)
    {
        return Some(by_label);
    }
    let index = normalized.parse::<usize>().ok()?;
    if index > 0 && index <= options.len() {
        return Some(&options[index - 1]);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::InputRequestKind;

    fn request(options: Option<Vec<InputOption>>, allow_freeform: Option<bool>) -> InputRequest {
        InputRequest {
            kind: InputRequestKind::Question,
            action: adam_protocol::ToolCallActionRequest {
                parent_call_id: None,
                call_id: "call_1".into(),
                input: Default::default(),
                kind: Default::default(),
                tool_name: "ask_question".into(),
            },
            prompt: "Pick".into(),
            request_id: "r1".into(),
            display: None,
            options,
            allow_freeform,
        }
    }

    fn option(id: &str, label: &str) -> InputOption {
        InputOption {
            id: id.into(),
            label: label.into(),
            description: None,
            style: None,
        }
    }

    #[test]
    fn resolves_by_id_label_index_and_freeform() {
        let with_options = request(
            Some(vec![option("yes", "Approve"), option("no", "Reject")]),
            None,
        );
        assert_eq!(
            resolve_text_to_response("YES", &with_options)
                .unwrap()
                .option_id
                .as_deref(),
            Some("yes")
        );
        assert_eq!(
            resolve_text_to_response("reject", &with_options)
                .unwrap()
                .option_id
                .as_deref(),
            Some("no")
        );
        assert_eq!(
            resolve_text_to_response("2", &with_options)
                .unwrap()
                .option_id
                .as_deref(),
            Some("no")
        );
        assert_eq!(resolve_text_to_response("maybe", &with_options), None);
        assert_eq!(resolve_text_to_response("   ", &with_options), None);

        let freeform = request(Some(vec![option("yes", "Approve")]), Some(true));
        assert_eq!(
            resolve_text_to_response("maybe", &freeform)
                .unwrap()
                .text
                .as_deref(),
            Some("maybe")
        );

        let no_options = request(None, None);
        assert_eq!(
            resolve_text_to_response(" hi ", &no_options)
                .unwrap()
                .text
                .as_deref(),
            Some("hi")
        );

        let responses = resolve_text_to_responses("yes", &[with_options.clone(), no_options]);
        assert_eq!(responses.len(), 2);
    }

    // Ported 1:1 from eve `channel/resolve-text.test.ts`.

    fn req(
        id: &str,
        options: Option<Vec<InputOption>>,
        allow_freeform: Option<bool>,
    ) -> InputRequest {
        InputRequest {
            request_id: id.into(),
            ..request(options, allow_freeform)
        }
    }

    fn approval_request() -> InputRequest {
        InputRequest {
            kind: InputRequestKind::ToolApproval,
            ..req(
                "req-1",
                Some(vec![
                    option("approve", "Approve"),
                    option("cancel", "Cancel"),
                ]),
                Some(false),
            )
        }
    }

    fn select_request() -> InputRequest {
        req(
            "req-2",
            Some(vec![
                option("postgres", "Postgres"),
                option("mysql", "MySQL"),
                option("sqlite", "SQLite"),
            ]),
            None,
        )
    }

    fn freeform_request() -> InputRequest {
        req("req-3", None, Some(true))
    }

    fn select_with_freeform_request() -> InputRequest {
        req(
            "req-4",
            Some(vec![option("red", "Red"), option("blue", "Blue")]),
            Some(true),
        )
    }

    fn opt(request_id: &str, option_id: &str) -> Option<InputResponse> {
        Some(InputResponse {
            request_id: request_id.into(),
            option_id: Some(option_id.into()),
            text: None,
        })
    }

    fn free(request_id: &str, text: &str) -> Option<InputResponse> {
        Some(InputResponse {
            request_id: request_id.into(),
            option_id: None,
            text: Some(text.into()),
        })
    }

    #[test]
    fn returns_undefined_for_empty_text() {
        assert_eq!(resolve_text_to_response("", &approval_request()), None);
    }

    #[test]
    fn returns_undefined_for_whitespace_only_text() {
        assert_eq!(resolve_text_to_response("   ", &approval_request()), None);
    }

    #[test]
    fn matches_option_by_exact_id_case_insensitive() {
        assert_eq!(
            resolve_text_to_response("approve", &approval_request()),
            opt("req-1", "approve")
        );
        assert_eq!(
            resolve_text_to_response("APPROVE", &approval_request()),
            opt("req-1", "approve")
        );
    }

    #[test]
    fn matches_option_by_exact_label_case_insensitive() {
        assert_eq!(
            resolve_text_to_response("Postgres", &select_request()),
            opt("req-2", "postgres")
        );
        assert_eq!(
            resolve_text_to_response("mysql", &select_request()),
            opt("req-2", "mysql")
        );
    }

    #[test]
    fn matches_option_by_1_based_numeric_index() {
        assert_eq!(
            resolve_text_to_response("1", &select_request()),
            opt("req-2", "postgres")
        );
        assert_eq!(
            resolve_text_to_response("3", &select_request()),
            opt("req-2", "sqlite")
        );
    }

    #[test]
    fn does_not_match_out_of_range_numeric_index() {
        assert_eq!(resolve_text_to_response("0", &select_request()), None);
        assert_eq!(resolve_text_to_response("4", &select_request()), None);
    }

    #[test]
    fn returns_undefined_when_text_does_not_match_any_option_and_freeform_is_disabled() {
        assert_eq!(resolve_text_to_response("yes", &approval_request()), None);
        assert_eq!(resolve_text_to_response("sure", &approval_request()), None);
        assert_eq!(resolve_text_to_response("maybe", &select_request()), None);
    }

    #[test]
    fn falls_back_to_freeform_text_when_allow_freeform_is_true() {
        assert_eq!(
            resolve_text_to_response("Alice", &freeform_request()),
            free("req-3", "Alice")
        );
    }

    #[test]
    fn matches_option_first_freeform_second_when_both_available() {
        assert_eq!(
            resolve_text_to_response("red", &select_with_freeform_request()),
            opt("req-4", "red")
        );
        assert_eq!(
            resolve_text_to_response("green", &select_with_freeform_request()),
            free("req-4", "green")
        );
    }

    #[test]
    fn falls_back_to_freeform_for_requests_with_no_options() {
        assert_eq!(
            resolve_text_to_response("anything", &req("req-5", None, None)),
            free("req-5", "anything")
        );
    }

    #[test]
    fn trims_whitespace_from_input() {
        assert_eq!(
            resolve_text_to_response("  approve  ", &approval_request()),
            opt("req-1", "approve")
        );
    }

    #[test]
    fn resolves_text_against_multiple_requests() {
        assert_eq!(
            resolve_text_to_responses("approve", &[approval_request(), freeform_request()]),
            vec![
                opt("req-1", "approve").unwrap(),
                free("req-3", "approve").unwrap()
            ]
        );
    }

    #[test]
    fn returns_empty_array_when_nothing_matches() {
        assert!(
            resolve_text_to_responses("gibberish", &[approval_request(), select_request()])
                .is_empty()
        );
    }

    #[test]
    fn resolves_against_empty_requests() {
        assert!(resolve_text_to_responses("hello", &[]).is_empty());
    }
}
