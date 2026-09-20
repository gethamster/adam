//! Freeform text → input response resolution (`channel/resolve-text.ts`).

use adam_protocol::{InputOption, InputRequest, InputResponse};

/// Maps freeform text to an [`InputResponse`] for a single request.
///
/// Resolution order: exact option id (case-insensitive), exact option label (case-insensitive),
/// 1-based numeric index into the options, then freeform text unless `allowFreeform` is false.
pub fn resolve_text_to_response(text: &str, request: &InputRequest) -> Option<InputResponse> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }
    let normalized = trimmed.to_lowercase();
    if let Some(options) = &request.options
        && !options.is_empty()
        && let Some(matched) = match_option(&normalized, options)
    {
        return Some(InputResponse {
            request_id: request.request_id.clone(),
            option_id: Some(matched.id.clone()),
            text: None,
        });
    }
    let accepts_freeform = request.allow_freeform == Some(true)
        || request
            .options
            .as_ref()
            .is_none_or(|options| options.is_empty());
    if accepts_freeform {
        return Some(InputResponse {
            request_id: request.request_id.clone(),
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
}
