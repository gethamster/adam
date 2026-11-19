//! Teams Adaptive Card rendering and decode helpers for adam HITL prompts
//! (`public/channels/teams/hitl.ts`).

use adam_protocol::{InputDisplay, InputRequest, InputRequestKind, InputResponse, JsonObject};
use serde_json::{Value, json};

use crate::api::{TeamsAttachment, TeamsMessageBody};
use crate::inbound::TeamsActivity;
use crate::limits::{
    TEAMS_ADAPTIVE_CARD_ACTION_LIMIT, TEAMS_ADAPTIVE_CARD_ACTION_TITLE_MAX_LENGTH,
    TEAMS_ADAPTIVE_CARD_CHOICE_TITLE_MAX_LENGTH, TEAMS_ADAPTIVE_CARD_TEXT_MAX_LENGTH,
};

/// Adaptive Card attachment content type used by Teams.
pub const TEAMS_ADAPTIVE_CARD_CONTENT_TYPE: &str = "application/vnd.microsoft.card.adaptive";
/// Hidden data property used by adam HITL Adaptive Card actions.
pub const TEAMS_HITL_DATA_KEY: &str = "eve_input";
/// ChoiceSet input id used for select-style HITL requests.
pub const TEAMS_HITL_CHOICE_INPUT_ID: &str = "eve_option";
/// Text input id used for freeform HITL requests.
pub const TEAMS_HITL_FREEFORM_INPUT_ID: &str = "eve_freeform_text";
/// Request kind carried on approval actions so lifecycle handling can distinguish them from
/// questions.
pub const TEAMS_HITL_REQUEST_KIND_KEY: &str = "kind";
/// Prompt carried on approval actions so a response can recover its card record.
pub const TEAMS_HITL_PROMPT_KEY: &str = "prompt";

/// Options shared by [`render_input_request_message`] / [`render_input_request_attachment`].
#[derive(Clone, Debug, Default)]
pub struct RenderInputRequestOptions {
    pub adaptive_card_version: Option<String>,
    pub reply_to_activity_id: Option<String>,
}

/// Options for [`render_answered_input_request_message`].
#[derive(Clone, Debug, Default)]
pub struct RenderAnsweredInputRequestOptions {
    pub include_text: Option<bool>,
    pub label: Option<String>,
    pub prompt: String,
}

/// Renders one input request as a Teams message body containing an Adaptive Card.
pub fn render_input_request_message(
    request: &InputRequest,
    options: &RenderInputRequestOptions,
) -> TeamsMessageBody {
    let details = format_approval_input(request);
    let rendered_details = details
        .as_deref()
        .map(|details| truncate(details, TEAMS_ADAPTIVE_CARD_TEXT_MAX_LENGTH));
    let text = match &rendered_details {
        Some(details) => format!("{}\n\nTool input:\n{details}", request.prompt),
        None => request.prompt.clone(),
    };
    TeamsMessageBody {
        attachments: Some(vec![render_input_request_attachment(request, options)]),
        text: Some(text),
        text_format: Some("plain".into()),
        ..Default::default()
    }
}

/// Renders one input request as a Teams Adaptive Card attachment.
///
/// `options.adaptive_card_version` sets the card schema version (default `"1.5"`). Long prompt,
/// choice, and action text is truncated to Teams card limits.
pub fn render_input_request_attachment(
    request: &InputRequest,
    options: &RenderInputRequestOptions,
) -> TeamsAttachment {
    let details = format_approval_input(request);
    let mut body = vec![literal_text(&request.prompt, None, None)];
    if let Some(details) = &details {
        body.push(literal_text(details, Some("Monospace"), None));
    }
    body.extend(render_inputs(request));

    let card = json!({
        "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
        "actions": render_actions(request, options.reply_to_activity_id.as_deref()),
        "body": body,
        "type": "AdaptiveCard",
        "version": options.adaptive_card_version.clone().unwrap_or_else(|| "1.5".to_string()),
    });

    TeamsAttachment {
        content: card.as_object().cloned(),
        content_type: TEAMS_ADAPTIVE_CARD_CONTENT_TYPE.to_string(),
        content_url: None,
        name: None,
    }
}

/// Renders an answered Teams card that replaces a pending HITL prompt.
pub fn render_answered_input_request_message(
    input: &RenderAnsweredInputRequestOptions,
) -> TeamsMessageBody {
    let text = match &input.label {
        Some(label) => format!("Answered: {label}"),
        None => "Answered".to_string(),
    };
    let card = json!({
        "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
        "body": [
            literal_text(&input.prompt, None, None),
            literal_text(&text, None, Some("good")),
        ],
        "type": "AdaptiveCard",
        "version": "1.5",
    });
    let attachment = TeamsAttachment {
        content: card.as_object().cloned(),
        content_type: TEAMS_ADAPTIVE_CARD_CONTENT_TYPE.to_string(),
        content_url: None,
        name: None,
    };
    let mut result = TeamsMessageBody {
        attachments: Some(vec![attachment]),
        ..Default::default()
    };
    if input.include_text != Some(false) {
        result.text = Some(text);
        result.text_format = Some("plain".into());
    }
    result
}

/// Replaces an inactive prompt without attributing an answer to the presser.
pub(crate) fn render_inactive_input_request_message(prompt: Option<&str>) -> TeamsMessageBody {
    let label = adam_channel::inactive_prompt::INACTIVE_PROMPT_LABEL;
    let mut body = Vec::new();
    if let Some(prompt) = prompt {
        body.push(literal_text(prompt, None, None));
    }
    body.push(literal_text(label, None, None));
    TeamsMessageBody {
        text: Some(label.into()),
        text_format: Some("plain".into()),
        attachments: Some(vec![TeamsAttachment {
            content: json!({
                "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
                "body": body,
                "type": "AdaptiveCard",
                "version": "1.5",
            })
            .as_object()
            .cloned(),
            content_type: TEAMS_ADAPTIVE_CARD_CONTENT_TYPE.into(),
            content_url: None,
            name: None,
        }]),
        ..Default::default()
    }
}

/// Returns true when a Teams activity carries an adam HITL submit payload.
pub fn is_teams_input_response_activity(activity: &TeamsActivity) -> bool {
    !derive_teams_input_responses(activity).is_empty()
}

/// Returns whether an adam HITL activity answers a tool approval.
pub fn is_teams_tool_approval_response_activity(activity: &TeamsActivity) -> bool {
    read_hitl_payload(activity)
        .and_then(|payload| payload.get(TEAMS_HITL_REQUEST_KIND_KEY))
        .and_then(Value::as_str)
        == Some("tool-approval")
}

/// Reads the original prompt from a tool-approval submit activity.
pub fn read_teams_tool_approval_prompt(activity: &TeamsActivity) -> Option<String> {
    read_hitl_payload(activity)
        .and_then(|payload| payload.get(TEAMS_HITL_PROMPT_KEY))
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

/// Decodes the adam HITL submit payload from a Teams activity. Returns a single
/// [`InputResponse`] (option selection, freeform text, or a bare requestId acknowledgement), or
/// an empty vector when the activity has no recognizable HITL payload or requestId.
pub fn derive_teams_input_responses(activity: &TeamsActivity) -> Vec<InputResponse> {
    let Some(value) = read_activity_value(activity) else {
        return Vec::new();
    };
    let Some(payload) = read_hitl_payload(activity) else {
        return Vec::new();
    };
    let request_id = payload
        .get("requestId")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty());
    let Some(request_id) = request_id else {
        return Vec::new();
    };

    let option_id = payload.get("optionId").and_then(Value::as_str).or_else(|| {
        value
            .get(TEAMS_HITL_CHOICE_INPUT_ID)
            .and_then(Value::as_str)
    });
    let text = value
        .get(TEAMS_HITL_FREEFORM_INPUT_ID)
        .and_then(Value::as_str);

    if let Some(option_id) = option_id {
        return vec![InputResponse {
            request_id: request_id.to_string(),
            option_id: Some(option_id.to_string()),
            text: None,
        }];
    }
    if let Some(text) = text {
        return vec![InputResponse {
            request_id: request_id.to_string(),
            option_id: None,
            text: Some(text.to_string()),
        }];
    }
    vec![InputResponse {
        request_id: request_id.to_string(),
        option_id: None,
        text: None,
    }]
}

/// Reads the recorded thread root carried by an adam HITL card submission.
pub fn read_teams_input_reply_to_activity_id(activity: &TeamsActivity) -> Option<String> {
    read_hitl_payload(activity)
        .and_then(|payload| payload.get("replyToActivityId"))
        .and_then(Value::as_str)
        .map(str::to_string)
}

/// Builds the HTTP body Teams expects after an Adaptive Card invoke action. Defaults to
/// statusCode 200 and message "Answer received."; `type` is always the Teams activity-message
/// content type.
pub fn teams_invoke_response(message: Option<&str>, status_code: Option<u16>) -> Value {
    json!({
        "statusCode": status_code.unwrap_or(200),
        "type": "application/vnd.microsoft.activity.message",
        "value": message.unwrap_or("Answer received."),
    })
}

fn render_inputs(request: &InputRequest) -> Vec<Value> {
    if request.display == Some(InputDisplay::Select)
        && request
            .options
            .as_ref()
            .is_some_and(|options| !options.is_empty())
    {
        let choices: Vec<Value> = request
            .options
            .as_ref()
            .unwrap()
            .iter()
            .map(|option| {
                json!({
                    "title": truncate(&option.label, TEAMS_ADAPTIVE_CARD_CHOICE_TITLE_MAX_LENGTH),
                    "value": option.id,
                })
            })
            .collect();
        return vec![json!({
            "choices": choices,
            "id": TEAMS_HITL_CHOICE_INPUT_ID,
            "isMultiSelect": false,
            "style": "compact",
            "type": "Input.ChoiceSet",
        })];
    }

    let no_options = request
        .options
        .as_ref()
        .is_none_or(|options| options.is_empty());
    if request.allow_freeform == Some(true) || no_options {
        return vec![json!({
            "id": TEAMS_HITL_FREEFORM_INPUT_ID,
            "isMultiline": true,
            "placeholder": "Type your answer",
            "type": "Input.Text",
        })];
    }

    Vec::new()
}

fn render_actions(request: &InputRequest, reply_to_activity_id: Option<&str>) -> Vec<Value> {
    let payload = |option_id: Option<&str>| -> Value {
        let mut value = serde_json::Map::new();
        value.insert("requestId".to_string(), json!(request.request_id));
        if request.kind == InputRequestKind::ToolApproval {
            value.insert(
                TEAMS_HITL_REQUEST_KIND_KEY.to_string(),
                json!("tool-approval"),
            );
            value.insert(TEAMS_HITL_PROMPT_KEY.to_string(), json!(request.prompt));
        }
        if let Some(reply_to_activity_id) = reply_to_activity_id {
            value.insert("replyToActivityId".to_string(), json!(reply_to_activity_id));
        }
        if let Some(option_id) = option_id {
            value.insert("optionId".to_string(), json!(option_id));
        }
        Value::Object(value)
    };

    if let Some(options) = &request.options
        && !options.is_empty()
        && request.display != Some(InputDisplay::Select)
    {
        return options
            .iter()
            .take(TEAMS_ADAPTIVE_CARD_ACTION_LIMIT)
            .map(|option| {
                json!({
                    "data": { TEAMS_HITL_DATA_KEY: payload(Some(&option.id)) },
                    "title": truncate(&option.label, TEAMS_ADAPTIVE_CARD_ACTION_TITLE_MAX_LENGTH),
                    "type": "Action.Submit",
                })
            })
            .collect();
    }

    vec![json!({
        "data": { TEAMS_HITL_DATA_KEY: payload(None) },
        "title": "Submit",
        "type": "Action.Submit",
    })]
}

/// Mirrors `readActivityValue`: message-form activities expose `value` directly; invoke-form
/// activities expose `value.action.data` (the payload the Adaptive Card submit action carried),
/// not the raw top-level `value`.
fn read_activity_value(activity: &TeamsActivity) -> Option<&JsonObject> {
    match activity {
        TeamsActivity::Message(message) => message.value.as_ref(),
        TeamsActivity::Invoke(_) => activity.invoke_action_data(),
        TeamsActivity::ConversationUpdate(_) => None,
    }
}

/// Mirrors `readHitlPayload`, operating on the already-unwrapped `readActivityValue` result: the
/// hidden payload sits directly under `TEAMS_HITL_DATA_KEY`, or — defensively, for a value that
/// still carries its own nested `action.data` — one level deeper.
fn read_hitl_payload(activity: &TeamsActivity) -> Option<&JsonObject> {
    let value = read_activity_value(activity)?;
    if let Some(direct) = value.get(TEAMS_HITL_DATA_KEY).and_then(Value::as_object) {
        return Some(direct);
    }
    value
        .get("action")
        .and_then(Value::as_object)
        .and_then(|action| action.get("data"))
        .and_then(Value::as_object)
        .and_then(|data| data.get(TEAMS_HITL_DATA_KEY))
        .and_then(Value::as_object)
}

fn format_approval_input(request: &InputRequest) -> Option<String> {
    if request.kind != InputRequestKind::ToolApproval {
        return None;
    }
    let json = serde_json::to_string_pretty(&request.action.input).unwrap_or_default();
    if json == "{}" { None } else { Some(json) }
}

// TextBlock interprets Markdown links and can hide the address an approver is reviewing.
// RichTextBlock TextRuns display the original prompt, input and answer literally.
fn literal_text(text: &str, font_type: Option<&str>, color: Option<&str>) -> Value {
    let mut run = json!({
        "text": truncate(text, TEAMS_ADAPTIVE_CARD_TEXT_MAX_LENGTH),
        "type": "TextRun",
    });
    if let Some(font_type) = font_type {
        run["fontType"] = json!(font_type);
    }
    if let Some(color) = color {
        run["color"] = json!(color);
    }
    json!({ "inlines": [run], "type": "RichTextBlock" })
}

/// Truncates `value` to at most `max_length` characters, appending a literal three-dot ellipsis.
/// Distinct from [`crate::error_hint::truncate_for_display`], which uses a single ellipsis
/// character.
fn truncate(value: &str, max_length: usize) -> String {
    if value.chars().count() <= max_length {
        return value.to_string();
    }
    let slice_len = max_length.saturating_sub(3);
    let head: String = value.chars().take(slice_len).collect();
    format!("{}...", head.trim_end())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::inbound::parse_teams_activity;
    use adam_protocol::{InputOption, ToolCallActionRequest};
    use serde_json::json;

    fn request() -> InputRequest {
        InputRequest {
            action: ToolCallActionRequest {
                parent_call_id: None,
                call_id: "TC".into(),
                input: JsonObject::new(),
                kind: Default::default(),
                tool_name: "deploy".into(),
            },
            allow_freeform: None,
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
            prompt: "Approve deploy?".into(),
            request_id: "REQ".into(),
        }
    }

    fn activity_with_value(value: Value) -> Value {
        json!({
            "conversation": { "conversationType": "personal", "id": "CONV" },
            "from": { "id": "USER" },
            "id": "ACTIVITY_1",
            "recipient": { "id": "BOT" },
            "serviceUrl": "https://smba.example.test/teams",
            "text": "",
            "type": "message",
            "value": value,
        })
    }

    #[test]
    fn renders_approval_tool_input_in_the_card_and_fallback_text() {
        let mut req = request();
        req.action.input = json!({ "campaign": "summer", "dailyBudget": 500 })
            .as_object()
            .cloned()
            .unwrap();
        let body = render_input_request_message(&req, &RenderInputRequestOptions::default());
        let card = body.attachments.as_ref().unwrap()[0]
            .content
            .as_ref()
            .unwrap();
        let card_body = card.get("body").and_then(Value::as_array).unwrap();
        let details_text = card_body[1]["inlines"][0]["text"].as_str().unwrap();
        assert!(details_text.contains("\"campaign\": \"summer\""));
        assert!(body.text.as_ref().unwrap().contains("\"dailyBudget\": 500"));
    }

    #[test]
    fn renders_approval_and_question_prompts_and_inputs_literally() {
        let text = "[docs](https://other.example/path) **bold** <at>user</at> `code` & café";
        for kind in [InputRequestKind::ToolApproval, InputRequestKind::Question] {
            let req = InputRequest {
                kind,
                prompt: format!("Open {text}?"),
                action: ToolCallActionRequest {
                    input: json!({ "url": text }).as_object().unwrap().clone(),
                    ..request().action
                },
                ..request()
            };
            let body = render_input_request_message(&req, &Default::default());
            let card = body.attachments.as_ref().unwrap()[0]
                .content
                .as_ref()
                .unwrap();
            assert_eq!(
                card["body"][0],
                json!({
                    "inlines": [{ "text": req.prompt, "type": "TextRun" }],
                    "type": "RichTextBlock",
                })
            );
            assert_eq!(body.text_format.as_deref(), Some("plain"));
            if kind == InputRequestKind::ToolApproval {
                let details = serde_json::to_string_pretty(&req.action.input).unwrap();
                assert_eq!(
                    card["body"][1],
                    json!({
                        "inlines": [{ "fontType": "Monospace", "text": details, "type": "TextRun" }],
                        "type": "RichTextBlock",
                    })
                );
                assert_eq!(
                    body.text,
                    Some(format!("{}\n\nTool input:\n{details}", req.prompt))
                );
                assert_eq!(
                    card["actions"][0]["data"][TEAMS_HITL_DATA_KEY]["prompt"],
                    req.prompt
                );
            } else {
                assert_eq!(body.text.as_deref(), Some(req.prompt.as_str()));
            }
        }
    }

    #[test]
    fn renders_answered_prompt_and_label_literally_with_optional_plain_fallback() {
        let prompt = "Open [docs](https://other.example)?";
        let label = "**Approved** by <at>Ada</at>";
        for include_text in [None, Some(true), Some(false)] {
            let body = render_answered_input_request_message(&RenderAnsweredInputRequestOptions {
                include_text,
                prompt: prompt.into(),
                label: Some(label.into()),
            });
            let card = body.attachments.as_ref().unwrap()[0]
                .content
                .as_ref()
                .unwrap();
            assert_eq!(
                card["body"],
                json!([
                    { "inlines": [{ "text": prompt, "type": "TextRun" }], "type": "RichTextBlock" },
                    { "inlines": [{ "color": "good", "text": format!("Answered: {label}"), "type": "TextRun" }], "type": "RichTextBlock" },
                ])
            );
            assert!(card.get("actions").is_none());
            if include_text == Some(false) {
                assert_eq!(body.text, None);
                assert_eq!(body.text_format, None);
            } else {
                assert_eq!(body.text, Some(format!("Answered: {label}")));
                assert_eq!(body.text_format.as_deref(), Some("plain"));
            }
        }
    }

    #[test]
    fn bounds_literal_card_text_without_truncating_submit_data() {
        let text = "[destination](https://other.example)é".repeat(300);
        let req = InputRequest {
            prompt: text.clone(),
            action: ToolCallActionRequest {
                input: json!({ "url": text }).as_object().unwrap().clone(),
                ..request().action
            },
            ..request()
        };
        let pending = render_input_request_message(&req, &Default::default());
        let answered = render_answered_input_request_message(&RenderAnsweredInputRequestOptions {
            prompt: text.clone(),
            label: Some(text.clone()),
            ..Default::default()
        });
        for body in [&pending, &answered] {
            let card = body.attachments.as_ref().unwrap()[0]
                .content
                .as_ref()
                .unwrap();
            for block in card["body"].as_array().unwrap().iter().take(2) {
                let shown = block["inlines"][0]["text"].as_str().unwrap();
                assert!(shown.chars().count() <= TEAMS_ADAPTIVE_CARD_TEXT_MAX_LENGTH);
                assert!(shown.ends_with("..."));
            }
        }
        let pending_card = pending.attachments.as_ref().unwrap()[0]
            .content
            .as_ref()
            .unwrap();
        assert_eq!(
            pending_card["actions"][0]["data"][TEAMS_HITL_DATA_KEY]["prompt"],
            text
        );
        assert!(pending.text.unwrap().starts_with(&text));
        assert_eq!(answered.text, Some(format!("Answered: {text}")));
    }

    #[test]
    fn carries_the_continuation_token_in_submit_actions() {
        let body = render_input_request_message(
            &request(),
            &RenderInputRequestOptions {
                reply_to_activity_id: Some("ROOT".into()),
                ..Default::default()
            },
        );
        let card = body.attachments.as_ref().unwrap()[0]
            .content
            .as_ref()
            .unwrap();
        let actions = card.get("actions").and_then(Value::as_array).unwrap();
        let data = actions[0].get("data").and_then(Value::as_object).unwrap();
        let payload = data
            .get(TEAMS_HITL_DATA_KEY)
            .and_then(Value::as_object)
            .unwrap();
        assert_eq!(
            payload.get(TEAMS_HITL_PROMPT_KEY).and_then(Value::as_str),
            Some("Approve deploy?")
        );
        assert_eq!(
            payload
                .get(TEAMS_HITL_REQUEST_KIND_KEY)
                .and_then(Value::as_str),
            Some("tool-approval")
        );
        assert_eq!(
            payload.get("replyToActivityId").and_then(Value::as_str),
            Some("ROOT")
        );
    }

    #[test]
    fn renders_select_requests_with_a_choiceset() {
        let mut req = request();
        req.display = Some(InputDisplay::Select);
        let body = render_input_request_message(&req, &RenderInputRequestOptions::default());
        let card = body.attachments.as_ref().unwrap()[0]
            .content
            .as_ref()
            .unwrap();
        let card_body = card.get("body").and_then(Value::as_array).unwrap();
        assert!(card_body.iter().any(
            |entry| entry.get("id").and_then(Value::as_str) == Some(TEAMS_HITL_CHOICE_INPUT_ID)
        ));
    }

    #[test]
    fn truncates_more_than_six_options_to_the_action_limit() {
        let mut req = request();
        req.options = Some(
            (0..10)
                .map(|i| InputOption {
                    description: None,
                    id: format!("opt{i}"),
                    label: format!("Option {i}"),
                    style: None,
                })
                .collect(),
        );
        let attachment =
            render_input_request_attachment(&req, &RenderInputRequestOptions::default());
        let actions = attachment
            .content
            .unwrap()
            .get("actions")
            .and_then(Value::as_array)
            .cloned()
            .unwrap();
        assert_eq!(actions.len(), TEAMS_ADAPTIVE_CARD_ACTION_LIMIT);
    }

    #[test]
    fn renders_freeform_input_without_options() {
        let req = InputRequest {
            options: None,
            kind: InputRequestKind::Question,
            ..request()
        };
        let attachment =
            render_input_request_attachment(&req, &RenderInputRequestOptions::default());
        let body = attachment.content.unwrap();
        let card_body = body.get("body").and_then(Value::as_array).cloned().unwrap();
        assert!(
            card_body
                .iter()
                .any(|entry| entry.get("id").and_then(Value::as_str)
                    == Some(TEAMS_HITL_FREEFORM_INPUT_ID))
        );
    }

    #[test]
    fn decodes_message_and_invoke_submission_values() {
        let message = parse_teams_activity(&activity_with_value(json!({
            TEAMS_HITL_DATA_KEY: { "replyToActivityId": "ROOT", "optionId": "cancel", "requestId": "REQ" },
        })))
        .unwrap();
        assert_eq!(
            derive_teams_input_responses(&message),
            vec![InputResponse {
                option_id: Some("cancel".into()),
                request_id: "REQ".into(),
                text: None
            }]
        );
        assert_eq!(
            read_teams_input_reply_to_activity_id(&message),
            Some("ROOT".to_string())
        );

        let invoke = parse_teams_activity(&json!({
            "conversation": { "conversationType": "personal", "id": "CONV" },
            "from": { "id": "USER" },
            "id": "ACTIVITY_1",
            "name": "adaptiveCard/action",
            "recipient": { "id": "BOT" },
            "serviceUrl": "https://smba.example.test/teams",
            "type": "invoke",
            "value": {
                "action": {
                    "data": {
                        TEAMS_HITL_DATA_KEY: { "requestId": "REQ" },
                        TEAMS_HITL_FREEFORM_INPUT_ID: "freeform",
                    }
                }
            },
        }))
        .unwrap();
        assert_eq!(
            derive_teams_input_responses(&invoke),
            vec![InputResponse {
                option_id: None,
                request_id: "REQ".into(),
                text: Some("freeform".into())
            }]
        );
        assert!(!is_teams_tool_approval_response_activity(&invoke));
    }

    #[test]
    fn identifies_tool_approval_submissions() {
        let activity = parse_teams_activity(&activity_with_value(json!({
            TEAMS_HITL_DATA_KEY: {
                TEAMS_HITL_REQUEST_KIND_KEY: "tool-approval",
                "optionId": "approve",
                "requestId": "REQ",
            },
        })))
        .unwrap();
        assert!(is_teams_tool_approval_response_activity(&activity));
    }

    #[test]
    fn empty_tool_input_omits_the_details_block() {
        let body = render_input_request_message(&request(), &RenderInputRequestOptions::default());
        let card = body.attachments.as_ref().unwrap()[0]
            .content
            .as_ref()
            .unwrap();
        let card_body = card.get("body").and_then(Value::as_array).unwrap();
        // prompt block + (freeform or choices) — no monospace tool-input block for `{}` input.
        assert!(
            !card_body
                .iter()
                .any(|entry| entry["inlines"][0].get("fontType").is_some())
        );
    }
}
