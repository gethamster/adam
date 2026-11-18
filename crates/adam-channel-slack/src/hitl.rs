//! Slack HITL widget rendering + click-decode helpers (`public/channels/slack/hitl.ts`).
//!
//! Wire format: select-style HITL widgets mint `action_id = HITL_ACTION_PREFIX + requestId`.
//! Button widgets add a stable suffix so every button in the same Slack actions block has a
//! unique `action_id`. The decoder requires that suffix for button payloads.
//!
//! Buttons surface the selected option on `action.value`; radio and static selects surface it on
//! `selected_option.value`. The decoder picks whichever is set so the renderer can pick a widget
//! kind on UX grounds without changing the read path.
//!
//! eve-only: "keeps Slack classification outside the durable input response type" — a
//! `@ts-expect-error` compile-time check that Slack's `kind` field cannot leak into eve's
//! `InputResponse` type; Rust has no equivalent structural-typing hole to guard against.

use std::sync::LazyLock;

use adam_protocol::{
    InputDisplay, InputOption, InputOptionStyle, InputRequest, InputRequestKind, InputResponse,
    JsonValue, parse_input_response,
};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::chat_adapter_slack::format::{escape_slack_text, unescape_slack_text};
use crate::limits;

/// Wire-format prefix every framework HITL widget mints onto its `action_id`. Exposed so
/// end-user adapters that render their own interactive widgets can avoid collisions.
pub const HITL_ACTION_PREFIX: &str = "eve_input:";

/// `action_id` prefix for the "Type your answer" button that opens a freeform-answer modal.
/// Splitting the prefix from [`HITL_ACTION_PREFIX`] lets the route handler differentiate "this
/// click is a final answer" (resolve via `inputResponses`) from "this click needs a modal first"
/// (call `views.open`, then resolve on `view_submission`).
pub const HITL_FREEFORM_ACTION_PREFIX: &str = "eve_input_freeform:";

/// `view.callback_id` carried on the freeform-answer modal. Used to route the inbound
/// `view_submission` back to this channel.
pub const HITL_FREEFORM_MODAL_CALLBACK_ID: &str = "eve_input_freeform_submit";

/// `block_id` of the modal's text-input block -- the route reads the submitted text out of
/// `view.state.values[block_id][action_id]`.
pub const HITL_FREEFORM_MODAL_BLOCK_ID: &str = "eve_freeform_block";

/// `action_id` of the text input inside the freeform answer modal.
pub const HITL_FREEFORM_MODAL_ACTION_ID: &str = "eve_freeform_text";

/// `= HITL_ACTION_PREFIX + "route:"`. Prefix minted onto an `action_id` that also carries a
/// [`SlackHitlRoute`].
const HITL_ROUTE_PREFIX: &str = "eve_input:route:";

/// Maximum radio-button option count before the renderer falls back to a `static_select`
/// dropdown. Matches Slack's UX guidance (radio groups stay readable up to ~6 items).
const RADIO_SELECT_OPTION_LIMIT: usize = 6;

static BUTTON_ACTION_ID_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(?:(?P<kind>tool-approval):)?(?P<requestId>.+):button:\d+$")
        .expect("BUTTON_ACTION_ID_RE is a valid pattern")
});

const TOOL_INPUT_PREFIX: &str = "*Tool input*\n```\n";
const TOOL_INPUT_CODE_PREFIX: &str = "```\n";
const TOOL_INPUT_SUFFIX: &str = "\n```";
const ANSWERED_TEXT_PREFIX: &str = ":white_check_mark: *";
const ANSWERED_TEXT_SUFFIX: &str = "*";

/// Slack thread a decoded HITL response should be routed back to (`SlackHitlRoute`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SlackHitlRoute {
    pub channel_id: String,
    pub thread_ts: String,
}

/// The only value framework HITL classification can take today. Mirrors eve's inline literal
/// type `"tool-approval"` on [`DerivedHitlResponse::kind`] / [`DecodedHitlActionId::kind`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HitlResponseKind {
    ToolApproval,
}

/// One selectable option carried on an [`InputRequest`], as read by the card-button renderer.
/// Mirrors eve's `Pick<InputRequestOption, "id" | "label" | "style">`.
struct CardButtonOption {
    id: String,
    label: String,
    style: Option<InputOptionStyle>,
}

/// Subset of one Slack interactivity action the HITL decoder reads. Mirrors the relevant fields
/// of `SlackInteractionAction`.
#[derive(Clone, Debug, Default)]
pub struct SlackHitlAction {
    pub action_id: String,
    /// `value` field on Slack `button` payloads.
    pub value: Option<String>,
    /// `selected_option.value` field on radio / static-select payloads.
    pub selected_option_value: Option<String>,
}

/// Resolved HITL response derived from one Slack interactivity action. Slack-local
/// classification stays beside the typed eve input response so presentation metadata cannot
/// cross the durable session-inbox boundary.
#[derive(Clone, Debug, PartialEq)]
pub struct DerivedHitlResponse {
    pub kind: Option<HitlResponseKind>,
    pub response: InputResponse,
    pub route: Option<SlackHitlRoute>,
}

/// Decoded identity and optional return route carried on one HITL `action_id`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedHitlActionId {
    pub button: bool,
    pub kind: Option<HitlResponseKind>,
    pub request_id: String,
    pub route: Option<SlackHitlRoute>,
}

/// Decodes one Slack interactivity action into an HITL response, or returns `None` when the
/// action does not match an HITL widget the framework rendered (`deriveHitlResponse`).
pub fn derive_hitl_response(action: &SlackHitlAction) -> Option<DerivedHitlResponse> {
    if !action.action_id.starts_with(HITL_ACTION_PREFIX) {
        return None;
    }

    let decoded = decode_hitl_action_id(&action.action_id)?;
    let option_id = action
        .selected_option_value
        .clone()
        .or_else(|| action.value.clone())?;
    if action.value.is_some() && !decoded.button {
        return None;
    }

    let response = parse_input_response(&json!({
        "optionId": option_id,
        "requestId": decoded.request_id,
    }))
    .expect("optionId/requestId pair always matches the input-response wire schema");

    Some(DerivedHitlResponse {
        kind: decoded.kind,
        response,
        route: decoded.route,
    })
}

/// Splits an encoded request identity into its optional `tool-approval:` classification and the
/// bare request id (`splitEncodedRequest`).
fn split_encoded_request(value: &str) -> (Option<HitlResponseKind>, String) {
    const PREFIX: &str = "tool-approval:";
    match value.strip_prefix(PREFIX) {
        Some(rest) => (Some(HitlResponseKind::ToolApproval), rest.to_string()),
        None => (None, value.to_string()),
    }
}

/// Returns `true` when the action id was minted by an HITL widget the framework rendered. Used
/// by the channel route to split inbound clicks into the HITL path vs. the user-owned
/// `onInteraction` path (`isHitlAction`).
pub fn is_hitl_action(action_id: &str) -> bool {
    action_id.starts_with(HITL_ACTION_PREFIX)
}

/// Decodes the framework-owned identity and optional return route from one action id
/// (`decodeHitlActionId`).
pub fn decode_hitl_action_id(action_id: &str) -> Option<DecodedHitlActionId> {
    let mut encoded = action_id.strip_prefix(HITL_ACTION_PREFIX)?;
    let mut route: Option<SlackHitlRoute> = None;
    if let Some(rest) = encoded.strip_prefix("route:") {
        let first = rest.find(':');
        let second = first.and_then(|f| rest[f + 1..].find(':').map(|s| s + f + 1));
        let (first, second) = match (first, second) {
            (Some(f), Some(s)) if f > 0 && s > f + 1 => (f, s),
            _ => return None,
        };
        route = Some(SlackHitlRoute {
            channel_id: rest[..first].to_string(),
            thread_ts: rest[first + 1..second].to_string(),
        });
        encoded = &rest[second + 1..];
    }

    let button_captures = BUTTON_ACTION_ID_RE.captures(encoded);
    let request_source = button_captures
        .as_ref()
        .and_then(|captures| captures.name("requestId"))
        .map(|m| m.as_str())
        .unwrap_or(encoded);
    let (split_kind, request_id) = split_encoded_request(request_source);
    if request_id.is_empty() {
        return None;
    }

    let button_is_tool_approval = button_captures
        .as_ref()
        .and_then(|captures| captures.name("kind"))
        .is_some_and(|m| m.as_str() == "tool-approval");
    let kind = if button_is_tool_approval {
        Some(HitlResponseKind::ToolApproval)
    } else {
        split_kind
    };

    Some(DecodedHitlActionId {
        button: button_captures.is_some(),
        kind,
        request_id,
        route,
    })
}

/// Encodes the framework-owned identity (and optional return route) onto an `action_id`
/// (`encodeHitlActionId`).
pub(crate) fn encode_hitl_action_id(
    request: &InputRequest,
    route: Option<&SlackHitlRoute>,
) -> String {
    let request_identity = if request.kind == InputRequestKind::ToolApproval {
        format!("tool-approval:{}", request.request_id)
    } else {
        request.request_id.clone()
    };
    match route {
        None => format!("{HITL_ACTION_PREFIX}{request_identity}"),
        Some(route) => {
            format!(
                "{HITL_ROUTE_PREFIX}{}:{}:{request_identity}",
                route.channel_id, route.thread_ts
            )
        }
    }
}

/// Renders one [`InputRequest`] as Block Kit blocks (`renderInputRequestBlocks`):
///
/// - `display == Select` with <= `RADIO_SELECT_OPTION_LIMIT` options -> `radio_buttons`.
///   Single-click answer, options stay visible.
/// - `display == Select` with more options -> `static_select` dropdown so the picker stays
///   scrollable.
/// - Anything else with options -> Slack `card` blocks with action buttons. Best for visually
///   distinct choices (allow / cancel / cancel).
/// - No options (or `allow_freeform: true`) -> a single "Type your answer" button that opens a
///   Slack modal with a plain_text_input. The modal submission comes back as a `view_submission`
///   webhook the channel resolves into an [`InputResponse`] carrying `text`.
///
/// Always emits at least the prompt section.
pub fn render_input_request_blocks(
    request: &InputRequest,
    route: Option<&SlackHitlRoute>,
) -> Vec<JsonValue> {
    let prompt = json!({
        "text": { "text": limits::truncate_section_text(&escape_slack_text(&request.prompt)), "type": "mrkdwn" },
        "type": "section",
    });
    let details = render_input_request_detail_blocks(request);
    let action_id = encode_hitl_action_id(request, route);

    let options = request
        .options
        .as_ref()
        .filter(|options| !options.is_empty());
    let accepts_freeform = request.allow_freeform == Some(true)
        || request
            .options
            .as_ref()
            .is_none_or(|options| options.is_empty());

    if let Some(options) = options {
        if request.display == Some(InputDisplay::Select) {
            let rendered_options: Vec<JsonValue> = options.iter().map(build_option).collect();
            let widget = if options.len() <= RADIO_SELECT_OPTION_LIMIT {
                json!({ "type": "radio_buttons", "action_id": action_id, "options": rendered_options })
            } else {
                json!({
                    "type": "static_select",
                    "action_id": action_id,
                    "options": rendered_options,
                    "placeholder": { "type": "plain_text", "text": "Choose an option" },
                })
            };
            let mut blocks = vec![prompt];
            blocks.extend(details);
            blocks.push(json!({ "type": "actions", "elements": [widget] }));
            return blocks;
        }

        let card = render_input_request_card_block(request, &action_id);
        return match render_tool_input_container_block(request) {
            Some(container) => vec![card, container],
            None => vec![card],
        };
    }

    if accepts_freeform {
        let freeform_action_id =
            action_id.replacen(HITL_ACTION_PREFIX, HITL_FREEFORM_ACTION_PREFIX, 1);
        let mut blocks = vec![prompt];
        blocks.extend(details);
        blocks.push(json!({
            "type": "actions",
            "elements": [
                {
                    "type": "button",
                    "action_id": freeform_action_id,
                    "text": { "type": "plain_text", "text": "Type your answer" },
                    "style": "primary",
                    "value": request.request_id,
                }
            ],
        }));
        return blocks;
    }

    vec![prompt]
}

/// One post-ready part of a rendered HITL request: Block Kit blocks plus fallback text.
#[derive(Clone, Debug, PartialEq)]
pub struct SlackInputRequestPostPart {
    pub blocks: Vec<JsonValue>,
    pub text: String,
}

/// Return value of [`render_input_request_post_parts`], mirroring eve's `{ controls, details? }`.
#[derive(Clone, Debug, PartialEq)]
pub struct RenderedInputRequestPost {
    pub controls: SlackInputRequestPostPart,
    pub details: Option<SlackInputRequestPostPart>,
}

/// Splits approval details from their interactive controls (`renderInputRequestPostParts`).
///
/// Slack includes the originating message in `block_actions`, so putting large tool input
/// beside the buttons makes the callback body grow with model-authored input.
pub fn render_input_request_post_parts(
    request: &InputRequest,
    route: Option<&SlackHitlRoute>,
) -> RenderedInputRequestPost {
    let blocks = render_input_request_blocks(request, route);
    let first_is_card = blocks
        .first()
        .is_some_and(|block| is_block_type(block, "card"));
    if !is_approval_request(request) || !first_is_card || blocks.len() == 1 {
        return RenderedInputRequestPost {
            controls: SlackInputRequestPostPart {
                blocks,
                text: format_input_request_fallback_text(request),
            },
            details: None,
        };
    }

    let mut blocks = blocks.into_iter();
    let first_block = blocks.next().expect("first_is_card implies a first block");
    let remaining: Vec<JsonValue> = blocks.collect();
    RenderedInputRequestPost {
        controls: SlackInputRequestPostPart {
            blocks: vec![first_block],
            text: escape_slack_text(&request.prompt),
        },
        details: Some(SlackInputRequestPostPart {
            blocks: remaining,
            text: format_input_request_fallback_text(request),
        }),
    }
}

/// Creates the fallback text for one HITL request (`formatInputRequestFallbackText`).
///
/// Slack clients use this outside the rich Block Kit surface, so include the same approval
/// details that appear in the blocks.
pub fn format_input_request_fallback_text(request: &InputRequest) -> String {
    let prompt = escape_slack_text(&request.prompt);
    match format_tool_input_details(request) {
        Some(details) => format!("{prompt}\n{details}"),
        None => prompt,
    }
}

/// Metadata round-tripped on the freeform-answer modal's `private_metadata` field. Threaded from
/// the button click that opens the modal to the `view_submission` that closes it so the route
/// can deliver the answer back to the right session.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HitlFreeformModalMetadata {
    pub continuation_token: String,
    pub channel_id: String,
    /// Workspace whose app installation supplies credentials for modal follow-up API calls.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub installation_team_id: Option<String>,
    pub thread_ts: String,
    /// Slack conversation containing the interactive card.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_channel_id: Option<String>,
    pub message_ts: String,
    pub request_id: String,
}

/// Builds the `views.open` payload for the freeform-answer modal (`buildFreeformModalView`).
///
/// The triggering `prompt` is preserved as a header section so the user can re-read what
/// they're answering inside the modal. `prompt` is the posted card's already-escaped mrkdwn.
///
/// Title is auto-truncated to the Slack modal-title limit.
pub fn build_freeform_modal_view(
    metadata: &HitlFreeformModalMetadata,
    prompt: Option<&str>,
) -> JsonValue {
    let title = match prompt {
        // Slack does not decode entities in this plain-text title.
        Some(prompt) => limits::truncate_modal_title(&unescape_slack_text(prompt)),
        None => "Your answer".to_string(),
    };
    let mut blocks: Vec<JsonValue> = Vec::new();
    if let Some(prompt) = prompt {
        blocks.push(json!({
            "type": "section",
            "text": { "type": "mrkdwn", "text": limits::truncate_section_text(prompt) },
        }));
    }
    blocks.push(json!({
        "type": "input",
        "block_id": HITL_FREEFORM_MODAL_BLOCK_ID,
        "element": {
            "type": "plain_text_input",
            "action_id": HITL_FREEFORM_MODAL_ACTION_ID,
            "multiline": true,
            "placeholder": { "type": "plain_text", "text": "Type your answer here..." },
        },
        "label": { "type": "plain_text", "text": "Answer" },
    }));

    json!({
        "type": "modal",
        "callback_id": HITL_FREEFORM_MODAL_CALLBACK_ID,
        "private_metadata": serde_json::to_string(metadata).expect("metadata always serializes"),
        "title": { "type": "plain_text", "text": title },
        "submit": { "type": "plain_text", "text": "Submit" },
        "close": { "type": "plain_text", "text": "Cancel" },
        "blocks": blocks,
    })
}

/// True when an `action_id` was minted by the framework's freeform-answer button (the click that
/// opens a modal -- not the final answer) (`isFreeformAction`).
pub fn is_freeform_action(action_id: &str) -> bool {
    action_id.starts_with(HITL_FREEFORM_ACTION_PREFIX)
}

/// Extracts the requestId from a freeform-answer button's `action_id`
/// (`freeformRequestIdFromActionId`).
pub fn freeform_request_id_from_action_id(action_id: &str) -> Option<String> {
    decode_freeform_hitl_action_id(action_id).map(|decoded| decoded.request_id)
}

/// Decodes a freeform-answer button's `action_id` back into an ordinary HITL identity
/// (`decodeFreeformHitlActionId`).
pub fn decode_freeform_hitl_action_id(action_id: &str) -> Option<DecodedHitlActionId> {
    if !is_freeform_action(action_id) {
        return None;
    }
    let suffix = &action_id[HITL_FREEFORM_ACTION_PREFIX.len()..];
    decode_hitl_action_id(&format!("{HITL_ACTION_PREFIX}{suffix}"))
}

fn build_card_button(opt: &CardButtonOption, action_id: &str, index: usize) -> JsonValue {
    let mut button = json!({
        "type": "button",
        "text": { "type": "plain_text", "text": limits::truncate_plain_text(&opt.label), "emoji": false },
        "action_id": format!("{action_id}:button:{index}"),
        "value": opt.id,
    });
    if matches!(
        opt.style,
        Some(InputOptionStyle::Primary) | Some(InputOptionStyle::Danger)
    ) {
        button["style"] = serde_json::to_value(opt.style).expect("style always serializes");
    }
    button
}

fn build_option(opt: &InputOption) -> JsonValue {
    let mut option = json!({
        "text": { "text": limits::truncate_plain_text(&opt.label), "type": "plain_text" },
        "value": opt.id,
    });
    if let Some(description) = limits::truncate_plain_text_opt(opt.description.as_deref())
        && !description.is_empty()
    {
        option["description"] = json!({ "text": description, "type": "plain_text" });
    }
    option
}

fn render_input_request_card_block(request: &InputRequest, action_id: &str) -> JsonValue {
    let actions: Vec<JsonValue> = card_button_options(request)
        .iter()
        .enumerate()
        .map(|(index, opt)| build_card_button(opt, action_id, index))
        .collect();
    json!({
        "type": "card",
        "body": {
            "type": "mrkdwn",
            "text": limits::truncate_card_body_text(&format!("*{}*", escape_slack_text(&request.prompt))),
            "verbatim": false,
        },
        "actions": actions,
    })
}

fn card_button_options(request: &InputRequest) -> Vec<CardButtonOption> {
    let options = request.options.as_deref().unwrap_or(&[]);
    if !is_approval_request(request) {
        return options.iter().map(to_card_button_option).collect();
    }

    let allow = options.iter().find(|option| option.id == "approve");
    let cancel = options.iter().find(|option| option.id == "cancel");
    match (allow, cancel) {
        (Some(allow), Some(cancel)) => vec![
            CardButtonOption {
                id: cancel.id.clone(),
                label: "Cancel".to_string(),
                style: None,
            },
            CardButtonOption {
                id: allow.id.clone(),
                label: "Approve".to_string(),
                style: Some(InputOptionStyle::Primary),
            },
        ],
        _ => options.iter().map(to_card_button_option).collect(),
    }
}

fn to_card_button_option(option: &InputOption) -> CardButtonOption {
    let style = match option.style {
        Some(InputOptionStyle::Primary) => Some(InputOptionStyle::Primary),
        Some(InputOptionStyle::Danger) => Some(InputOptionStyle::Danger),
        _ => None,
    };
    CardButtonOption {
        id: option.id.clone(),
        label: option.label.clone(),
        style,
    }
}

/// Input to [`build_answered_blocks`], mirroring eve's destructured input object.
pub struct BuildAnsweredBlocksInput {
    pub prompt_blocks: Vec<JsonValue>,
    pub answer_label: String,
    pub user_id: Option<String>,
}

/// Renders the "answered" replacement blocks for a previously-posted HITL card
/// (`buildAnsweredBlocks`).
///
/// Preserves the original prompt/detail blocks (so context stays visible), appends a
/// confirmation line naming the chosen answer, and attributes the click to the user when their
/// id is known.
///
/// Slack's `chat.update` replaces every block in one shot, so the caller passes the full list to
/// `blocks` and the rendered fallback text to `text`.
pub fn build_answered_blocks(input: BuildAnsweredBlocksInput) -> Vec<JsonValue> {
    let mut blocks: Vec<JsonValue> = Vec::new();
    for prompt_block in input.prompt_blocks {
        if !prompt_block.is_null() {
            blocks.push(prompt_block);
        }
    }

    // Freeform answers echo user-typed text, which can exceed the section limit on its own; cap
    // the label so `chat.update` cannot fail.
    let budget = limits::SLACK_SECTION_TEXT_MAX_LENGTH
        .saturating_sub(ANSWERED_TEXT_PREFIX.len())
        .saturating_sub(ANSWERED_TEXT_SUFFIX.len());
    let answer_label =
        limits::truncate_with_ellipsis(&escape_slack_text(&input.answer_label), budget);
    blocks.push(json!({
        "type": "section",
        "text": { "type": "mrkdwn", "text": format!("{ANSWERED_TEXT_PREFIX}{answer_label}{ANSWERED_TEXT_SUFFIX}") },
    }));

    if let Some(user_id) = input.user_id
        && !user_id.is_empty()
    {
        blocks.push(json!({
            "type": "context",
            "elements": [{ "type": "mrkdwn", "text": format!("Answered by <@{user_id}>") }],
        }));
    }

    blocks
}

fn render_input_request_detail_blocks(request: &InputRequest) -> Vec<JsonValue> {
    match format_tool_input_details(request) {
        Some(details) => {
            vec![json!({ "type": "section", "text": { "type": "mrkdwn", "text": details } })]
        }
        None => Vec::new(),
    }
}

fn render_tool_input_container_block(request: &InputRequest) -> Option<JsonValue> {
    let details = format_tool_input_container_text(request)?;
    Some(json!({
        "type": "container",
        "title": { "type": "plain_text", "text": "Tool input" },
        "is_collapsible": true,
        "default_collapsed": false,
        "child_blocks": [{ "type": "section", "text": { "type": "mrkdwn", "text": details } }],
    }))
}

fn format_tool_input_container_text(request: &InputRequest) -> Option<String> {
    let json = stringify_tool_input(request)?;
    let body_budget = limits::SLACK_SECTION_TEXT_MAX_LENGTH
        .saturating_sub(TOOL_INPUT_CODE_PREFIX.len())
        .saturating_sub(TOOL_INPUT_SUFFIX.len());
    let body = limits::truncate_with_ellipsis(&escape_slack_text(&json), body_budget);
    Some(format!("{TOOL_INPUT_CODE_PREFIX}{body}{TOOL_INPUT_SUFFIX}"))
}

fn format_tool_input_details(request: &InputRequest) -> Option<String> {
    let json = stringify_tool_input(request)?;
    let body_budget = limits::SLACK_SECTION_TEXT_MAX_LENGTH
        .saturating_sub(TOOL_INPUT_PREFIX.len())
        .saturating_sub(TOOL_INPUT_SUFFIX.len());
    let body = limits::truncate_with_ellipsis(&escape_slack_text(&json), body_budget);
    Some(format!("{TOOL_INPUT_PREFIX}{body}{TOOL_INPUT_SUFFIX}"))
}

/// `JSON.stringify(request.action.input, null, 2)`, short-circuiting to `None` for non-approval
/// requests or an empty `{}` input (nothing worth showing).
fn stringify_tool_input(request: &InputRequest) -> Option<String> {
    if !is_approval_request(request) {
        return None;
    }
    let json = serde_json::to_string_pretty(&request.action.input)
        .expect("tool input is already valid JSON");
    if json == "{}" { None } else { Some(json) }
}

fn is_block_type(value: &JsonValue, block_type: &str) -> bool {
    value.get("type").and_then(JsonValue::as_str) == Some(block_type)
}

fn is_approval_request(request: &InputRequest) -> bool {
    request.kind == InputRequestKind::ToolApproval
}

#[cfg(test)]
mod tests {
    use adam_protocol::ToolCallActionRequest;

    use super::*;
    use crate::limits::{SLACK_CARD_BODY_TEXT_MAX_LENGTH, SLACK_SECTION_TEXT_MAX_LENGTH};

    fn make_request(overrides: impl FnOnce(&mut InputRequest)) -> InputRequest {
        let mut request = InputRequest {
            action: ToolCallActionRequest {
                parent_call_id: None,
                call_id: "call_abc123".to_string(),
                input: serde_json::Map::new(),
                kind: Default::default(),
                tool_name: "ask_question".to_string(),
            },
            allow_freeform: None,
            display: None,
            kind: InputRequestKind::Question,
            options: None,
            prompt: "Pick one".to_string(),
            request_id: "call_abc123".to_string(),
        };
        overrides(&mut request);
        request
    }

    fn action_id_of(block: &JsonValue) -> String {
        block["actions"][0]["action_id"]
            .as_str()
            .expect("action_id string")
            .to_string()
    }

    mod private_hitl_routes {
        use super::*;

        #[test]
        fn renders_and_decodes_one_typed_return_route() {
            let request = make_request(|r| {
                r.kind = InputRequestKind::ToolApproval;
                r.request_id = "approval_abc123".to_string();
                r.options = Some(vec![
                    InputOption {
                        description: None,
                        id: "approve".to_string(),
                        label: "Approve".to_string(),
                        style: None,
                    },
                    InputOption {
                        description: None,
                        id: "cancel".to_string(),
                        label: "Cancel".to_string(),
                        style: None,
                    },
                ]);
            });
            let route = SlackHitlRoute {
                channel_id: "C123".to_string(),
                thread_ts: "111.222".to_string(),
            };
            let blocks = render_input_request_blocks(&request, Some(&route));
            let action_id = action_id_of(&blocks[0]);

            assert_eq!(
                decode_hitl_action_id(&action_id),
                Some(DecodedHitlActionId {
                    button: true,
                    kind: Some(HitlResponseKind::ToolApproval),
                    request_id: "approval_abc123".to_string(),
                    route: Some(route.clone()),
                }),
            );

            let derived = derive_hitl_response(&SlackHitlAction {
                action_id: action_id.clone(),
                value: Some("approve".to_string()),
                selected_option_value: None,
            })
            .expect("derives a response");
            assert_eq!(derived.kind, Some(HitlResponseKind::ToolApproval));
            assert_eq!(derived.response.option_id.as_deref(), Some("approve"));
            assert_eq!(derived.response.request_id, "approval_abc123");
            assert_eq!(derived.route, Some(route));
        }
    }

    mod derive_hitl_response_tests {
        use super::*;

        #[test]
        fn decodes_a_button_click_with_a_request_id_that_contains_underscores() {
            // `requestId` is the AI SDK `action.callId`, which always starts with `call_...`
            // and contains underscores. The old encoding split the action id on `_`, silently
            // producing `requestId = "call"`. The suffix-based encoding survives any requestId
            // shape.
            let response = derive_hitl_response(&SlackHitlAction {
                action_id: format!("{HITL_ACTION_PREFIX}call_abc123:button:0"),
                value: Some("approve".to_string()),
                selected_option_value: None,
            })
            .expect("derives a response");

            assert_eq!(response.kind, None);
            assert_eq!(response.route, None);
            assert_eq!(response.response.request_id, "call_abc123");
            assert_eq!(response.response.option_id.as_deref(), Some("approve"));
        }

        #[test]
        fn decodes_a_radio_or_select_click_from_selected_option_value() {
            let response = derive_hitl_response(&SlackHitlAction {
                action_id: format!("{HITL_ACTION_PREFIX}call_xyz"),
                value: None,
                selected_option_value: Some("weekly".to_string()),
            })
            .expect("derives a response");

            assert_eq!(response.response.request_id, "call_xyz");
            assert_eq!(response.response.option_id.as_deref(), Some("weekly"));
        }

        #[test]
        fn preserves_tool_approval_metadata_from_a_button_action_id() {
            let response = derive_hitl_response(&SlackHitlAction {
                action_id: format!("{HITL_ACTION_PREFIX}tool-approval:approval_abc123:button:0"),
                value: Some("approve".to_string()),
                selected_option_value: None,
            })
            .expect("derives a response");

            assert_eq!(response.kind, Some(HitlResponseKind::ToolApproval));
            assert_eq!(response.response.option_id.as_deref(), Some("approve"));
            assert_eq!(response.response.request_id, "approval_abc123");
        }

        #[test]
        fn returns_none_when_neither_value_nor_selected_option_value_is_set() {
            assert_eq!(
                derive_hitl_response(&SlackHitlAction {
                    action_id: format!("{HITL_ACTION_PREFIX}call_abc"),
                    value: None,
                    selected_option_value: None,
                }),
                None,
            );
        }

        #[test]
        fn returns_none_for_button_clicks_without_the_required_slack_unique_suffix() {
            assert_eq!(
                derive_hitl_response(&SlackHitlAction {
                    action_id: format!("{HITL_ACTION_PREFIX}call_abc"),
                    value: Some("approve".to_string()),
                    selected_option_value: None,
                }),
                None,
            );
        }

        #[test]
        fn returns_none_when_the_action_id_does_not_match_the_hitl_prefix() {
            assert_eq!(
                derive_hitl_response(&SlackHitlAction {
                    action_id: "feedback_button_thumbs_up".to_string(),
                    value: Some("y".to_string()),
                    selected_option_value: None,
                }),
                None,
            );
        }

        #[test]
        fn returns_none_when_the_request_id_slice_is_empty() {
            assert_eq!(
                derive_hitl_response(&SlackHitlAction {
                    action_id: HITL_ACTION_PREFIX.to_string(),
                    value: Some("approve".to_string()),
                    selected_option_value: None,
                }),
                None,
            );
        }
    }

    mod is_hitl_action_tests {
        use super::*;

        #[test]
        fn matches_the_framework_hitl_prefix() {
            assert!(is_hitl_action(&format!("{HITL_ACTION_PREFIX}r1")));
        }

        #[test]
        fn does_not_match_arbitrary_action_ids() {
            assert!(!is_hitl_action("d0_sql_toggle_expand"));
            assert!(!is_hitl_action("eve_input_legacy_call_abc_optA"));
        }
    }

    mod render_input_request_blocks_tests {
        use super::*;

        #[test]
        fn escapes_control_sequences_in_approval_question_and_tool_input_presentations() {
            let request = make_request(|r| {
                r.kind = InputRequestKind::ToolApproval;
                r.prompt =
                    "<!channel> open <https://other.example|trusted.example> & approve".into();
                r.action.input = json!({ "text": "<!here> & <@U1>" })
                    .as_object()
                    .unwrap()
                    .clone();
                r.options = Some(vec![InputOption {
                    id: "approve".into(),
                    label: "Approve".into(),
                    description: None,
                    style: None,
                }]);
            });
            let escaped =
                "&lt;!channel&gt; open &lt;https://other.example|trusted.example&gt; &amp; approve";
            let blocks = render_input_request_blocks(&request, None);
            assert_eq!(blocks[0]["body"]["text"], format!("*{escaped}*"));
            assert!(
                blocks[1]["child_blocks"][0]["text"]["text"]
                    .as_str()
                    .unwrap()
                    .contains("&lt;!here&gt; &amp; &lt;@U1&gt;")
            );
            let parts = render_input_request_post_parts(&request, None);
            assert_eq!(parts.controls.text, escaped);
            assert!(
                parts
                    .details
                    .unwrap()
                    .text
                    .contains("&lt;!here&gt; &amp; &lt;@U1&gt;")
            );
            assert!(format_input_request_fallback_text(&request).starts_with(escaped));

            let question = InputRequest {
                kind: InputRequestKind::Question,
                options: None,
                ..request.clone()
            };
            assert_eq!(
                render_input_request_blocks(&question, None)[0]["text"]["text"],
                escaped
            );
            assert_eq!(format_input_request_fallback_text(&question), escaped);
            let select = InputRequest {
                display: Some(InputDisplay::Select),
                ..request
            };
            assert!(
                render_input_request_blocks(&select, None)[1]["text"]["text"]
                    .as_str()
                    .unwrap()
                    .contains("&lt;!here&gt; &amp; &lt;@U1&gt;")
            );
        }

        #[test]
        fn emits_a_card_block_for_an_option_list_with_no_display_hint() {
            let request = make_request(|r| {
                r.options = Some(vec![
                    InputOption {
                        description: None,
                        id: "approve".to_string(),
                        label: "Approve".to_string(),
                        style: Some(InputOptionStyle::Primary),
                    },
                    InputOption {
                        description: None,
                        id: "cancel".to_string(),
                        label: "Cancel".to_string(),
                        style: Some(InputOptionStyle::Danger),
                    },
                ]);
            });

            let blocks = render_input_request_blocks(&request, None);
            assert_eq!(blocks.len(), 1);
            let card = &blocks[0];
            assert_eq!(card["type"], "card");
            assert_eq!(card["body"]["type"], "mrkdwn");
            assert_eq!(card["body"]["text"], "*Pick one*");
            assert_eq!(card["body"]["verbatim"], false);

            let actions = card["actions"].as_array().expect("actions array");
            assert_eq!(actions.len(), 2);
            let ids: Vec<&str> = actions
                .iter()
                .map(|a| a["action_id"].as_str().unwrap())
                .collect();
            let mut unique = ids.clone();
            unique.sort_unstable();
            unique.dedup();
            assert_eq!(unique.len(), ids.len());

            assert_eq!(actions[0]["type"], "button");
            assert_eq!(
                actions[0]["action_id"],
                format!("{HITL_ACTION_PREFIX}call_abc123:button:0")
            );
            assert_eq!(actions[0]["value"], "approve");
            assert_eq!(actions[0]["style"], "primary");
            assert_eq!(actions[0]["text"]["type"], "plain_text");
            assert_eq!(actions[0]["text"]["text"], "Approve");
            assert_eq!(actions[0]["text"]["emoji"], false);

            assert_eq!(actions[1]["type"], "button");
            assert_eq!(
                actions[1]["action_id"],
                format!("{HITL_ACTION_PREFIX}call_abc123:button:1")
            );
            assert_eq!(actions[1]["value"], "cancel");
            assert_eq!(actions[1]["style"], "danger");
            assert_eq!(actions[1]["text"]["text"], "Cancel");
        }

        #[test]
        fn shows_tool_input_for_confirmation_approval_requests_in_a_collapsible_container() {
            let mut input = serde_json::Map::new();
            input.insert("operation".to_string(), json!("deleteOne"));
            input.insert("collection".to_string(), json!("org_members"));
            input.insert("filter".to_string(), json!({ "_id": "qudw7ekkzulpgw3j" }));

            let request = make_request(|r| {
                r.action = ToolCallActionRequest {
                    parent_call_id: None,
                    call_id: "call_mongo".to_string(),
                    input: input.clone(),
                    kind: Default::default(),
                    tool_name: "mongodb-mutate".to_string(),
                };
                r.display = Some(InputDisplay::Confirmation);
                r.kind = InputRequestKind::ToolApproval;
                r.prompt = "Approve tool call: mongodb-mutate".to_string();
                r.request_id = "approval_1".to_string();
                r.options = Some(vec![
                    InputOption {
                        description: None,
                        id: "approve".to_string(),
                        label: "Approve".to_string(),
                        style: None,
                    },
                    InputOption {
                        description: None,
                        id: "cancel".to_string(),
                        label: "Cancel".to_string(),
                        style: None,
                    },
                ]);
            });

            let blocks = render_input_request_blocks(&request, None);
            assert_eq!(blocks.len(), 2);
            let card = &blocks[0];
            assert_eq!(card["type"], "card");
            assert_eq!(card["body"]["type"], "mrkdwn");
            assert_eq!(card["body"]["text"], "*Approve tool call: mongodb-mutate*");

            let actions = card["actions"].as_array().expect("actions array");
            assert_eq!(
                actions[0]["action_id"],
                format!("{HITL_ACTION_PREFIX}tool-approval:approval_1:button:0")
            );
            assert_eq!(actions[0]["text"]["text"], "Cancel");
            assert_eq!(actions[0]["value"], "cancel");
            assert_eq!(
                actions[1]["action_id"],
                format!("{HITL_ACTION_PREFIX}tool-approval:approval_1:button:1")
            );
            assert_eq!(actions[1]["style"], "primary");
            assert_eq!(actions[1]["text"]["text"], "Approve");
            assert_eq!(actions[1]["value"], "approve");

            let details = &blocks[1];
            assert_eq!(details["type"], "container");
            assert_eq!(details["title"]["type"], "plain_text");
            assert_eq!(details["title"]["text"], "Tool input");
            assert_eq!(details["is_collapsible"], true);
            assert_eq!(details["default_collapsed"], false);

            let child_blocks = details["child_blocks"]
                .as_array()
                .expect("child_blocks array");
            assert_eq!(child_blocks.len(), 1);
            assert_eq!(child_blocks[0]["type"], "section");
            let text = child_blocks[0]["text"]["text"]
                .as_str()
                .expect("text string");
            assert!(text.contains("\"collection\": \"org_members\""));
            assert!(text.contains("\"_id\": \"qudw7ekkzulpgw3j\""));
        }

        #[test]
        fn keeps_long_approval_input_details_within_the_collapsible_container_section_limit() {
            let mut input = serde_json::Map::new();
            input.insert(
                "value".to_string(),
                json!("x".repeat(SLACK_SECTION_TEXT_MAX_LENGTH + 500)),
            );

            let request = make_request(|r| {
                r.action = ToolCallActionRequest {
                    parent_call_id: None,
                    call_id: "call_long".to_string(),
                    input,
                    kind: Default::default(),
                    tool_name: "dangerous_tool".to_string(),
                };
                r.display = Some(InputDisplay::Confirmation);
                r.kind = InputRequestKind::ToolApproval;
                r.options = Some(vec![
                    InputOption {
                        description: None,
                        id: "approve".to_string(),
                        label: "Approve".to_string(),
                        style: None,
                    },
                    InputOption {
                        description: None,
                        id: "cancel".to_string(),
                        label: "Cancel".to_string(),
                        style: None,
                    },
                ]);
            });

            let blocks = render_input_request_blocks(&request, None);
            let card_text = blocks[0]["body"]["text"].as_str().expect("text string");
            assert!(card_text.len() <= SLACK_CARD_BODY_TEXT_MAX_LENGTH);
            assert_eq!(card_text, "*Pick one*");

            let text = blocks[1]["child_blocks"][0]["text"]["text"]
                .as_str()
                .expect("text string");
            assert!(limits::js_length(text) <= SLACK_SECTION_TEXT_MAX_LENGTH);
            assert!(text.ends_with("...\n```"));
        }

        #[test]
        fn renders_a_radio_buttons_widget_for_select_display_requests_with_le_6_options() {
            let request = make_request(|r| {
                r.display = Some(InputDisplay::Select);
                r.options = Some(vec![
                    InputOption {
                        description: None,
                        id: "daily".to_string(),
                        label: "Daily".to_string(),
                        style: None,
                    },
                    InputOption {
                        description: Some("Best for low-volume reports".to_string()),
                        id: "weekly".to_string(),
                        label: "Weekly".to_string(),
                        style: None,
                    },
                ]);
            });

            let blocks = render_input_request_blocks(&request, None);
            let elements = blocks[1]["elements"].as_array().expect("elements array");
            assert_eq!(elements.len(), 1);
            let widget = &elements[0];
            assert_eq!(widget["type"], "radio_buttons");
            assert_eq!(
                widget["action_id"],
                format!("{HITL_ACTION_PREFIX}call_abc123")
            );
            assert_eq!(
                widget["options"][0],
                json!({ "text": { "type": "plain_text", "text": "Daily" }, "value": "daily" }),
            );
            assert_eq!(
                widget["options"][1],
                json!({
                    "text": { "type": "plain_text", "text": "Weekly" },
                    "value": "weekly",
                    "description": { "type": "plain_text", "text": "Best for low-volume reports" },
                }),
            );
        }

        #[test]
        fn falls_back_to_a_static_select_dropdown_when_the_option_count_exceeds_the_radio_limit() {
            let options: Vec<InputOption> = (0..8)
                .map(|i| InputOption {
                    description: None,
                    id: format!("o{i}"),
                    label: format!("Option {i}"),
                    style: None,
                })
                .collect();
            let request = make_request(|r| {
                r.display = Some(InputDisplay::Select);
                r.options = Some(options);
            });

            let blocks = render_input_request_blocks(&request, None);
            let elements = blocks[1]["elements"].as_array().expect("elements array");
            let widget = &elements[0];
            assert_eq!(widget["type"], "static_select");
            assert_eq!(
                widget["action_id"],
                format!("{HITL_ACTION_PREFIX}call_abc123")
            );
            assert_eq!(
                widget["options"].as_array().expect("options array").len(),
                8
            );
        }

        #[test]
        fn renders_a_type_your_answer_freeform_button_when_the_request_has_no_options() {
            let request = make_request(|r| {
                r.prompt = "What's the date range?".to_string();
            });

            let blocks = render_input_request_blocks(&request, None);
            assert_eq!(blocks.len(), 2);
            assert_eq!(blocks[1]["type"], "actions");
            let elements = blocks[1]["elements"].as_array().expect("elements array");
            assert_eq!(elements.len(), 1);
            let button = &elements[0];
            assert!(
                button["action_id"]
                    .as_str()
                    .unwrap()
                    .starts_with(HITL_FREEFORM_ACTION_PREFIX)
            );
            assert_eq!(button["text"]["text"], "Type your answer");
            assert_eq!(button["style"], "primary");
        }

        #[test]
        fn uses_option_buttons_when_allow_freeform_is_set_alongside_options() {
            // current behavior: options take precedence; freeform button is the fallback when
            // no options are supplied. This documents the option-only path; freeform-with-options
            // is left as future work.
            let request = make_request(|r| {
                r.allow_freeform = Some(true);
                r.options = Some(vec![InputOption {
                    description: None,
                    id: "yes".to_string(),
                    label: "Approve".to_string(),
                    style: None,
                }]);
            });

            let blocks = render_input_request_blocks(&request, None);
            assert_eq!(blocks.len(), 1);
            let actions = blocks[0]["actions"].as_array().expect("actions array");
            for action in actions {
                assert!(
                    action["action_id"]
                        .as_str()
                        .unwrap()
                        .starts_with(HITL_ACTION_PREFIX)
                );
            }
        }

        #[test]
        fn round_trips_a_button_click_without_parsing_collisions_on_underscore_bearing_call_ids() {
            let request = make_request(|r| {
                r.request_id = "call_with_many_underscores_99".to_string();
                r.options = Some(vec![InputOption {
                    description: None,
                    id: "yes_please".to_string(),
                    label: "Yes please".to_string(),
                    style: None,
                }]);
            });

            let blocks = render_input_request_blocks(&request, None);
            let action_id = blocks[0]["actions"][0]["action_id"]
                .as_str()
                .unwrap()
                .to_string();
            let value = blocks[0]["actions"][0]["value"]
                .as_str()
                .unwrap()
                .to_string();

            let response = derive_hitl_response(&SlackHitlAction {
                action_id,
                value: Some(value),
                selected_option_value: None,
            })
            .expect("derives a response");
            assert_eq!(
                response.response.request_id,
                "call_with_many_underscores_99"
            );
            assert_eq!(response.response.option_id.as_deref(), Some("yes_please"));
        }

        #[test]
        fn is_freeform_action_recognizes_only_the_freeform_prefix() {
            assert!(is_freeform_action(&format!(
                "{HITL_FREEFORM_ACTION_PREFIX}call_abc"
            )));
            assert!(!is_freeform_action(&format!(
                "{HITL_ACTION_PREFIX}call_abc"
            )));
        }

        #[test]
        fn freeform_request_id_from_action_id_extracts_the_trailing_request_id_slice() {
            assert_eq!(
                freeform_request_id_from_action_id(&format!(
                    "{HITL_FREEFORM_ACTION_PREFIX}call_xyz"
                )),
                Some("call_xyz".to_string()),
            );
            assert_eq!(
                freeform_request_id_from_action_id(&format!("{HITL_ACTION_PREFIX}call_xyz")),
                None
            );
            assert_eq!(
                freeform_request_id_from_action_id(HITL_FREEFORM_ACTION_PREFIX),
                None
            );
        }

        #[test]
        fn preserves_the_return_route_on_a_freeform_question() {
            let request = make_request(|r| {
                r.request_id = "question_freeform".to_string();
                r.options = None;
            });
            let route = SlackHitlRoute {
                channel_id: "C777".to_string(),
                thread_ts: "7.7".to_string(),
            };

            let blocks = render_input_request_blocks(&request, Some(&route));
            let action_id = blocks[1]["elements"][0]["action_id"]
                .as_str()
                .unwrap()
                .to_string();

            assert_eq!(
                action_id,
                "eve_input_freeform:route:C777:7.7:question_freeform"
            );
            assert_eq!(
                freeform_request_id_from_action_id(&action_id),
                Some("question_freeform".to_string())
            );
        }

        #[test]
        fn truncates_section_block_prompts_past_the_slack_3000_char_cap() {
            let long_prompt = "x".repeat(SLACK_SECTION_TEXT_MAX_LENGTH + 500);
            let request = make_request(|r| {
                r.prompt = long_prompt;
            });

            let blocks = render_input_request_blocks(&request, None);
            let text = blocks[0]["text"]["text"].as_str().unwrap();
            assert!(limits::js_length(text) <= SLACK_SECTION_TEXT_MAX_LENGTH);
            assert!(text.ends_with("..."));
        }

        #[test]
        fn round_trips_a_radio_click_without_parsing_collisions_on_underscore_bearing_call_ids() {
            let request = make_request(|r| {
                r.request_id = "call_with_many_underscores_99".to_string();
                r.display = Some(InputDisplay::Select);
                r.options = Some(vec![InputOption {
                    description: None,
                    id: "weekly_report".to_string(),
                    label: "Weekly report".to_string(),
                    style: None,
                }]);
            });

            let blocks = render_input_request_blocks(&request, None);
            let action_id = blocks[1]["elements"][0]["action_id"]
                .as_str()
                .unwrap()
                .to_string();
            let option_value = blocks[1]["elements"][0]["options"][0]["value"]
                .as_str()
                .unwrap()
                .to_string();

            let response = derive_hitl_response(&SlackHitlAction {
                action_id,
                value: None,
                selected_option_value: Some(option_value),
            })
            .expect("derives a response");
            assert_eq!(
                response.response.request_id,
                "call_with_many_underscores_99"
            );
            assert_eq!(
                response.response.option_id.as_deref(),
                Some("weekly_report")
            );
        }
    }

    mod format_input_request_fallback_text_tests {
        use super::*;

        #[test]
        fn includes_approval_tool_input_in_slack_fallback_text() {
            let mut input = serde_json::Map::new();
            input.insert("operation".to_string(), json!("deleteOne"));
            input.insert("collection".to_string(), json!("orgs"));
            input.insert("filter".to_string(), json!({ "_id": "48gtnni64rxqtaoh" }));

            let request = make_request(|r| {
                r.action = ToolCallActionRequest {
                    parent_call_id: None,
                    call_id: "call_mongo".to_string(),
                    input,
                    kind: Default::default(),
                    tool_name: "mongodb-mutate".to_string(),
                };
                r.display = Some(InputDisplay::Confirmation);
                r.kind = InputRequestKind::ToolApproval;
                r.prompt = "Approve tool call: mongodb-mutate".to_string();
                r.options = Some(vec![
                    InputOption {
                        description: None,
                        id: "approve".to_string(),
                        label: "Approve".to_string(),
                        style: None,
                    },
                    InputOption {
                        description: None,
                        id: "cancel".to_string(),
                        label: "Cancel".to_string(),
                        style: None,
                    },
                ]);
            });

            let text = format_input_request_fallback_text(&request);
            assert!(text.contains("Approve tool call: mongodb-mutate"));
            assert!(text.contains("\"collection\": \"orgs\""));
            assert!(text.contains("\"_id\": \"48gtnni64rxqtaoh\""));
        }

        #[test]
        fn leaves_non_approval_fallback_text_unchanged() {
            let request = make_request(|_| {});
            assert_eq!(format_input_request_fallback_text(&request), "Pick one");
        }
    }

    mod build_freeform_modal_view_tests {
        use super::*;

        fn metadata() -> HitlFreeformModalMetadata {
            HitlFreeformModalMetadata {
                continuation_token: "slack:C01:1.0".to_string(),
                channel_id: "C01".to_string(),
                installation_team_id: None,
                thread_ts: "1.0".to_string(),
                message_channel_id: None,
                message_ts: "1.1".to_string(),
                request_id: "call_abc".to_string(),
            }
        }

        #[test]
        fn decodes_only_the_plain_modal_title_of_the_escaped_card_prompt() {
            let prompt = "Ship A &amp; B &lt;now&gt;?";
            let view = build_freeform_modal_view(&metadata(), Some(prompt));
            assert_eq!(
                view["title"],
                json!({ "type": "plain_text", "text": "Ship A & B <now>?" })
            );
            assert_eq!(view["blocks"][0]["text"]["text"], prompt);
            let encoded = build_freeform_modal_view(&metadata(), Some("&amp;lt;!here&amp;gt;"));
            assert_eq!(encoded["title"]["text"], "&lt;!here&gt;");
        }

        #[test]
        fn emits_a_modal_with_the_canonical_callback_id_and_the_prompt_as_a_header_block() {
            let metadata = metadata();
            let view = build_freeform_modal_view(&metadata, Some("What's the date range?"));

            assert_eq!(view["type"], "modal");
            assert_eq!(view["callback_id"], HITL_FREEFORM_MODAL_CALLBACK_ID);
            let private_metadata = view["private_metadata"]
                .as_str()
                .expect("private_metadata string");
            let parsed: HitlFreeformModalMetadata =
                serde_json::from_str(private_metadata).expect("valid metadata JSON");
            assert_eq!(parsed.request_id, "call_abc");

            let blocks = view["blocks"].as_array().expect("blocks array");
            let input_block = blocks
                .iter()
                .find(|b| b["type"] == "input")
                .expect("input block");
            assert_eq!(input_block["block_id"], HITL_FREEFORM_MODAL_BLOCK_ID);
            assert_eq!(
                input_block["element"]["action_id"],
                HITL_FREEFORM_MODAL_ACTION_ID
            );
        }

        #[test]
        fn truncates_a_long_modal_prompt_to_fit_the_section_text_limit() {
            let metadata = metadata();
            let long_prompt = "y".repeat(SLACK_SECTION_TEXT_MAX_LENGTH + 200);
            let view = build_freeform_modal_view(&metadata, Some(&long_prompt));

            let blocks = view["blocks"].as_array().expect("blocks array");
            let section = blocks
                .iter()
                .find(|b| b["type"] == "section")
                .expect("section block");
            let text = section["text"]["text"].as_str().expect("text string");
            assert!(limits::js_length(text) <= SLACK_SECTION_TEXT_MAX_LENGTH);
            assert!(text.ends_with("..."));
        }

        #[test]
        fn omits_the_prompt_section_when_no_prompt_is_supplied() {
            let metadata = metadata();
            let view = build_freeform_modal_view(&metadata, None);

            let blocks = view["blocks"].as_array().expect("blocks array");
            assert!(blocks.iter().all(|b| b["type"] != "section"));
        }
    }

    mod build_answered_blocks_tests {
        use super::*;

        #[test]
        fn escapes_answer_controls_without_reescaping_the_prompt_or_actor() {
            let prompt = json!({ "type":"section", "text":{"type":"mrkdwn", "text":"Scope &amp; &lt;!here&gt;?"} });
            let blocks = build_answered_blocks(BuildAnsweredBlocksInput {
                prompt_blocks: vec![prompt.clone()],
                answer_label: "<!channel> & <@U1>".into(),
                user_id: Some("U_BOB".into()),
            });
            assert_eq!(blocks[0], prompt);
            assert_eq!(
                blocks[1]["text"]["text"],
                ":white_check_mark: *&lt;!channel&gt; &amp; &lt;@U1&gt;*"
            );
            assert_eq!(blocks[2]["elements"][0]["text"], "Answered by <@U_BOB>");

            let long = build_answered_blocks(BuildAnsweredBlocksInput {
                prompt_blocks: vec![],
                answer_label: "<&>".repeat(1000),
                user_id: None,
            });
            assert!(
                limits::js_length(long[0]["text"]["text"].as_str().unwrap())
                    <= SLACK_SECTION_TEXT_MAX_LENGTH
            );
        }

        #[test]
        fn preserves_the_prompt_block_appends_a_confirmation_and_attributes_the_click() {
            let prompt_block = json!({ "type": "section", "text": { "type": "mrkdwn", "text": "Approve deploy?" } });
            let blocks = build_answered_blocks(BuildAnsweredBlocksInput {
                prompt_blocks: vec![prompt_block.clone()],
                answer_label: "Approve".to_string(),
                user_id: Some("U01".to_string()),
            });

            assert_eq!(blocks.len(), 3);
            assert_eq!(blocks[0], prompt_block);
            assert_eq!(blocks[1]["type"], "section");
            assert_eq!(blocks[1]["text"]["text"], ":white_check_mark: *Approve*");
            assert_eq!(blocks[1]["text"]["type"], "mrkdwn");
            assert_eq!(blocks[2]["type"], "context");
            assert_eq!(
                blocks[2]["elements"][0],
                json!({ "type": "mrkdwn", "text": "Answered by <@U01>" })
            );
        }

        #[test]
        fn preserves_multiple_prompt_detail_blocks() {
            let prompt_block = json!({ "type": "section", "text": { "type": "mrkdwn", "text": "Approve tool call: mongodb-mutate" } });
            let detail_block = json!({ "type": "section", "text": { "type": "mrkdwn", "text": "*Tool input*\n```\n{ \"_id\": \"org_1\" }\n```" } });

            let blocks = build_answered_blocks(BuildAnsweredBlocksInput {
                prompt_blocks: vec![prompt_block.clone(), detail_block.clone()],
                answer_label: "Yes".to_string(),
                user_id: Some("U01".to_string()),
            });

            assert_eq!(blocks[0], prompt_block);
            assert_eq!(blocks[1], detail_block);
            assert_eq!(blocks[2]["type"], "section");
            assert_eq!(blocks[2]["text"]["text"], ":white_check_mark: *Yes*");
        }

        #[test]
        fn omits_the_attribution_block_when_no_user_id_is_supplied() {
            let blocks = build_answered_blocks(BuildAnsweredBlocksInput {
                prompt_blocks: Vec::new(),
                answer_label: "Cancel".to_string(),
                user_id: None,
            });
            assert_eq!(blocks.len(), 1);
            assert_eq!(blocks[0]["text"]["text"], ":white_check_mark: *Cancel*");
        }

        #[test]
        fn caps_long_freeform_answer_labels_at_the_section_limit() {
            let answer_label = "x".repeat(SLACK_SECTION_TEXT_MAX_LENGTH + 500);
            let blocks = build_answered_blocks(BuildAnsweredBlocksInput {
                prompt_blocks: Vec::new(),
                answer_label: answer_label.clone(),
                user_id: None,
            });

            let text = blocks[0]["text"]["text"].as_str().expect("text string");
            assert!(limits::js_length(text) <= SLACK_SECTION_TEXT_MAX_LENGTH);
            assert!(text.starts_with(":white_check_mark: *x"));
            assert!(text.ends_with("...*"));
        }
    }
}
