//! Discord HITL component rendering + decode helpers (`hitl.ts`).
//!
//! Discord components carry a `custom_id` with a 100-character cap. The channel encodes only the
//! request id and, for buttons, the selected option id.

use adam_protocol::{InputOption, InputOptionStyle, InputRequest, InputResponse};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

use crate::BoxError;
use crate::inbound::{
    DISCORD_INTERACTION_RESPONSE_TYPE, DiscordComponentInteraction, DiscordModalSubmitInteraction,
};

/// Maps Discord component kinds (`ACTION_ROW`, `BUTTON`, `STRING_SELECT`, `TEXT_INPUT`) to their
/// wire `type` integers used in component payloads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DiscordComponentTypes {
    pub action_row: i64,
    pub button: i64,
    pub string_select: i64,
    pub text_input: i64,
}

pub const DISCORD_COMPONENT_TYPE: DiscordComponentTypes = DiscordComponentTypes {
    action_row: 1,
    button: 2,
    string_select: 3,
    text_input: 4,
};

/// Custom id prefix for selectable HITL controls.
pub const DISCORD_HITL_CUSTOM_ID_PREFIX: &str = "eve_input:";
/// Custom id prefix for the button/modal freeform flow.
pub const DISCORD_HITL_FREEFORM_CUSTOM_ID_PREFIX: &str = "eve_input_freeform:";
/// Text-input id inside the freeform modal.
pub const DISCORD_HITL_FREEFORM_TEXT_INPUT_ID: &str = "eve_freeform_text";

const DISCORD_CUSTOM_ID_MAX_LENGTH: usize = 100;
const DISCORD_LABEL_MAX_LENGTH: usize = 80;
const DISCORD_SELECT_OPTION_TEXT_MAX_LENGTH: usize = 100;
const DISCORD_MODAL_TITLE_MAX_LENGTH: usize = 45;
const DISCORD_ACTION_ROW_LIMIT: usize = 5;
const DISCORD_SELECT_OPTION_LIMIT: usize = 25;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HitlCustomIdPayload {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    option_id: Option<String>,
    request_id: String,
}

/// Renders an input request into Discord action-row components: a string-select for
/// `display: "select"` with options, else option buttons chunked into rows, else a
/// freeform-answer button when freeform is accepted. Empty when no control applies.
pub fn render_input_request_components(request: &InputRequest) -> Result<Vec<JsonValue>, BoxError> {
    let options = request.options.as_deref().unwrap_or(&[]);
    let accepts_freeform = request.allow_freeform == Some(true) || options.is_empty();

    if !options.is_empty() && request.display == Some(adam_protocol::InputDisplay::Select) {
        let mut select_options = Vec::new();
        for option in options.iter().take(DISCORD_SELECT_OPTION_LIMIT) {
            // Discord returns this value as the answer identity; it cannot be shortened.
            // Match the upstream JavaScript string-length budget, including surrogate pairs.
            if option.id.encode_utf16().count() > DISCORD_SELECT_OPTION_TEXT_MAX_LENGTH {
                return Err("discordChannel: select option ids must be at most 100 characters, Discord's option value limit.".into());
            }
            let mut entry = serde_json::Map::new();
            entry.insert(
                "label".to_string(),
                JsonValue::String(truncate(
                    &option.label,
                    DISCORD_SELECT_OPTION_TEXT_MAX_LENGTH,
                )),
            );
            entry.insert("value".to_string(), JsonValue::String(option.id.clone()));
            if let Some(description) = &option.description {
                entry.insert(
                    "description".to_string(),
                    JsonValue::String(truncate(description, DISCORD_SELECT_OPTION_TEXT_MAX_LENGTH)),
                );
            }
            select_options.push(JsonValue::Object(entry));
        }
        let custom_id = encode_hitl_custom_id(
            DISCORD_HITL_CUSTOM_ID_PREFIX,
            &HitlCustomIdPayload {
                option_id: None,
                request_id: request.request_id.clone(),
            },
        )?;
        return Ok(vec![serde_json::json!({
            "components": [{
                "custom_id": custom_id,
                "options": select_options,
                "placeholder": "Choose an option",
                "type": DISCORD_COMPONENT_TYPE.string_select,
            }],
            "type": DISCORD_COMPONENT_TYPE.action_row,
        })]);
    }

    if !options.is_empty() {
        let limited: Vec<&InputOption> = options
            .iter()
            .take(DISCORD_ACTION_ROW_LIMIT * DISCORD_ACTION_ROW_LIMIT)
            .collect();
        let mut rows = Vec::new();
        for row in chunk(&limited, DISCORD_ACTION_ROW_LIMIT) {
            let mut components = Vec::new();
            for option in row {
                let custom_id = encode_hitl_custom_id(
                    DISCORD_HITL_CUSTOM_ID_PREFIX,
                    &HitlCustomIdPayload {
                        option_id: Some(option.id.clone()),
                        request_id: request.request_id.clone(),
                    },
                )?;
                components.push(serde_json::json!({
                    "custom_id": custom_id,
                    "label": truncate(&option.label, DISCORD_LABEL_MAX_LENGTH),
                    "style": to_discord_button_style(option.style),
                    "type": DISCORD_COMPONENT_TYPE.button,
                }));
            }
            rows.push(serde_json::json!({
                "components": components,
                "type": DISCORD_COMPONENT_TYPE.action_row,
            }));
        }
        return Ok(rows);
    }

    if accepts_freeform {
        let custom_id = encode_hitl_custom_id(
            DISCORD_HITL_FREEFORM_CUSTOM_ID_PREFIX,
            &HitlCustomIdPayload {
                option_id: None,
                request_id: request.request_id.clone(),
            },
        )?;
        return Ok(vec![serde_json::json!({
            "components": [{
                "custom_id": custom_id,
                "label": "Type your answer",
                "style": 1,
                "type": DISCORD_COMPONENT_TYPE.button,
            }],
            "type": DISCORD_COMPONENT_TYPE.action_row,
        })]);
    }

    Ok(Vec::new())
}

/// Builds a Discord modal response for one freeform HITL request.
pub fn build_freeform_modal_response(
    custom_id: &str,
    prompt: Option<&str>,
) -> Result<JsonValue, BoxError> {
    let payload = decode_hitl_custom_id(custom_id, DISCORD_HITL_FREEFORM_CUSTOM_ID_PREFIX)
        .ok_or_else(|| -> BoxError { "discordChannel: freeform custom_id is malformed.".into() })?;

    let modal_custom_id = encode_hitl_custom_id(
        DISCORD_HITL_FREEFORM_CUSTOM_ID_PREFIX,
        &HitlCustomIdPayload {
            option_id: None,
            request_id: payload.request_id,
        },
    )?;

    Ok(serde_json::json!({
        "data": {
            "components": [{
                "components": [{
                    "custom_id": DISCORD_HITL_FREEFORM_TEXT_INPUT_ID,
                    "label": "Answer",
                    "max_length": 4000,
                    "min_length": 1,
                    "placeholder": "Type your answer here...",
                    "required": true,
                    "style": 2,
                    "type": DISCORD_COMPONENT_TYPE.text_input,
                }],
                "type": DISCORD_COMPONENT_TYPE.action_row,
            }],
            "custom_id": modal_custom_id,
            "title": truncate(prompt.unwrap_or("Your answer"), DISCORD_MODAL_TITLE_MAX_LENGTH),
        },
        "type": DISCORD_INTERACTION_RESPONSE_TYPE.modal,
    }))
}

/// Returns true when a component custom id starts the freeform modal flow.
pub fn is_discord_freeform_component(custom_id: &str) -> bool {
    decode_hitl_custom_id(custom_id, DISCORD_HITL_FREEFORM_CUSTOM_ID_PREFIX).is_some()
}

/// Decodes a HITL component interaction into input responses. Empty when the custom id is not a
/// HITL id; otherwise one response from the encoded option id (buttons) or the first selected
/// value (selects).
pub fn derive_component_input_responses(
    interaction: &DiscordComponentInteraction,
) -> Vec<InputResponse> {
    let Some(payload) =
        decode_hitl_custom_id(&interaction.custom_id, DISCORD_HITL_CUSTOM_ID_PREFIX)
    else {
        return Vec::new();
    };

    if let Some(option_id) = payload.option_id {
        return vec![InputResponse {
            option_id: Some(option_id),
            request_id: payload.request_id,
            text: None,
        }];
    }

    if let Some(selected) = interaction.values.first() {
        return vec![InputResponse {
            option_id: Some(selected.clone()),
            request_id: payload.request_id,
            text: None,
        }];
    }

    Vec::new()
}

/// Decodes a freeform modal submission into a single text input response. Empty unless the
/// custom id matches the freeform prefix and the freeform text field is present.
pub fn derive_modal_input_responses(
    interaction: &DiscordModalSubmitInteraction,
) -> Vec<InputResponse> {
    let Some(payload) = decode_hitl_custom_id(
        &interaction.custom_id,
        DISCORD_HITL_FREEFORM_CUSTOM_ID_PREFIX,
    ) else {
        return Vec::new();
    };
    let Some(text) = interaction
        .text_inputs
        .get(DISCORD_HITL_FREEFORM_TEXT_INPUT_ID)
    else {
        return Vec::new();
    };
    vec![InputResponse {
        option_id: None,
        request_id: payload.request_id,
        text: Some(text.clone()),
    }]
}

fn encode_hitl_custom_id(prefix: &str, payload: &HitlCustomIdPayload) -> Result<String, BoxError> {
    let json = serde_json::to_vec(payload)?;
    let encoded = URL_SAFE_NO_PAD.encode(json);
    let custom_id = format!("{prefix}{encoded}");
    if custom_id.chars().count() > DISCORD_CUSTOM_ID_MAX_LENGTH {
        return Err(
            "discordChannel: HITL custom_id exceeded Discord's 100-character limit.".into(),
        );
    }
    Ok(custom_id)
}

fn decode_hitl_custom_id(custom_id: &str, prefix: &str) -> Option<HitlCustomIdPayload> {
    let rest = custom_id.strip_prefix(prefix)?;
    let decoded = URL_SAFE_NO_PAD.decode(rest).ok()?;
    let text = String::from_utf8(decoded).ok()?;
    let payload: HitlCustomIdPayload = serde_json::from_str(&text).ok()?;
    if payload.request_id.is_empty() {
        return None;
    }
    Some(payload)
}

fn to_discord_button_style(style: Option<InputOptionStyle>) -> i64 {
    match style {
        Some(InputOptionStyle::Primary) => 1,
        Some(InputOptionStyle::Danger) => 4,
        _ => 2,
    }
}

fn truncate(value: &str, max_length: usize) -> String {
    let chars: Vec<char> = value.chars().collect();
    if chars.len() <= max_length {
        return value.to_string();
    }
    let slice_length = max_length.saturating_sub(3);
    let truncated: String = chars[..slice_length].iter().collect();
    format!("{}...", truncated.trim_end())
}

fn chunk<'a, T>(values: &'a [&'a T], size: usize) -> Vec<Vec<&'a T>> {
    values
        .chunks(size.max(1))
        .map(|chunk| chunk.to_vec())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::{InputDisplay, ToolCallActionRequest, ToolCallKind};

    fn base_component(custom_id: String, values: Vec<String>) -> DiscordComponentInteraction {
        DiscordComponentInteraction {
            application_id: "APP1".to_string(),
            channel_id: "C01".to_string(),
            channel_type: None,
            guild_id: None,
            id: "I01".to_string(),
            member: None,
            token: "tok".to_string(),
            user: crate::inbound::DiscordUser {
                avatar: None,
                discriminator: None,
                global_name: None,
                id: "U01".to_string(),
                is_bot: false,
                username: "ada".to_string(),
            },
            raw: Default::default(),
            component_type: 2,
            custom_id,
            message_id: "M01".to_string(),
            values,
        }
    }

    fn request(overrides: impl FnOnce(&mut InputRequest)) -> InputRequest {
        let mut request = InputRequest {
            action: ToolCallActionRequest {
                parent_call_id: None,
                call_id: "call_1".to_string(),
                input: Default::default(),
                kind: ToolCallKind,
                tool_name: "ask_question".to_string(),
            },
            allow_freeform: None,
            display: None,
            kind: adam_protocol::InputRequestKind::Question,
            options: None,
            prompt: "Choose one".to_string(),
            request_id: "call_1".to_string(),
        };
        overrides(&mut request);
        request
    }

    #[test]
    fn renders_confirmation_options_as_buttons_and_decodes_the_clicked_option() {
        let components = render_input_request_components(&request(|request| {
            request.display = Some(InputDisplay::Confirmation);
            request.options = Some(vec![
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
        }))
        .unwrap();
        let approve_custom_id = components[0]["components"][0]["custom_id"]
            .as_str()
            .unwrap()
            .to_string();

        let responses =
            derive_component_input_responses(&base_component(approve_custom_id, Vec::new()));
        assert_eq!(
            responses,
            vec![InputResponse {
                option_id: Some("approve".to_string()),
                request_id: "call_1".to_string(),
                text: None,
            }]
        );
    }

    #[test]
    fn renders_select_requests_as_a_string_select_and_decodes_selected_values() {
        let components = render_input_request_components(&request(|request| {
            request.display = Some(InputDisplay::Select);
            request.options = Some(vec![
                InputOption {
                    description: None,
                    id: "weekly".to_string(),
                    label: "Weekly".to_string(),
                    style: None,
                },
                InputOption {
                    description: None,
                    id: "daily".to_string(),
                    label: "Daily".to_string(),
                    style: None,
                },
            ]);
        }))
        .unwrap();
        let select_custom_id = components[0]["components"][0]["custom_id"]
            .as_str()
            .unwrap()
            .to_string();

        let responses = derive_component_input_responses(&base_component(
            select_custom_id,
            vec!["weekly".to_string()],
        ));
        assert_eq!(
            responses,
            vec![InputResponse {
                option_id: Some("weekly".to_string()),
                request_id: "call_1".to_string(),
                text: None,
            }]
        );
    }

    #[test]
    fn refuses_overlong_select_values_instead_of_changing_the_answer_identity() {
        for id in ["x".repeat(101), "🦀".repeat(51)] {
            let error = render_input_request_components(&request(|request| {
                request.display = Some(InputDisplay::Select);
                request.options = Some(vec![
                    InputOption {
                        id: "x".repeat(100),
                        label: "Exact".into(),
                        description: None,
                        style: None,
                    },
                    InputOption {
                        id,
                        label: "Too long".into(),
                        description: None,
                        style: None,
                    },
                ]);
            }))
            .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("select option ids must be at most 100 characters")
            );
        }
    }

    #[test]
    fn preserves_boundary_select_values_and_truncates_only_display_text() {
        for id in ["x".repeat(100), "🦀".repeat(50)] {
            let components = render_input_request_components(&request(|request| {
                request.display = Some(InputDisplay::Select);
                request.options = Some(vec![InputOption {
                    id: id.clone(),
                    label: "l".repeat(101),
                    description: Some("d".repeat(101)),
                    style: None,
                }]);
            }))
            .unwrap();
            let select = &components[0]["components"][0];
            assert_eq!(select["options"][0]["value"], id);
            assert_eq!(
                select["options"][0]["label"],
                format!("{}...", "l".repeat(97))
            );
            assert_eq!(
                select["options"][0]["description"],
                format!("{}...", "d".repeat(97))
            );
            let responses = derive_component_input_responses(&base_component(
                select["custom_id"].as_str().unwrap().into(),
                vec![id.clone()],
            ));
            assert_eq!(responses[0].request_id, "call_1");
            assert_eq!(responses[0].option_id.as_deref(), Some(id.as_str()));
        }
    }

    #[test]
    fn renders_freeform_requests_as_a_modal_opening_button() {
        let components = render_input_request_components(&request(|request| {
            request.allow_freeform = Some(true);
        }))
        .unwrap();
        let custom_id = components[0]["components"][0]["custom_id"]
            .as_str()
            .unwrap()
            .to_string();

        assert!(is_discord_freeform_component(&custom_id));
        let modal = build_freeform_modal_response(&custom_id, Some("Tell me more")).unwrap();
        assert_eq!(modal["type"], 9);
        assert_eq!(modal["data"]["title"], "Tell me more");
    }

    #[test]
    fn decodes_freeform_modal_submissions() {
        let components = render_input_request_components(&request(|request| {
            request.allow_freeform = Some(true);
        }))
        .unwrap();
        let custom_id = components[0]["components"][0]["custom_id"]
            .as_str()
            .unwrap()
            .to_string();
        let modal = build_freeform_modal_response(&custom_id, Some("Answer")).unwrap();
        let modal_custom_id = modal["data"]["custom_id"].as_str().unwrap().to_string();

        let mut text_inputs = std::collections::BTreeMap::new();
        text_inputs.insert(
            DISCORD_HITL_FREEFORM_TEXT_INPUT_ID.to_string(),
            "freeform answer".to_string(),
        );
        let interaction = DiscordModalSubmitInteraction {
            application_id: "APP1".to_string(),
            channel_id: "C01".to_string(),
            channel_type: None,
            guild_id: None,
            id: "I01".to_string(),
            member: None,
            token: "tok".to_string(),
            user: crate::inbound::DiscordUser {
                avatar: None,
                discriminator: None,
                global_name: None,
                id: "U01".to_string(),
                is_bot: false,
                username: "ada".to_string(),
            },
            raw: Default::default(),
            custom_id: modal_custom_id,
            message_id: Some("M01".to_string()),
            text_inputs,
        };

        assert_eq!(
            derive_modal_input_responses(&interaction),
            vec![InputResponse {
                option_id: None,
                request_id: "call_1".to_string(),
                text: Some("freeform answer".to_string()),
            }]
        );
    }
}
