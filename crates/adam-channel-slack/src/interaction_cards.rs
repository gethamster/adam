//! Answered-card rendering for settled HITL interactions
//! (`public/channels/slack/interaction-cards.ts`).

use adam_protocol::{JsonObject, JsonValue};
use serde_json::json;

use crate::BoxError;
use crate::api::{SlackBotTokenContext, resolve_slack_bot_token};
use crate::chat_adapter_slack::format::escape_slack_text;
use crate::hitl::{BuildAnsweredBlocksInput, build_answered_blocks, is_hitl_action};
use crate::interactions::{InteractionHandlerDeps, ParsedBlockActionsPayload, post_slack_json};
use crate::limits::{
    SLACK_CARD_SUBTEXT_MAX_LENGTH, truncate_card_subtext, truncate_with_ellipsis_clamped,
};

const ANSWERED_CARD_SUBTEXT_PREFIX: &str = ":white_check_mark: *";
const ANSWERED_CARD_SUBTEXT_SUFFIX: &str = "*";

/// `buildAnsweredHitlMessageBlocks`: replaces the block hosting `action_id` with its answered
/// rendering, leaving every other block on the message in place.
fn build_answered_hitl_message_blocks(
    action_id: &str,
    answer_label: &str,
    message_blocks: &[JsonValue],
    user_id: &str,
) -> Vec<JsonValue> {
    let Some(action_block_index) = message_blocks
        .iter()
        .position(|block| block_contains_action_id(block, action_id))
    else {
        return build_answered_blocks(BuildAnsweredBlocksInput {
            prompt_blocks: find_prompt_blocks(message_blocks),
            answer_label: answer_label.to_string(),
            user_id: Some(user_id.to_string()),
        });
    };

    let action_block = &message_blocks[action_block_index];
    let answered_blocks = answered_blocks_from_action_block(answer_label, action_block, user_id)
        .unwrap_or_else(|| {
            build_answered_blocks(BuildAnsweredBlocksInput {
                prompt_blocks: prompt_blocks_from_action_block(action_block),
                answer_label: answer_label.to_string(),
                user_id: Some(user_id.to_string()),
            })
        });

    let mut blocks = Vec::with_capacity(message_blocks.len() + answered_blocks.len());
    blocks.extend_from_slice(&message_blocks[..action_block_index]);
    blocks.extend(answered_blocks);
    blocks.extend_from_slice(&message_blocks[action_block_index + 1..]);
    blocks
}

fn find_prompt_blocks(blocks: &[JsonValue]) -> Vec<JsonValue> {
    let mut prompt_blocks = Vec::new();
    for block in blocks {
        let Some(object) = block.as_object() else {
            continue;
        };
        match object.get("type").and_then(JsonValue::as_str) {
            Some("actions") => break,
            Some("section") | Some("context") | Some("divider") | Some("image") => {
                prompt_blocks.push(block.clone());
            }
            _ => {}
        }
    }
    prompt_blocks
}

fn block_contains_action_id(block: &JsonValue, action_id: &str) -> bool {
    let Some(block) = block.as_object() else {
        return false;
    };
    actions_contain_action_id(block.get("elements"), action_id)
        || actions_contain_action_id(block.get("actions"), action_id)
}

fn actions_contain_action_id(actions: Option<&JsonValue>, action_id: &str) -> bool {
    actions
        .and_then(JsonValue::as_array)
        .is_some_and(|actions| {
            actions.iter().any(|element| {
                element
                    .as_object()
                    .and_then(|element| element.get("action_id"))
                    .and_then(JsonValue::as_str)
                    == Some(action_id)
            })
        })
}

fn answered_blocks_from_action_block(
    answer_label: &str,
    block: &JsonValue,
    user_id: &str,
) -> Option<Vec<JsonValue>> {
    let block = block.as_object()?;
    if block.get("type").and_then(JsonValue::as_str) != Some("card") {
        return None;
    }

    let mut answered_card: JsonObject = block
        .iter()
        .filter(|(key, _)| key.as_str() != "actions" && key.as_str() != "subtext")
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    answered_card.insert(
        "subtext".to_string(),
        json!({
            "type": "mrkdwn",
            "text": format_answered_card_subtext(answer_label, user_id),
            "verbatim": false,
        }),
    );
    has_card_content(&answered_card).then(|| vec![JsonValue::Object(answered_card)])
}

fn format_answered_card_subtext(answer_label: &str, user_id: &str) -> String {
    let attribution = if user_id.is_empty() {
        String::new()
    } else {
        format!(" by <@{user_id}>")
    };
    let label_budget = SLACK_CARD_SUBTEXT_MAX_LENGTH as isize
        - ANSWERED_CARD_SUBTEXT_PREFIX.len() as isize
        - ANSWERED_CARD_SUBTEXT_SUFFIX.len() as isize
        - attribution.len() as isize;
    let label = truncate_with_ellipsis_clamped(&escape_slack_text(answer_label), label_budget);
    truncate_card_subtext(&format!(
        "{ANSWERED_CARD_SUBTEXT_PREFIX}{label}{ANSWERED_CARD_SUBTEXT_SUFFIX}{attribution}"
    ))
}

fn prompt_blocks_from_action_block(block: &JsonValue) -> Vec<JsonValue> {
    let Some(block) = block.as_object() else {
        return Vec::new();
    };
    if block.get("type").and_then(JsonValue::as_str) != Some("card") {
        return Vec::new();
    }
    let without_actions: JsonObject = block
        .iter()
        .filter(|(key, _)| key.as_str() != "actions")
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    if has_card_content(&without_actions) {
        vec![JsonValue::Object(without_actions)]
    } else {
        Vec::new()
    }
}

fn has_card_content(block: &JsonObject) -> bool {
    block.contains_key("body") || block.contains_key("title") || block.contains_key("hero_image")
}

/// Updates the card a non-approval HITL click just answered.
pub async fn update_answered_hitl_card(
    interaction: &ParsedBlockActionsPayload,
    deps: &InteractionHandlerDeps,
) -> Result<(), BoxError> {
    let Some(hitl_action) = interaction
        .actions
        .iter()
        .find(|action| is_hitl_action(&action.action_id))
    else {
        return Ok(());
    };
    let Some(message_ts) = hitl_action
        .message_ts
        .as_deref()
        .filter(|ts| !ts.is_empty())
    else {
        return Ok(());
    };
    let Some(answer_label) = hitl_action
        .label
        .clone()
        .or_else(|| hitl_action.selected_option_value.clone())
        .or_else(|| hitl_action.value.clone())
        .filter(|label| !label.is_empty())
    else {
        return Ok(());
    };

    let blocks = build_answered_hitl_message_blocks(
        &hitl_action.action_id,
        &answer_label,
        &interaction.message_blocks,
        &hitl_action.user.id,
    );
    update_answered_card(
        &format!("Answered: {}", escape_slack_text(&answer_label)),
        blocks,
        &interaction.channel_id,
        deps,
        interaction.installation_team_id.as_deref(),
        message_ts,
    )
    .await
}

/// Updates the card a freeform modal answer just settled.
pub async fn update_answered_freeform_card(
    channel_id: &str,
    message_ts: &str,
    answer_label: &str,
    user_id: Option<&str>,
    installation_team_id: Option<&str>,
    deps: &InteractionHandlerDeps,
) -> Result<(), BoxError> {
    let blocks = build_answered_blocks(BuildAnsweredBlocksInput {
        prompt_blocks: Vec::new(),
        answer_label: answer_label.to_string(),
        user_id: user_id.map(str::to_string),
    });
    update_answered_card(
        &format!("Answered: {}", escape_slack_text(answer_label)),
        blocks,
        channel_id,
        deps,
        installation_team_id,
        message_ts,
    )
    .await
}

/// Retires only the clicked native HITL card, with no responder attribution.
pub async fn retire_inactive_hitl_card(
    interaction: &ParsedBlockActionsPayload,
    deps: &InteractionHandlerDeps,
) -> Result<(), BoxError> {
    let Some(action) = interaction
        .actions
        .iter()
        .find(|action| is_hitl_action(&action.action_id))
    else {
        return Ok(());
    };
    let Some(ts) = action.message_ts.as_deref().filter(|ts| !ts.is_empty()) else {
        return Ok(());
    };
    let label = adam_channel::inactive_prompt::INACTIVE_PROMPT_LABEL;
    let blocks = build_answered_hitl_message_blocks(
        &action.action_id,
        label,
        &interaction.message_blocks,
        "",
    );
    update_answered_card(
        label,
        blocks,
        &interaction.channel_id,
        deps,
        interaction.installation_team_id.as_deref(),
        ts,
    )
    .await
}

/// Retires a stale freeform prompt without presenting the attempted answer as delivered.
pub async fn retire_inactive_freeform_card(
    channel_id: &str,
    message_ts: &str,
    installation_team_id: Option<&str>,
    deps: &InteractionHandlerDeps,
) -> Result<(), BoxError> {
    let label = adam_channel::inactive_prompt::INACTIVE_PROMPT_LABEL;
    let blocks = build_answered_blocks(BuildAnsweredBlocksInput {
        prompt_blocks: Vec::new(),
        answer_label: label.into(),
        user_id: None,
    });
    update_answered_card(
        label,
        blocks,
        channel_id,
        deps,
        installation_team_id,
        message_ts,
    )
    .await
}

async fn update_answered_card(
    text: &str,
    blocks: Vec<JsonValue>,
    channel_id: &str,
    deps: &InteractionHandlerDeps,
    installation_team_id: Option<&str>,
    message_ts: &str,
) -> Result<(), BoxError> {
    let token = resolve_slack_bot_token(
        deps.config.credentials.bot_token.as_ref(),
        &SlackBotTokenContext::new(installation_team_id.map(str::to_string)),
        &deps.config.transport.env,
    )
    .await?;
    let status = post_slack_json(
        &deps.config.transport,
        &token,
        "chat.update",
        &json!({
            "channel": channel_id,
            "ts": message_ts,
            "blocks": blocks,
            "text": text,
        }),
    )
    .await?;
    if !status.is_success() {
        return Err(format!("Slack chat.update returned HTTP {}", status.as_u16()).into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settles_card_labels_literally_while_preserving_body_and_deciding_actor() {
        let original = json!({
            "type": "card", "body": { "type": "mrkdwn", "text": "*Scope &amp; &lt;!here&gt;?*" },
            "actions": [{ "type": "button", "action_id": "eve_input:question:button:0", "value": "a" }],
        });
        let settled = build_answered_hitl_message_blocks(
            "eve_input:question:button:0",
            "<!channel> & <@U1>",
            std::slice::from_ref(&original),
            "U_BOB",
        );
        assert_eq!(settled[0]["body"], original["body"]);
        assert!(settled[0].get("actions").is_none());
        assert_eq!(
            settled[0]["subtext"]["text"],
            ":white_check_mark: *&lt;!channel&gt; &amp; &lt;@U1&gt;* by <@U_BOB>"
        );
        assert!(
            crate::limits::js_length(&format_answered_card_subtext(&"<&>".repeat(1000), "U_BOB"))
                <= SLACK_CARD_SUBTEXT_MAX_LENGTH
        );
    }
}
