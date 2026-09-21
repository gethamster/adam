//! Transliteration of eve's `interactions.test.ts`: `parseShortcutPayload` and
//! `parseBlockActionsPayload`.

use pretty_assertions::assert_eq;
use serde_json::json;

use adam_protocol::JsonValue;

use crate::chat_adapter_slack::webhook::{
    SlackWebhookParseOptions, SlackWebhookPayload, parse_slack_webhook_body,
};
use crate::interactions::{
    ParsedBlockActionsPayload, parse_block_actions_payload, parse_shortcut_payload,
};
use crate::slack_channel::{SlackInteractionUser, SlackShortcut, SlackShortcutMessage};

/// `makePayload(overrides)`: eve's `block_actions` payload fixture, shallow-merged with
/// `overrides` exactly as the JS object spread does.
fn make_payload(overrides: JsonValue) -> JsonValue {
    let mut base = json!({
        "actions": [{ "action_id": "test_action", "value": "test_value" }],
        "channel": { "id": "C0123456789" },
        "message": {
            "ts": "1700000000.000000",
            "thread_ts": "1700000000.000000",
            "blocks": [],
        },
        "team": { "id": "T0123456789" },
        "user": {
            "id": "U0123456789",
            "username": "jane.doe",
            "name": "jane.doe",
            "team_id": "T0123456789",
        },
    });
    if let (Some(base_obj), Some(overrides_obj)) = (base.as_object_mut(), overrides.as_object()) {
        for (key, value) in overrides_obj {
            base_obj.insert(key.clone(), value.clone());
        }
    }
    base
}

/// Runs `payload_json` through Slack's real interactivity wire format (`payload=<json>`,
/// form-encoded) and `parse_block_actions_payload`, exactly as the compiled webhook route does.
fn parse_block_actions(payload_json: JsonValue) -> Option<ParsedBlockActionsPayload> {
    let body = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("payload", &payload_json.to_string())
        .finish();
    let payload = parse_slack_webhook_body(
        &body,
        &SlackWebhookParseOptions {
            content_type: Some("application/x-www-form-urlencoded".to_string()),
        },
    )
    .expect("payload parses");
    match payload {
        SlackWebhookPayload::BlockActions(payload) => parse_block_actions_payload(&payload),
        other => panic!("expected block_actions, got {other:?}"),
    }
}

// -------------------------------------------------------------------------------------------
// describe("parseShortcutPayload")
// -------------------------------------------------------------------------------------------

#[test]
fn normalizes_a_message_shortcut() {
    let raw = json!({
        "type": "message_action",
        "callback_id": "summarize_message",
        "trigger_id": "trigger-123",
        "team": { "id": "T_INSTALLATION" },
        "user": { "id": "U01", "username": "ada", "team_id": "T_ACTOR" },
        "channel": { "id": "C01" },
        "message": {
            "text": "Please summarize this",
            "ts": "1700000000.000200",
            "thread_ts": "1700000000.000100",
            "user": "U02",
        },
        "response_url": "https://hooks.slack.com/actions/example",
    });
    let raw = raw.as_object().unwrap().clone();

    let parsed = parse_shortcut_payload(&raw);

    assert_eq!(
        parsed,
        Some(SlackShortcut::MessageAction {
            callback_id: "summarize_message".to_string(),
            trigger_id: "trigger-123".to_string(),
            user: SlackInteractionUser {
                id: "U01".to_string(),
                username: Some("ada".to_string()),
                name: None,
            },
            team_id: Some("T_ACTOR".to_string()),
            channel_id: "C01".to_string(),
            message: SlackShortcutMessage {
                text: "Please summarize this".to_string(),
                ts: "1700000000.000200".to_string(),
                thread_ts: Some("1700000000.000100".to_string()),
                user_id: Some("U02".to_string()),
            },
            response_url: Some("https://hooks.slack.com/actions/example".to_string()),
        })
    );
}

#[test]
fn normalizes_a_global_shortcut_without_message_fields() {
    let raw = json!({
        "type": "shortcut",
        "callback_id": "new_request",
        "trigger_id": "trigger-456",
        "team": { "id": "T01" },
        "user": { "id": "U01", "name": "ada" },
    });
    let raw = raw.as_object().unwrap().clone();

    let parsed = parse_shortcut_payload(&raw);

    assert_eq!(
        parsed,
        Some(SlackShortcut::Shortcut {
            callback_id: "new_request".to_string(),
            trigger_id: "trigger-456".to_string(),
            user: SlackInteractionUser {
                id: "U01".to_string(),
                username: None,
                name: Some("ada".to_string()),
            },
            team_id: Some("T01".to_string()),
        })
    );
}

#[test]
fn rejects_malformed_and_unrelated_interaction_payloads() {
    let block_actions = json!({ "type": "block_actions" });
    assert_eq!(
        parse_shortcut_payload(block_actions.as_object().unwrap()),
        None
    );

    let missing_fields = json!({ "type": "shortcut", "callback_id": "missing-fields" });
    assert_eq!(
        parse_shortcut_payload(missing_fields.as_object().unwrap()),
        None
    );
}

// -------------------------------------------------------------------------------------------
// describe("parseBlockActionsPayload")
// -------------------------------------------------------------------------------------------

#[test]
fn exposes_the_actor_as_a_nested_user_object_on_each_parsed_action() {
    // eve's original test calls `parseBlockActionsPayload` directly on a plain object, skipping
    // envelope-type detection; adam's `parse_block_actions_payload` only accepts an
    // already-classified `SlackBlockActionsPayload`, so this port adds the `type` field the wire
    // parser needs to classify the envelope. The assertions below are otherwise unchanged.
    let payload_json = make_payload(json!({
        "type": "block_actions",
        "actions": [
            { "action_id": "approve", "value": "v1" },
            { "action_id": "dismiss", "value": "v2" },
        ],
    }));

    let parsed = parse_block_actions(payload_json).expect("parses");

    assert_eq!(parsed.actions.len(), 2);
    for action in &parsed.actions {
        assert_eq!(
            action.user,
            SlackInteractionUser {
                id: "U0123456789".to_string(),
                username: Some("jane.doe".to_string()),
                name: Some("jane.doe".to_string()),
            }
        );
    }
}

#[test]
fn separates_the_installation_and_actor_workspaces_in_block_actions() {
    let payload_json = make_payload(json!({
        "type": "block_actions",
        "team": { "id": "T_INSTALLATION" },
        "user": {
            "id": "U0123456789",
            "username": "jane.doe",
            "name": "jane.doe",
            "team_id": "T_ACTOR",
        },
        "actions": [
            {
                "action_id": "priority",
                "type": "static_select",
                "selected_option": {
                    "value": "high",
                    "text": { "type": "plain_text", "text": "High" },
                },
            },
        ],
        "message": {
            "ts": "1700000000.000200",
            "thread_ts": "1700000000.000100",
            "blocks": [{ "type": "section", "text": { "type": "mrkdwn", "text": "Pick one" } }],
        },
    }));

    let parsed = parse_block_actions(payload_json).expect("parses");

    assert_eq!(parsed.channel_id, "C0123456789");
    assert_eq!(
        parsed.installation_team_id.as_deref(),
        Some("T_INSTALLATION")
    );
    assert_eq!(parsed.thread_ts, "1700000000.000100");
    assert_eq!(parsed.team_id.as_deref(), Some("T_ACTOR"));
    assert_eq!(parsed.message_blocks.len(), 1);

    let action = &parsed.actions[0];
    assert_eq!(action.action_id, "priority");
    assert_eq!(action.label.as_deref(), Some("High"));
    assert_eq!(action.message_ts.as_deref(), Some("1700000000.000200"));
    assert_eq!(action.selected_option_value.as_deref(), Some("high"));
    assert_eq!(
        action.user,
        SlackInteractionUser {
            id: "U0123456789".to_string(),
            username: Some("jane.doe".to_string()),
            name: Some("jane.doe".to_string()),
        }
    );
}
