//! Transliteration of eve's `public/channels/slack/inbound-content.test.ts`
//! (`resolveSlackInboundMrkdwn`, `readSlackTextObject`).

use adam_protocol::{JsonObject, JsonValue};
use pretty_assertions::assert_eq;
use serde_json::json;

use crate::inbound_content::{read_slack_text_object, resolve_slack_inbound_mrkdwn};

/// `json!({...}).as_object().cloned().unwrap()`, matching the raw-event shape
/// `resolve_slack_inbound_mrkdwn` reads `blocks` / `attachments` from.
fn raw(value: serde_json::Value) -> JsonObject {
    value.as_object().cloned().expect("object literal")
}

#[test]
fn returns_the_top_level_text_unchanged_when_there_are_no_blocks_or_attachments() {
    assert_eq!(
        resolve_slack_inbound_mrkdwn("hello bot", &raw(json!({}))),
        "hello bot"
    );
}

#[test]
fn returns_empty_for_an_empty_event() {
    assert_eq!(resolve_slack_inbound_mrkdwn("", &raw(json!({}))), "");
}

#[test]
fn extracts_section_text_and_fields_when_text_is_empty() {
    let result = resolve_slack_inbound_mrkdwn(
        "",
        &raw(json!({
            "blocks": [
                { "type": "section", "text": { "type": "mrkdwn", "text": "*Alert:* latency is high" } },
                {
                    "type": "section",
                    "fields": [
                        { "type": "mrkdwn", "text": "Status: Firing" },
                        { "type": "mrkdwn", "text": "Region: us-east-1" },
                    ],
                },
            ],
        })),
    );

    assert_eq!(
        result,
        "*Alert:* latency is high\nStatus: Firing\nRegion: us-east-1"
    );
}

#[test]
fn extracts_header_context_and_image_blocks() {
    let result = resolve_slack_inbound_mrkdwn(
        "",
        &raw(json!({
            "blocks": [
                { "type": "header", "text": { "type": "plain_text", "text": "Incident INC-42" } },
                { "type": "context", "elements": [{ "type": "mrkdwn", "text": "opened 5m ago" }] },
                { "type": "image", "alt_text": "latency graph", "title": { "type": "plain_text", "text": "p99" } },
            ],
        })),
    );

    assert_eq!(result, "Incident INC-42\nopened 5m ago\nlatency graph\np99");
}

#[test]
fn renders_actions_block_button_labels_as_bracketed_controls() {
    let result = resolve_slack_inbound_mrkdwn(
        "",
        &raw(json!({
            "blocks": [
                { "type": "section", "text": { "type": "mrkdwn", "text": "Approve this deploy?" } },
                {
                    "type": "actions",
                    "elements": [
                        { "type": "button", "text": { "type": "plain_text", "text": "Approve" }, "action_id": "a" },
                        { "type": "button", "text": { "type": "plain_text", "text": "Reject" }, "action_id": "r" },
                    ],
                },
            ],
        })),
    );

    assert_eq!(result, "Approve this deploy?\n[Approve] [Reject]");
}

#[test]
fn skips_actions_elements_without_a_text_label() {
    let result = resolve_slack_inbound_mrkdwn(
        "",
        &raw(json!({
            "blocks": [
                {
                    "type": "actions",
                    "elements": [
                        { "type": "static_select", "placeholder": { "type": "plain_text", "text": "Pick one" } },
                        { "type": "button", "text": { "type": "plain_text", "text": "Go" }, "action_id": "g" },
                    ],
                },
            ],
        })),
    );

    assert_eq!(result, "[Go]");
}

#[test]
fn flattens_rich_text_sections_links_emoji_and_lists() {
    let result = resolve_slack_inbound_mrkdwn(
        "",
        &raw(json!({
            "blocks": [
                {
                    "type": "rich_text",
                    "elements": [
                        {
                            "type": "rich_text_section",
                            "elements": [
                                { "type": "text", "text": "see " },
                                { "type": "link", "url": "https://example.com", "text": "the docs" },
                                { "type": "emoji", "name": "rocket" },
                            ],
                        },
                        {
                            "type": "rich_text_list",
                            "elements": [
                                { "type": "rich_text_section", "elements": [{ "type": "text", "text": "one" }] },
                                { "type": "rich_text_section", "elements": [{ "type": "text", "text": "two" }] },
                            ],
                        },
                    ],
                },
            ],
        })),
    );

    assert!(result.contains("see <https://example.com|the docs>:rocket:"));
    assert!(result.contains("one\ntwo"));
}

#[test]
fn extracts_markdown_blocks_as_raw_markdown() {
    let result = resolve_slack_inbound_mrkdwn(
        "",
        &raw(json!({
            "blocks": [{ "type": "markdown", "text": "## Summary\n- latency is **high**" }],
        })),
    );

    assert_eq!(result, "## Summary\n- latency is **high**");
}

#[test]
fn extracts_video_block_title_and_description() {
    let result = resolve_slack_inbound_mrkdwn(
        "",
        &raw(json!({
            "blocks": [
                {
                    "type": "video",
                    "alt_text": "walkthrough",
                    "title": { "type": "plain_text", "text": "Deploy walkthrough" },
                    "description": { "type": "plain_text", "text": "How the rollout works" },
                    "video_url": "https://example.com/embed",
                },
            ],
        })),
    );

    assert_eq!(result, "Deploy walkthrough\nHow the rollout works");
}

#[test]
fn extracts_table_rows_with_mixed_cell_types() {
    let result = resolve_slack_inbound_mrkdwn(
        "",
        &raw(json!({
            "blocks": [
                {
                    "type": "table",
                    "rows": [
                        [
                            { "type": "raw_text", "text": "Service" },
                            { "type": "raw_text", "text": "Errors" },
                        ],
                        [
                            {
                                "type": "rich_text",
                                "elements": [
                                    { "type": "rich_text_section", "elements": [{ "type": "text", "text": "api" }] },
                                ],
                            },
                            { "type": "raw_number", "value": 42 },
                        ],
                    ],
                },
            ],
        })),
    );

    assert_eq!(result, "Service | Errors\napi | 42");
}

#[test]
fn extracts_data_table_caption_and_rows() {
    let result = resolve_slack_inbound_mrkdwn(
        "",
        &raw(json!({
            "blocks": [
                {
                    "type": "data_table",
                    "caption": { "type": "plain_text", "text": "Error budget" },
                    "rows": [
                        [
                            { "type": "raw_text", "text": "api" },
                            { "type": "raw_text", "text": "97%" },
                        ],
                    ],
                },
            ],
        })),
    );

    assert_eq!(result, "Error budget\napi | 97%");
}

#[test]
fn renders_rich_text_mentions_as_mrkdwn_tokens() {
    let result = resolve_slack_inbound_mrkdwn(
        "",
        &raw(json!({
            "blocks": [
                {
                    "type": "rich_text",
                    "elements": [
                        {
                            "type": "rich_text_section",
                            "elements": [
                                { "type": "text", "text": "cc " },
                                { "type": "user", "user_id": "U123" },
                                { "type": "text", "text": " in " },
                                { "type": "channel", "channel_id": "C456" },
                                { "type": "text", "text": " " },
                                { "type": "broadcast", "range": "here" },
                                { "type": "text", "text": " due " },
                                { "type": "date", "timestamp": 1_700_000_000, "fallback": "Nov 14th" },
                            ],
                        },
                    ],
                },
            ],
        })),
    );

    assert_eq!(result, "cc <@U123> in <#C456> <!here> due Nov 14th");
}

#[test]
fn extracts_card_title_subtitle_body_subtext_and_action_labels() {
    let result = resolve_slack_inbound_mrkdwn(
        "",
        &raw(json!({
            "blocks": [
                {
                    "type": "card",
                    "title": { "type": "mrkdwn", "text": "INC-42" },
                    "subtitle": { "type": "plain_text", "text": "Sev-2" },
                    "body": { "type": "mrkdwn", "text": "Latency regression in checkout" },
                    "subtext": { "type": "plain_text", "text": "Opened 5m ago" },
                    "actions": [{ "type": "button", "text": { "type": "plain_text", "text": "Acknowledge" } }],
                },
            ],
        })),
    );

    assert_eq!(
        result,
        "INC-42\nSev-2\nLatency regression in checkout\nOpened 5m ago\n[Acknowledge]"
    );
}

#[test]
fn extracts_every_card_in_a_carousel() {
    let result = resolve_slack_inbound_mrkdwn(
        "",
        &raw(json!({
            "blocks": [
                {
                    "type": "carousel",
                    "elements": [
                        { "type": "card", "title": { "type": "mrkdwn", "text": "Option A" } },
                        { "type": "card", "title": { "type": "mrkdwn", "text": "Option B" } },
                    ],
                },
            ],
        })),
    );

    assert_eq!(result, "Option A\nOption B");
}

#[test]
fn extracts_container_title_and_recurses_into_child_blocks() {
    let result = resolve_slack_inbound_mrkdwn(
        "",
        &raw(json!({
            "blocks": [
                {
                    "type": "container",
                    "title": { "type": "plain_text", "text": "Bulk update" },
                    "subtitle": { "type": "mrkdwn", "text": "3 records changed" },
                    "child_blocks": [
                        { "type": "section", "text": { "type": "mrkdwn", "text": "api: deployed" } },
                        {
                            "type": "table",
                            "rows": [
                                [
                                    { "type": "raw_text", "text": "web" },
                                    { "type": "raw_text", "text": "pending" },
                                ],
                            ],
                        },
                    ],
                },
            ],
        })),
    );

    assert_eq!(
        result,
        "Bulk update\n3 records changed\napi: deployed\nweb | pending"
    );
}

#[test]
fn extracts_legacy_attachment_pretext_title_text_fields_and_footer() {
    let result = resolve_slack_inbound_mrkdwn(
        "",
        &raw(json!({
            "attachments": [
                {
                    "pretext": "Heads up",
                    "title": "Deploy failed",
                    "text": "The production deploy did not finish.",
                    "fields": [
                        { "title": "Service", "value": "api", "short": true },
                        { "title": "", "value": "orphan value" },
                        { "title": "orphan title", "value": "" },
                    ],
                    "footer": "CI Bot",
                },
            ],
        })),
    );

    assert_eq!(
        result,
        [
            "Heads up",
            "Deploy failed",
            "The production deploy did not finish.",
            "Service: api",
            "orphan value",
            "orphan title",
            "CI Bot",
        ]
        .join("\n")
    );
}

#[test]
fn falls_back_to_the_attachment_fallback_string_when_nothing_else_is_present() {
    let result = resolve_slack_inbound_mrkdwn(
        "",
        &raw(json!({ "attachments": [{ "fallback": "Deploy failed: see dashboard" }] })),
    );

    assert_eq!(result, "Deploy failed: see dashboard");
}

#[test]
fn uses_fallback_per_attachment_even_when_earlier_attachments_already_contributed_content() {
    let result = resolve_slack_inbound_mrkdwn(
        "",
        &raw(json!({
            "attachments": [
                { "title": "First alert", "text": "Latency is high" },
                { "fallback": "Second alert: deploy blocked" },
            ],
        })),
    );

    assert_eq!(
        result,
        "First alert\nLatency is high\nSecond alert: deploy blocked"
    );
}

#[test]
fn does_not_duplicate_fallback_when_nested_attachment_blocks_carry_the_content() {
    let result = resolve_slack_inbound_mrkdwn(
        "",
        &raw(json!({
            "attachments": [
                {
                    "fallback": "Alert: latency high",
                    "blocks": [{ "type": "section", "text": { "type": "mrkdwn", "text": "*Alert:* latency high" } }],
                },
            ],
        })),
    );

    assert_eq!(result, "*Alert:* latency high");
}

#[test]
fn preserves_rich_text_link_labels_and_urls_as_mrkdwn_links() {
    let result = resolve_slack_inbound_mrkdwn(
        "",
        &raw(json!({
            "blocks": [
                {
                    "type": "rich_text",
                    "elements": [
                        {
                            "type": "rich_text_section",
                            "elements": [
                                { "type": "text", "text": "See " },
                                { "type": "link", "text": "incident dashboard", "url": "https://example.com/incident" },
                            ],
                        },
                    ],
                },
            ],
        })),
    );

    assert_eq!(
        result,
        "See <https://example.com/incident|incident dashboard>"
    );
}

#[test]
fn extracts_block_kit_nested_inside_legacy_attachments() {
    let result = resolve_slack_inbound_mrkdwn(
        "",
        &raw(json!({
            "attachments": [
                {
                    "color": "#ff0000",
                    "blocks": [{ "type": "section", "text": { "type": "mrkdwn", "text": "nested body" } }],
                },
            ],
        })),
    );

    assert_eq!(result, "nested body");
}

#[test]
fn extracts_shared_slack_messages_from_message_unfurl_attachments() {
    let result = resolve_slack_inbound_mrkdwn(
        ":crosspost:",
        &raw(json!({
            "attachments": [
                {
                    "from_url": "https://example.slack.com/archives/C_SOURCE/p1700000000000100",
                    "is_msg_unfurl": true,
                    "message_blocks": [
                        {
                            "channel": "C_SOURCE",
                            "message": {
                                "blocks": [
                                    {
                                        "type": "rich_text",
                                        "elements": [
                                            {
                                                "type": "rich_text_section",
                                                "elements": [
                                                    {
                                                        "type": "text",
                                                        "text": "I can't find deployment protection or agent runs in the new sidebar.",
                                                    },
                                                ],
                                            },
                                        ],
                                    },
                                ],
                            },
                            "team": "T_SOURCE",
                            "ts": "1700000000.000100",
                        },
                    ],
                },
            ],
        })),
    );

    assert_eq!(
        result,
        ":crosspost:\nI can't find deployment protection or agent runs in the new sidebar."
    );
}

#[test]
fn falls_back_to_shared_slack_message_text_when_its_blocks_are_absent() {
    let result = resolve_slack_inbound_mrkdwn(
        "",
        &raw(json!({
            "attachments": [
                {
                    "is_msg_unfurl": true,
                    "message_blocks": [{ "message": { "text": "Forwarded feedback" } }],
                },
            ],
        })),
    );

    assert_eq!(result, "Forwarded feedback");
}

#[test]
fn keeps_a_top_level_comment_alongside_a_shorter_shared_slack_message() {
    let result = resolve_slack_inbound_mrkdwn(
        "This seems related to the navigation feedback we discussed yesterday.",
        &raw(json!({
            "attachments": [
                {
                    "is_msg_unfurl": true,
                    "message_blocks": [{ "message": { "text": "Agent runs are missing." } }],
                },
            ],
        })),
    );

    assert_eq!(
        result,
        "This seems related to the navigation feedback we discussed yesterday.\nAgent runs are missing."
    );
}

/// eve's `it.each(["is_share", "is_msg_unfurl", "is_reply_unfurl"])` for "keeps short
/// shared-message content alongside a longer human comment for %s attachments".
fn assert_keeps_short_shared_message_content_for_flag(flag: &str) {
    let mut attachment = JsonObject::new();
    attachment.insert(flag.to_string(), JsonValue::Bool(true));
    attachment.insert("text".to_string(), json!("Ship it"));
    attachment.insert(
        "from_url".to_string(),
        json!("https://example.slack.com/archives/C123/p1234567890000100"),
    );
    let mut event = JsonObject::new();
    event.insert(
        "attachments".to_string(),
        JsonValue::Array(vec![JsonValue::Object(attachment)]),
    );

    let result = resolve_slack_inbound_mrkdwn("<@U123> :eyes:", &event);

    assert_eq!(result, "<@U123> :eyes:\nShip it");
}

#[test]
fn keeps_short_shared_message_content_alongside_a_longer_human_comment_for_is_share_attachments() {
    assert_keeps_short_shared_message_content_for_flag("is_share");
}

#[test]
fn keeps_short_shared_message_content_alongside_a_longer_human_comment_for_is_msg_unfurl_attachments()
 {
    assert_keeps_short_shared_message_content_for_flag("is_msg_unfurl");
}

#[test]
fn keeps_short_shared_message_content_alongside_a_longer_human_comment_for_is_reply_unfurl_attachments()
 {
    assert_keeps_short_shared_message_content_for_flag("is_reply_unfurl");
}

#[test]
fn does_not_repeat_shared_message_content_already_present_in_the_human_comment() {
    let result = resolve_slack_inbound_mrkdwn(
        "Please review: Ship it",
        &raw(json!({ "attachments": [{ "is_share": true, "text": "Ship it" }] })),
    );

    assert_eq!(result, "Please review: Ship it");
}

#[test]
fn keeps_top_level_text_when_rich_text_blocks_mirror_it() {
    let result = resolve_slack_inbound_mrkdwn(
        "Status update",
        &raw(json!({
            "blocks": [
                {
                    "type": "rich_text",
                    "elements": [
                        { "type": "rich_text_section", "elements": [{ "type": "text", "text": "Status update" }] },
                    ],
                },
            ],
        })),
    );

    assert_eq!(result, "Status update");
}

#[test]
fn prefers_extracted_content_that_contains_the_short_top_level_fallback() {
    let result = resolve_slack_inbound_mrkdwn(
        "Alert",
        &raw(json!({
            "blocks": [
                { "type": "section", "text": { "type": "mrkdwn", "text": "Alert latency is high in us-east-1" } },
            ],
        })),
    );

    assert_eq!(result, "Alert latency is high in us-east-1");
}

#[test]
fn prefers_extracted_content_that_dwarfs_the_top_level_text() {
    let result = resolve_slack_inbound_mrkdwn(
        "New alert",
        &raw(json!({
            "blocks": [
                {
                    "type": "section",
                    "text": { "type": "mrkdwn", "text": "Service latency exceeded the p99 threshold" },
                },
            ],
        })),
    );

    assert_eq!(result, "Service latency exceeded the p99 threshold");
}

#[test]
fn prefers_rendered_layout_blocks_over_a_longer_notification_fallback() {
    let result = resolve_slack_inbound_mrkdwn(
        "The canonical body",
        &raw(json!({
            "blocks": [{ "type": "section", "text": { "type": "mrkdwn", "text": "A short aside" } }],
        })),
    );

    // vercel/chat#1062: Slack renders blocks; top-level text is the notification fallback.
    assert_eq!(result, "A short aside");
}

#[test]
fn preserves_notification_fallback_when_a_layout_block_is_unknown() {
    assert_eq!(
        resolve_slack_inbound_mrkdwn(
            "Complete notification",
            &raw(json!({
                "blocks": [{"type":"section","text":{"type":"mrkdwn","text":"short"}},
                    {"type":"future_layout"}]
            }))
        ),
        "Complete notification"
    );
}

#[test]
fn ignores_divider_and_unknown_block_types() {
    let result = resolve_slack_inbound_mrkdwn(
        "",
        &raw(json!({
            "blocks": [
                { "type": "divider" },
                { "type": "some_future_block", "text": { "type": "mrkdwn", "text": "unknown" } },
                "not-an-object",
            ],
        })),
    );

    assert_eq!(result, "");
}

#[test]
fn ignores_malformed_blocks_and_attachments_containers() {
    assert_eq!(
        resolve_slack_inbound_mrkdwn("", &raw(json!({ "blocks": "nope", "attachments": 42 }))),
        ""
    );
}

/// eve's "does not throw when a rich_text link URL contains Slack control characters" first
/// wraps the call in `expect(() => ...).not.toThrow()`, then calls it again to check the result.
/// The Rust port has no throwing path here (an unresolvable/adversarial URL falls back to
/// `label (url)`, see `format_inbound_rich_text_link`), so a plain call that returns without
/// panicking already demonstrates the "does not throw" half; only the result check is meaningful.
#[test]
fn does_not_throw_when_a_rich_text_link_url_contains_slack_control_characters() {
    let result = resolve_slack_inbound_mrkdwn(
        "",
        &raw(json!({
            "blocks": [
                {
                    "type": "rich_text",
                    "elements": [
                        {
                            "type": "rich_text_section",
                            "elements": [
                                { "type": "link", "url": "https://example.com/?q=a|b", "text": "incident link" },
                            ],
                        },
                    ],
                },
            ],
        })),
    );

    assert_eq!(result, "incident link (https://example.com/?q=a|b)");
}

#[test]
fn formats_safe_rich_text_links_as_slack_mrkdwn_tokens() {
    let result = resolve_slack_inbound_mrkdwn(
        "",
        &raw(json!({
            "blocks": [
                {
                    "type": "rich_text",
                    "elements": [
                        {
                            "type": "rich_text_section",
                            "elements": [{ "type": "link", "url": "https://example.com", "text": "docs" }],
                        },
                    ],
                },
            ],
        })),
    );

    assert_eq!(result, "<https://example.com|docs>");
}

// eve's "returns top-level text when block extraction throws" defines a block whose `type`
// getter throws a `TypeError`, and asserts the outer try/catch falls back to the raw text. There
// is no Rust equivalent: `resolve_slack_inbound_mrkdwn` walks plain `JsonValue` data with no
// throwing accessors, so this function is total (see the doc comment on
// `resolve_slack_inbound_mrkdwn` in `inbound_content.rs`) and no input can reproduce eve's
// exception-during-property-access scenario. Not transliterated.

#[test]
fn keeps_a_human_comment_when_legacy_attachment_content_is_much_longer() {
    let result = resolve_slack_inbound_mrkdwn(
        "this is the bug we saw yesterday",
        &raw(json!({
            "attachments": [
                {
                    "is_share": true,
                    "text": "Deploy 142 failed in us-east-1 because the health check never recovered. See the incident doc for rollback steps.",
                },
            ],
        })),
    );

    assert!(result.contains("this is the bug we saw yesterday"));
    assert!(result.contains("Deploy 142 failed"));
}

#[test]
fn prefers_extracted_block_content_when_whitespace_differs_from_top_level_text() {
    let result = resolve_slack_inbound_mrkdwn(
        "Alert: latency high\nin checkout region now",
        &raw(json!({
            "blocks": [
                {
                    "type": "section",
                    "text": { "type": "mrkdwn", "text": "Alert: latency high in checkout region now" },
                },
                {
                    "type": "actions",
                    "elements": [
                        { "type": "button", "text": { "type": "plain_text", "text": "Acknowledge" }, "action_id": "ack" },
                    ],
                },
            ],
        })),
    );

    assert!(result.contains("Alert: latency high in checkout region now"));
    assert!(result.contains("[Acknowledge]"));
}

#[test]
fn extracts_section_accessory_button_labels_as_bracketed_controls() {
    let result = resolve_slack_inbound_mrkdwn(
        "",
        &raw(json!({
            "blocks": [
                {
                    "type": "section",
                    "text": { "type": "mrkdwn", "text": "Approve this deploy?" },
                    "accessory": {
                        "type": "button",
                        "text": { "type": "plain_text", "text": "Approve" },
                        "action_id": "approve",
                    },
                },
            ],
        })),
    );

    assert_eq!(result, "Approve this deploy?\n[Approve]");
}

#[test]
fn extracts_image_alt_text_from_context_block_elements() {
    let result = resolve_slack_inbound_mrkdwn(
        "",
        &raw(json!({
            "blocks": [
                {
                    "type": "context",
                    "elements": [
                        { "type": "image", "image_url": "https://example.com/graph.png", "alt_text": "error graph" },
                        { "type": "mrkdwn", "text": "opened 5m ago" },
                    ],
                },
            ],
        })),
    );

    assert_eq!(result, "error graph\nopened 5m ago");
}

#[test]
fn reads_the_text_string_from_a_composition_object() {
    assert_eq!(
        read_slack_text_object(Some(&json!({ "type": "mrkdwn", "text": "hello" }))),
        "hello"
    );
}

#[test]
fn returns_empty_for_non_objects_and_missing_text() {
    assert_eq!(read_slack_text_object(None), "");
    assert_eq!(read_slack_text_object(Some(&json!("hello"))), "");
    assert_eq!(
        read_slack_text_object(Some(&json!({ "type": "mrkdwn" }))),
        ""
    );
    assert_eq!(read_slack_text_object(Some(&json!({ "text": 42 }))), "");
}
