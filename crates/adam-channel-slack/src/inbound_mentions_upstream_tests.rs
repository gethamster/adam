use super::*;
use serde_json::json;

pub(crate) type Case = (&'static str, Value, Option<&'static str>, bool);

pub(crate) fn cases() -> Vec<Case> {
    let mut cases = Vec::new();
    for text in [
        "see `<@U_BOT>` for setup",
        "<@U_OTHER> see `<@U_BOT>` for setup",
        "see `<@U_BOT|examplebot>`",
        "setup:\n```<@U_BOT> deploy```",
        "&gt; see `<@U_BOT>`",
        "ask <@U_BOT> later",
    ] {
        cases.push((
            "client literal reference",
            json!({
                "text": text,
                "blocks": [{
                    "type": "rich_text",
                    "elements": [{
                        "type": "rich_text_section",
                        "elements": [{"type":"text", "text":"@examplebot", "style":{"code":true}}]
                    }]
                }]
            }),
            Some("U_BOT"),
            false,
        ));
    }
    cases.extend([
        (
            "section unknown ID",
            json!({
                "text": "New alert",
                "blocks": [
                    {
                        "type": "section",
                        "text": {
                            "type": "mrkdwn",
                            "text": "<@W_BOT> please triage"
                        }
                    }
                ]
            }),
            Some("U_BOT"),
            true,
        ),
        (
            "separate header fallback",
            json!({
                "text": "<@U_BOT> deploy prod",
                "blocks": [
                    {
                        "type": "header",
                        "text": {
                            "type": "plain_text",
                            "text": "Deploy request"
                        }
                    },
                    {
                        "type": "actions",
                        "elements": [
                            {
                                "type": "button",
                                "text": {
                                    "type": "plain_text",
                                    "text": "Approve"
                                }
                            }
                        ]
                    }
                ]
            }),
            Some("U_BOT"),
            true,
        ),
        (
            "separate section code",
            json!({
                "text": "see `<@U_BOT>`",
                "blocks": [
                    {
                        "type": "section",
                        "text": {
                            "type": "mrkdwn",
                            "text": "Deploy notes"
                        }
                    }
                ]
            }),
            Some("U_BOT"),
            false,
        ),
        (
            "attachment blocks suppress legacy text",
            json!({
                "text": "see `<@W_BOT>`",
                "attachments": [
                    {
                        "text": "<@U_SOMEONE> fyi",
                        "blocks": [
                            {
                                "type": "section",
                                "text": {
                                    "type": "plain_text",
                                    "text": "Build finished"
                                }
                            }
                        ]
                    }
                ]
            }),
            Some("U_BOT"),
            false,
        ),
        (
            "unknown client literal",
            json!({
                "text": "ask <@W_BOT> later",
                "blocks": [
                    {
                        "type": "rich_text",
                        "elements": [
                            {
                                "type": "rich_text_section",
                                "elements": [
                                    {
                                        "type": "text",
                                        "text": "ask @examplebot later"
                                    }
                                ]
                            }
                        ]
                    }
                ]
            }),
            Some("U_BOT"),
            false,
        ),
        (
            "unknown literal table",
            json!({
                "text": "Import <@W_BOT>/passport",
                "blocks": [
                    {
                        "type": "table",
                        "rows": [
                            [
                                {
                                    "type": "raw_text",
                                    "text": "Import"
                                },
                                {
                                    "type": "raw_text",
                                    "text": "<@W_BOT>/passport"
                                }
                            ]
                        ]
                    }
                ]
            }),
            Some("U_BOT"),
            false,
        ),
        (
            "unknown literal section",
            json!({
                "text": "hey <@W_BOT> take a look",
                "blocks": [
                    {
                        "type": "section",
                        "text": {
                            "type": "plain_text",
                            "text": "hey <@W_BOT> take a look"
                        }
                    }
                ]
            }),
            Some("U_BOT"),
            false,
        ),
        (
            "unknown code plus another real user",
            json!({
                "text": "<@U_OTHER> see `<@W_BOT>`",
                "blocks": [
                    {
                        "type": "rich_text",
                        "elements": [
                            {
                                "type": "rich_text_section",
                                "elements": [
                                    {
                                        "type": "user",
                                        "user_id": "U_OTHER"
                                    },
                                    {
                                        "type": "text",
                                        "text": "@examplebot",
                                        "style": {
                                            "code": true
                                        }
                                    }
                                ]
                            }
                        ]
                    }
                ]
            }),
            Some("U_BOT"),
            true,
        ),
        (
            "unresolved code",
            json!({
                "text": "see `<@U_BOT>`"
            }),
            None,
            false,
        ),
        (
            "unresolved rendered user",
            json!({
                "text": "<@U_BOT> help",
                "blocks": [
                    {
                        "type": "rich_text",
                        "elements": [
                            {
                                "type": "rich_text_section",
                                "elements": [
                                    {
                                        "type": "user",
                                        "user_id": "U_BOT"
                                    }
                                ]
                            }
                        ]
                    }
                ]
            }),
            None,
            true,
        ),
        (
            "literal layout ID does not hide another real ID",
            json!({
                "text": "<@W_LITERAL> <@U_OTHER>",
                "blocks": [
                    {
                        "type": "section",
                        "text": {
                            "type": "plain_text",
                            "text": "<@W_LITERAL>"
                        }
                    }
                ]
            }),
            Some("U_BOT"),
            true,
        ),
        (
            "legacy field",
            json!({
                "text": "Alert",
                "attachments": [
                    {
                        "fields": [
                            {
                                "title": "Owner",
                                "value": "<@U_BOT>"
                            }
                        ]
                    }
                ]
            }),
            Some("U_BOT"),
            true,
        ),
        (
            "hidden legacy fallback",
            json!({
                "text": "see `<@W_OTHER>`",
                "attachments": [
                    {
                        "text": "All good",
                        "fallback": "<@U_BOT>"
                    }
                ]
            }),
            Some("U_BOT"),
            false,
        ),
        (
            "legacy title always literal syntax",
            json!({
                "text": "Alert",
                "attachments": [
                    {
                        "title": "`<@U_BOT>`",
                        "mrkdwn_in": [
                            "title"
                        ]
                    }
                ]
            }),
            Some("U_BOT"),
            true,
        ),
        (
            "linked title escapes control token",
            json!({
                "text": "see `<@W_OTHER>`",
                "attachments": [
                    {
                        "title": "<@U_BOT>",
                        "title_link": "https://example.com"
                    }
                ]
            }),
            Some("U_BOT"),
            false,
        ),
        (
            "unfurl does not invoke",
            json!({
                "text": "Alert",
                "attachments": [
                    {
                        "text": "<@U_BOT>",
                        "is_msg_unfurl": true
                    }
                ]
            }),
            Some("U_BOT"),
            false,
        ),
        (
            "null unfurl URL is absent",
            json!({
                "text": "Alert",
                "attachments": [
                    {
                        "text": "<@U_BOT>",
                        "from_url": null,
                        "original_url": ""
                    }
                ]
            }),
            Some("U_BOT"),
            true,
        ),
    ]);
    cases
        .into_iter()
        .map(|(name, event, bot, expected)| {
            let mut value = event.as_object().unwrap().clone();
            value.insert("type".into(), json!("app_mention"));
            (name, Value::Object(value), bot, expected)
        })
        .collect()
}

#[test]
fn complete_source_mention_matrix_and_attachment_precedence() {
    let mismatches: Vec<_> = cases()
        .into_iter()
        .filter_map(|(name, event, bot, expected)| {
            (slack_event_mentions_bot(&event, bot) != expected).then_some(name)
        })
        .collect();
    assert!(mismatches.is_empty(), "{mismatches:?}");
}

#[test]
fn bounded_incomplete_tokens_and_case_insensitive_matching() {
    let text = format!("{}<@u_bot|helper>", "<@U_BOT|".repeat(40_000));
    assert!(slack_event_mentions_bot(
        &json!({"type":"message","text":text}),
        Some("U_BOT")
    ));
    assert!(!slack_event_mentions_bot(
        &json!({"type":"message","text":"<@U_BOT|bad<label>"}),
        Some("U_BOT")
    ));
}
