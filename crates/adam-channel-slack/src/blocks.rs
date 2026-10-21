//! Card -> Block Kit conversion for the Slack channel (`public/channels/slack/blocks.ts`).

use crate::card::{ActionsChild, CardChild, CardElement, card_child_to_fallback_text};
use crate::chat_adapter_slack::blocks::{BlockKitBlock, card_to_slack_blocks};

pub use crate::chat_adapter_slack::blocks::BlockKitBlock as SlackBlockKitBlock;

/// Converts a Chat SDK card into Slack Block Kit blocks.
pub fn card_to_blocks(card: &CardElement) -> Vec<BlockKitBlock> {
    let prepared = CardElement {
        title: card.title.clone(),
        subtitle: card.subtitle.clone(),
        children: card.children.iter().map(preserve_link_action_id).collect(),
    };
    card_to_slack_blocks(&prepared)
}

/// Creates the plain-text fallback used for notifications and accessibility.
pub fn card_to_fallback_text(card: &CardElement) -> String {
    let mut lines: Vec<String> = Vec::new();
    if let Some(title) = &card.title {
        lines.push(title.clone());
    }
    if let Some(subtitle) = &card.subtitle {
        lines.push(subtitle.clone());
    }
    for child in &card.children {
        let text = card_child_to_fallback_text(child);
        if !text.is_empty() {
            lines.push(text);
        }
    }
    lines.join("\n").trim().to_string()
}

/// `preserveLinkActionId`: a link button without an explicit id keeps a stable `link:<url>`
/// action id so a later `block_actions` callback can still be attributed.
fn preserve_link_action_id(child: &CardChild) -> CardChild {
    match child {
        CardChild::Section { children } => CardChild::Section {
            children: children.iter().map(preserve_link_action_id).collect(),
        },
        CardChild::Actions { children } => CardChild::Actions {
            children: children
                .iter()
                .map(|action| match action {
                    ActionsChild::LinkButton(button) if button.id.is_none() => {
                        let mut button = button.clone();
                        button.id = Some(format!("link:{}", button.url));
                        ActionsChild::LinkButton(button)
                    }
                    other => other.clone(),
                })
                .collect(),
        },
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn button_visibility_is_optional_display_metadata_and_omits_empty_lists() {
        let button = |id: &str, users: Option<Vec<String>>| {
            ActionsChild::Button(crate::card::ButtonElement {
                id: id.into(),
                label: id.into(),
                style: None,
                value: None,
                visible_to: users,
            })
        };
        let details = ActionsChild::LinkButton(crate::card::LinkButtonElement {
            id: None,
            url: "https://example.com".into(),
            label: "Details".into(),
            style: None,
            visible_to: Some(vec!["U123".into(), "U456".into()]),
        });
        let source = card(vec![actions(vec![
            button("approve", Some(vec!["U123".into()])),
            details,
            button("everyone", None),
            button("empty", Some(vec![])),
        ])]);
        let wire = serde_json::to_value(&source).unwrap();
        assert_eq!(
            wire["children"][0]["children"][1]["visibleTo"],
            json!(["U123", "U456"])
        );
        let restored: CardElement = serde_json::from_value(wire).unwrap();
        let result = card_to_blocks(&restored);
        assert_eq!(
            result[0]["elements"][0]["visible_to_user_ids"],
            json!(["U123"])
        );
        assert_eq!(
            result[0]["elements"][1]["visible_to_user_ids"],
            json!(["U123", "U456"])
        );
        assert_eq!(
            result[0]["elements"][1]["action_id"],
            "link:https://example.com"
        );
        for index in [2, 3] {
            assert!(
                result[0]["elements"][index]
                    .get("visible_to_user_ids")
                    .is_none()
            );
        }
    }

    #[test]
    fn card_text_guards_preserve_unicode_boundaries_and_bold_delimiters() {
        let source = CardElement {
            title: Some("😀".repeat(151)),
            subtitle: Some("s".repeat(3001)),
            children: vec![
                card_text_styled("b".repeat(4000), TextStyle::Bold),
                actions(vec![crate::card::button("go", "x".repeat(100))]),
            ],
        };
        let original = source.clone();
        let result = card_to_blocks(&source);
        assert!(crate::limits::js_length(result[0]["text"]["text"].as_str().unwrap()) <= 150);
        assert!(
            crate::limits::js_length(result[1]["elements"][0]["text"].as_str().unwrap()) <= 3000
        );
        let bold = result[2]["text"]["text"].as_str().unwrap();
        assert!(bold.starts_with('*') && bold.ends_with('*'));
        assert!(crate::limits::js_length(bold) <= 3000);
        assert!(
            crate::limits::js_length(result[3]["elements"][0]["text"]["text"].as_str().unwrap())
                <= 75
        );
        assert_eq!(source, original);
    }
    use crate::card::{
        ActionsChild, ButtonElement, ButtonStyle, LinkButtonElement, SelectElement, TextStyle,
        actions, card, card_text, card_text_styled, divider, field, fields, image, section,
        select_option, table,
    };
    use pretty_assertions::assert_eq;
    use serde_json::json;

    #[test]
    fn renders_title_and_subtitle_as_header_and_context_blocks() {
        let blocks = card_to_blocks(&CardElement {
            title: Some("Order #1234".into()),
            subtitle: Some("Ready for pickup".into()),
            children: Vec::new(),
        });
        assert_eq!(
            blocks,
            vec![
                json!({ "type": "header", "text": { "type": "plain_text", "text": "Order #1234", "emoji": true } }),
                json!({ "type": "context", "elements": [{ "type": "mrkdwn", "text": "Ready for pickup" }] }),
            ]
        );
    }

    #[test]
    fn converts_plain_bold_and_muted_text_children() {
        let blocks = card_to_blocks(&card(vec![
            card_text("Hello"),
            card_text_styled("Important", TextStyle::Bold),
            card_text_styled("hint", TextStyle::Muted),
        ]));
        assert_eq!(
            blocks,
            vec![
                json!({ "type": "section", "text": { "type": "mrkdwn", "text": "Hello" } }),
                json!({ "type": "section", "text": { "type": "mrkdwn", "text": "*Important*" } }),
                json!({ "type": "context", "elements": [{ "type": "mrkdwn", "text": "hint" }] }),
            ]
        );
    }

    #[test]
    fn converts_an_actions_block_with_primary_and_danger_buttons() {
        let blocks = card_to_blocks(&card(vec![actions(vec![
            ActionsChild::Button(ButtonElement {
                visible_to: None,
                id: "approve".into(),
                label: "Approve".into(),
                style: Some(ButtonStyle::Primary),
                value: None,
            }),
            ActionsChild::Button(ButtonElement {
                visible_to: None,
                id: "cancel".into(),
                label: "Cancel".into(),
                style: Some(ButtonStyle::Danger),
                value: Some("force".into()),
            }),
        ])]));
        assert_eq!(
            blocks,
            vec![json!({
                "type": "actions",
                "elements": [
                    {
                        "type": "button",
                        "action_id": "approve",
                        "text": { "type": "plain_text", "text": "Approve", "emoji": true },
                        "style": "primary",
                    },
                    {
                        "type": "button",
                        "action_id": "cancel",
                        "text": { "type": "plain_text", "text": "Cancel", "emoji": true },
                        "value": "force",
                        "style": "danger",
                    },
                ],
            })]
        );
    }

    #[test]
    fn converts_link_buttons_with_a_synthetic_action_id_and_url() {
        let blocks = card_to_blocks(&card(vec![actions(vec![
            ActionsChild::LinkButton(LinkButtonElement {
                visible_to: None,
                id: None,
                url: "https://example.com/docs".into(),
                label: "View docs".into(),
                style: None,
            }),
            ActionsChild::LinkButton(LinkButtonElement {
                visible_to: None,
                id: Some("account".into()),
                url: "https://example.com/account".into(),
                label: "Account".into(),
                style: None,
            }),
        ])]));
        assert_eq!(
            blocks[0],
            json!({
                "type": "actions",
                "elements": [
                    {
                        "action_id": "link:https://example.com/docs",
                        "text": { "emoji": true, "text": "View docs", "type": "plain_text" },
                        "type": "button",
                        "url": "https://example.com/docs",
                    },
                    {
                        "action_id": "account",
                        "text": { "emoji": true, "text": "Account", "type": "plain_text" },
                        "type": "button",
                        "url": "https://example.com/account",
                    },
                ],
            })
        );
    }

    #[test]
    fn preserves_a_selected_option() {
        let blocks = card_to_blocks(&card(vec![actions(vec![ActionsChild::Select(
            SelectElement {
                id: "priority".into(),
                label: "Priority".into(),
                initial_option: Some("high".into()),
                options: vec![select_option("Low", "low"), select_option("High", "high")],
            },
        )])]));
        assert_eq!(
            blocks[0]["elements"][0]["initial_option"],
            json!({ "text": { "text": "High", "type": "plain_text" }, "value": "high" })
        );
    }

    #[test]
    fn limits_the_number_of_blocks() {
        let children = (0..60)
            .map(|index| card_text(format!("item {index}")))
            .collect();
        assert_eq!(card_to_blocks(&card(children)).len(), 50);
    }

    #[test]
    fn converts_divider_image_and_fields_children() {
        let blocks = card_to_blocks(&card(vec![
            divider(),
            image("https://example.com/cat.png", "cat"),
            fields(vec![field("Name", "Alice"), field("Role", "Engineer")]),
        ]));
        assert_eq!(blocks[0], json!({ "type": "divider" }));
        assert_eq!(
            blocks[1],
            json!({ "type": "image", "image_url": "https://example.com/cat.png", "alt_text": "cat" })
        );
        assert_eq!(
            blocks[2],
            json!({
                "type": "section",
                "fields": [
                    { "type": "mrkdwn", "text": "*Name*\nAlice" },
                    { "type": "mrkdwn", "text": "*Role*\nEngineer" },
                ],
            })
        );
    }

    #[test]
    fn flattens_a_sections_children_into_the_surrounding_block_sequence() {
        let blocks = card_to_blocks(&card(vec![section(vec![card_text("inner"), divider()])]));
        assert_eq!(
            blocks,
            vec![
                json!({ "type": "section", "text": { "type": "mrkdwn", "text": "inner" } }),
                json!({ "type": "divider" }),
            ]
        );
    }

    #[test]
    fn renders_the_first_table_as_a_native_slack_data_table_block() {
        let blocks = card_to_blocks(&card(vec![table(
            vec!["Name".into(), "Role".into()],
            vec![
                vec!["Alice".into(), "Engineer".into()],
                vec!["Bob".into(), "Designer".into()],
            ],
        )]));
        assert_eq!(
            blocks[0],
            json!({
                "type": "data_table",
                "caption": "Table",
                "rows": [
                    [
                        { "type": "raw_text", "text": "Name" },
                        { "type": "raw_text", "text": "Role" },
                    ],
                    [
                        { "type": "raw_text", "text": "Alice" },
                        { "type": "raw_text", "text": "Engineer" },
                    ],
                    [
                        { "type": "raw_text", "text": "Bob" },
                        { "type": "raw_text", "text": "Designer" },
                    ],
                ],
            })
        );
    }

    #[test]
    fn falls_back_to_fixed_width_mrkdwn_for_additional_tables() {
        let blocks = card_to_blocks(&card(vec![
            table(vec!["A".into()], vec![vec!["1".into()]]),
            table(vec!["B".into()], vec![vec!["2".into()]]),
        ]));
        assert_eq!(blocks[0]["type"], "data_table");
        assert_eq!(blocks[1]["type"], "section");
        let text = blocks[1]["text"]["text"].as_str().unwrap();
        assert!(text.contains("```"));
        assert!(text.contains('B'));
    }

    #[test]
    fn card_to_fallback_text_joins_title_subtitle_and_child_fallback_text() {
        let text = card_to_fallback_text(&CardElement {
            title: Some("Heading".into()),
            subtitle: Some("Caption".into()),
            children: vec![card_text("Body content"), divider()],
        });
        assert_eq!(text, "Heading\nCaption\nBody content");
    }
}
