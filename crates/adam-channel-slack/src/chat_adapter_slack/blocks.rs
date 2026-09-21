//! `@chat-adapter/slack/blocks`: [`card_to_slack_blocks`], the Card -> Block Kit converter.
//!
//! Pinned to the assertions in eve's `blocks.test.ts`, which fix the exact Block Kit JSON for
//! every card child: header/context for the title and subtitle, section/context for text runs, an
//! `actions` block for interactive children, `divider`, `image`, a two-column `section` with
//! `fields`, flattened `Section` grouping, the first `Table` as Slack's native `data_table` block
//! with later tables falling back to fixed-width mrkdwn, and a hard cap of
//! [`SLACK_MAX_BLOCKS_PER_MESSAGE`] blocks.
//!
//! eve pins `@chat-adapter/slack@4.34.0`. The package source available to this port is 4.41.0,
//! whose `cardToSlackBlocks` has since grown chart blocks, `{{emoji:name}}` placeholder
//! conversion and per-surface truncation limits (`LIMITS` in `blocks/limits.ts`) that eve's
//! pinned version does not produce — porting them would break the eve assertions this channel is
//! measured against, so they are deliberately left out. The Slack-imposed lengths eve's own code
//! enforces live in [`crate::limits`].

use adam_protocol::JsonValue;
use serde_json::json;

use crate::card::{ActionsChild, CardChild, CardElement, TableElement, TextStyle};
use crate::limits::SLACK_MAX_BLOCKS_PER_MESSAGE;

/// One Slack Block Kit block.
pub type BlockKitBlock = JsonValue;

/// `cardToSlackBlocks(card)`.
pub fn card_to_slack_blocks(card: &CardElement) -> Vec<BlockKitBlock> {
    let mut blocks = Vec::new();
    if let Some(title) = card.title.as_deref().filter(|title| !title.is_empty()) {
        blocks.push(json!({
            "type": "header",
            "text": { "type": "plain_text", "text": title, "emoji": true },
        }));
    }
    if let Some(subtitle) = card
        .subtitle
        .as_deref()
        .filter(|subtitle| !subtitle.is_empty())
    {
        blocks.push(json!({
            "type": "context",
            "elements": [{ "type": "mrkdwn", "text": subtitle }],
        }));
    }

    let mut tables_rendered = 0usize;
    for child in &card.children {
        append_child(&mut blocks, child, &mut tables_rendered);
    }

    blocks.truncate(SLACK_MAX_BLOCKS_PER_MESSAGE);
    blocks
}

fn append_child(blocks: &mut Vec<BlockKitBlock>, child: &CardChild, tables_rendered: &mut usize) {
    match child {
        CardChild::Text { content, style } => match style {
            TextStyle::Plain => blocks.push(json!({
                "type": "section",
                "text": { "type": "mrkdwn", "text": content },
            })),
            TextStyle::Bold => blocks.push(json!({
                "type": "section",
                "text": { "type": "mrkdwn", "text": format!("*{content}*") },
            })),
            TextStyle::Muted => blocks.push(json!({
                "type": "context",
                "elements": [{ "type": "mrkdwn", "text": content }],
            })),
        },
        CardChild::Link { url, label } => blocks.push(json!({
            "type": "section",
            "text": { "type": "mrkdwn", "text": format!("<{url}|{label}>") },
        })),
        CardChild::Divider => blocks.push(json!({ "type": "divider" })),
        CardChild::Image { url, alt } => blocks.push(json!({
            "type": "image",
            "image_url": url,
            "alt_text": alt,
        })),
        CardChild::Fields { children } => blocks.push(json!({
            "type": "section",
            "fields": children
                .iter()
                .map(|field| json!({
                    "type": "mrkdwn",
                    "text": format!("*{}*\n{}", field.label, field.value),
                }))
                .collect::<Vec<_>>(),
        })),
        CardChild::Actions { children } => blocks.push(json!({
            "type": "actions",
            "elements": children.iter().map(action_element).collect::<Vec<_>>(),
        })),
        CardChild::Section { children } => {
            for child in children {
                append_child(blocks, child, tables_rendered);
            }
        }
        CardChild::Table(table) => {
            if *tables_rendered == 0 {
                blocks.push(data_table_block(table));
            } else {
                blocks.push(json!({
                    "type": "section",
                    "text": { "type": "mrkdwn", "text": fixed_width_table(table) },
                }));
            }
            *tables_rendered += 1;
        }
    }
}

fn action_element(child: &ActionsChild) -> JsonValue {
    match child {
        ActionsChild::Button(button) => {
            let mut element = json!({
                "type": "button",
                "action_id": button.id,
                "text": { "type": "plain_text", "text": button.label, "emoji": true },
            });
            if let Some(value) = &button.value {
                element["value"] = JsonValue::String(value.clone());
            }
            if let Some(style) = button.style.and_then(|style| style.as_slack_style()) {
                element["style"] = JsonValue::String(style.to_string());
            }
            element
        }
        ActionsChild::LinkButton(button) => {
            let action_id = button
                .id
                .clone()
                .unwrap_or_else(|| format!("link:{}", button.url));
            let mut element = json!({
                "type": "button",
                "action_id": action_id,
                "text": { "type": "plain_text", "text": button.label, "emoji": true },
                "url": button.url,
            });
            if let Some(style) = button.style.and_then(|style| style.as_slack_style()) {
                element["style"] = JsonValue::String(style.to_string());
            }
            element
        }
        ActionsChild::Select(select) => {
            let options = select
                .options
                .iter()
                .map(|option| {
                    json!({
                        "text": { "type": "plain_text", "text": option.label },
                        "value": option.value,
                    })
                })
                .collect::<Vec<_>>();
            let mut element = json!({
                "type": "static_select",
                "action_id": select.id,
                "placeholder": { "type": "plain_text", "text": select.label },
                "options": options,
            });
            if let Some(initial) = select
                .initial_option
                .as_deref()
                .and_then(|value| select.options.iter().find(|option| option.value == value))
            {
                element["initial_option"] = json!({
                    "text": { "type": "plain_text", "text": initial.label },
                    "value": initial.value,
                });
            }
            element
        }
        ActionsChild::RadioSelect(select) => {
            let options = select
                .options
                .iter()
                .map(|option| {
                    json!({
                        "text": { "type": "plain_text", "text": option.label },
                        "value": option.value,
                    })
                })
                .collect::<Vec<_>>();
            let mut element = json!({
                "type": "radio_buttons",
                "action_id": select.id,
                "options": options,
            });
            if let Some(initial) = select
                .initial_option
                .as_deref()
                .and_then(|value| select.options.iter().find(|option| option.value == value))
            {
                element["initial_option"] = json!({
                    "text": { "type": "plain_text", "text": initial.label },
                    "value": initial.value,
                });
            }
            element
        }
        ActionsChild::ExternalSelect(select) => {
            let mut element = json!({
                "type": "external_select",
                "action_id": select.id,
                "placeholder": { "type": "plain_text", "text": select.label },
            });
            if let Some(length) = select.min_query_length {
                element["min_query_length"] = JsonValue::from(length);
            }
            element
        }
        ActionsChild::TextInput(input) => {
            let mut element = json!({
                "type": "plain_text_input",
                "action_id": input.id,
                "multiline": input.multiline,
            });
            if let Some(placeholder) = &input.placeholder {
                element["placeholder"] = json!({ "type": "plain_text", "text": placeholder });
            }
            if let Some(initial) = &input.initial_value {
                element["initial_value"] = JsonValue::String(initial.clone());
            }
            element
        }
    }
}

fn data_table_block(table: &TableElement) -> JsonValue {
    let mut rows = Vec::new();
    if !table.headers.is_empty() {
        rows.push(raw_text_row(&table.headers));
    }
    for row in &table.rows {
        rows.push(raw_text_row(row));
    }
    json!({
        "type": "data_table",
        "caption": table.caption,
        "rows": rows,
    })
}

fn raw_text_row(cells: &[String]) -> JsonValue {
    JsonValue::Array(
        cells
            .iter()
            .map(|cell| json!({ "type": "raw_text", "text": cell }))
            .collect(),
    )
}

fn fixed_width_table(table: &TableElement) -> String {
    let mut widths: Vec<usize> = table
        .headers
        .iter()
        .map(|cell| cell.chars().count())
        .collect();
    for row in &table.rows {
        for (index, cell) in row.iter().enumerate() {
            let width = cell.chars().count();
            if index >= widths.len() {
                widths.push(width);
            } else if width > widths[index] {
                widths[index] = width;
            }
        }
    }

    let mut lines = Vec::new();
    if !table.headers.is_empty() {
        lines.push(pad_row(&table.headers, &widths));
        lines.push(
            widths
                .iter()
                .map(|width| "-".repeat(*width))
                .collect::<Vec<_>>()
                .join(" | "),
        );
    }
    for row in &table.rows {
        lines.push(pad_row(row, &widths));
    }
    format!("```\n{}\n```", lines.join("\n"))
}

fn pad_row(cells: &[String], widths: &[usize]) -> String {
    cells
        .iter()
        .enumerate()
        .map(|(index, cell)| {
            let width = widths
                .get(index)
                .copied()
                .unwrap_or_else(|| cell.chars().count());
            let padding = width.saturating_sub(cell.chars().count());
            format!("{cell}{}", " ".repeat(padding))
        })
        .collect::<Vec<_>>()
        .join(" | ")
        .trim_end()
        .to_string()
}
