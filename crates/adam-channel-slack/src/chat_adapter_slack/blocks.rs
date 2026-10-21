//! `@chat-adapter/slack/blocks`: [`card_to_slack_blocks`], the Card -> Block Kit converter.
//!
//! Pinned to the assertions in eve's `blocks.test.ts`, which fix the exact Block Kit JSON for
//! every card child: header/context for the title and subtitle, section/context for text runs, an
//! `actions` block for interactive children, `divider`, `image`, a two-column `section` with
//! `fields`, flattened `Section` grouping, the first `Table` as Slack's native `data_table` block
//! with later tables falling back to fixed-width mrkdwn, and a hard cap of
//! [`SLACK_MAX_BLOCKS_PER_MESSAGE`] blocks.
//!
//! Card text guards follow `vercel/chat#1040`; Slack-only button visibility follows #1010.
//! The Slack-imposed lengths and token-preserving truncators live in [`crate::limits`].

use adam_protocol::JsonValue;
use serde_json::json;

use crate::card::{ActionsChild, CardChild, CardElement, TableElement, TextStyle};
use crate::limits::{SLACK_MAX_BLOCKS_PER_MESSAGE, truncate_adapter_mrkdwn, truncate_adapter_text};

/// One Slack Block Kit block.
pub type BlockKitBlock = JsonValue;

/// `cardToSlackBlocks(card)`.
pub fn card_to_slack_blocks(card: &CardElement) -> Vec<BlockKitBlock> {
    let mut blocks = Vec::new();
    if let Some(title) = card.title.as_deref().filter(|title| !title.is_empty()) {
        blocks.push(json!({
            "type": "header",
            "text": { "type": "plain_text", "text": truncate_adapter_text(title,150), "emoji": true },
        }));
    }
    if let Some(subtitle) = card
        .subtitle
        .as_deref()
        .filter(|subtitle| !subtitle.is_empty())
    {
        blocks.push(json!({
            "type": "context",
            "elements": [{ "type": "mrkdwn", "text": truncate_adapter_mrkdwn(subtitle,3000) }],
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
                "text": { "type": "mrkdwn", "text": truncate_adapter_mrkdwn(content,3000) },
            })),
            TextStyle::Bold => blocks.push(json!({
                "type": "section",
                "text": { "type": "mrkdwn", "text": format!("*{}*",truncate_adapter_mrkdwn(content,2998)) },
            })),
            TextStyle::Muted => blocks.push(json!({
                "type": "context",
                "elements": [{ "type": "mrkdwn", "text": truncate_adapter_mrkdwn(content,3000) }],
            })),
        },
        CardChild::Link { url, label } => blocks.push(json!({
            "type": "section",
            "text": { "type": "mrkdwn", "text": format!("<{url}|{}>",truncate_adapter_mrkdwn(label,3000usize.saturating_sub(crate::limits::js_length(url)+3))) },
        })),
        CardChild::Divider => blocks.push(json!({ "type": "divider" })),
        CardChild::Image { url, alt } => blocks.push(json!({
            "type": "image",
            "image_url": url,
            "alt_text": truncate_adapter_text(alt,2000),
        })),
        CardChild::Fields { children } => blocks.push(json!({
            "type": "section",
            "fields": children
                .iter()
                .map(|field| json!({
                    "type": "mrkdwn",
                    "text": truncate_adapter_mrkdwn(&format!("*{}*\n{}", field.label, field.value),2000),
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
                    "text": { "type": "mrkdwn", "text": truncate_adapter_mrkdwn(&fixed_width_table(table),3000) },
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
                "text": { "type": "plain_text", "text": truncate_adapter_text(&button.label,75), "emoji": true },
            });
            if let Some(value) = &button.value {
                element["value"] = JsonValue::String(value.clone());
            }
            if let Some(style) = button.style.and_then(|style| style.as_slack_style()) {
                element["style"] = JsonValue::String(style.to_string());
            }
            if let Some(users) = &button.visible_to
                && !users.is_empty()
            {
                element["visible_to_user_ids"] = json!(users);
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
                "text": { "type": "plain_text", "text": truncate_adapter_text(&button.label,75), "emoji": true },
                "url": button.url,
            });
            if let Some(style) = button.style.and_then(|style| style.as_slack_style()) {
                element["style"] = JsonValue::String(style.to_string());
            }
            if let Some(users) = &button.visible_to
                && !users.is_empty()
            {
                element["visible_to_user_ids"] = json!(users);
            }
            element
        }
        ActionsChild::Select(select) => {
            let options = select
                .options
                .iter()
                .map(|option| {
                    json!({
                        "text": { "type": "plain_text", "text": truncate_adapter_text(&option.label,75) },
                        "value": option.value,
                    })
                })
                .collect::<Vec<_>>();
            let mut element = json!({
                "type": "static_select",
                "action_id": select.id,
                "placeholder": { "type": "plain_text", "text": truncate_adapter_text(&select.label,150) },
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
                        "text": { "type": "plain_text", "text": truncate_adapter_text(&option.label,75) },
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
                "placeholder": { "type": "plain_text", "text": truncate_adapter_text(&select.label,150) },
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
                element["placeholder"] =
                    json!({ "type": "plain_text", "text": truncate_adapter_text(placeholder,150) });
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
