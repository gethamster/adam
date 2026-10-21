//! Inbound mrkdwn extraction (`public/channels/slack/inbound-content.ts`).
//!
//! Slack messages frequently carry their readable content in Block Kit blocks or legacy
//! attachments rather than the top-level `text`, so the channel derives one mrkdwn string from all
//! three sources before handing the message to the model.

use adam_protocol::{JsonObject, JsonValue};

use crate::chat_adapter_slack::format::format_slack_link;

/// Renders typed layout text while retaining Eve's additional controls, descriptions and
/// attachment context. Other event shapes retain the existing enriched fallback behavior.
pub fn resolve_slack_inbound_markdown(text: &str, raw: &JsonObject) -> String {
    resolve_slack_inbound_markdown_with(text, raw, crate::mrkdwn::slack_mrkdwn_to_gfm)
}

pub(crate) fn resolve_slack_inbound_markdown_with(
    text: &str,
    raw: &JsonObject,
    convert: impl Fn(&str) -> String,
) -> String {
    let Some(body) =
        crate::chat_adapter_slack::layout::layout_block_body(&JsonValue::Object(raw.clone()))
    else {
        return convert(&resolve_slack_inbound_mrkdwn(text, raw));
    };
    let mut segments = vec![body.markdown_with(&convert)];
    let mut context = layout_context_lines(raw.get("blocks"));
    context.extend(extract_legacy_attachment_lines(raw.get("attachments")));
    if !context.is_empty() {
        segments.push(convert(&context.join("\n")));
    }
    segments.join("\n")
}

fn layout_context_lines(blocks: Option<&JsonValue>) -> Vec<String> {
    let mut lines = Vec::new();
    for block in blocks.and_then(JsonValue::as_array).into_iter().flatten() {
        let Some(block) = block.as_object() else {
            continue;
        };
        match block.get("type").and_then(JsonValue::as_str) {
            Some("section") => append_section_accessory_line(&mut lines, block.get("accessory")),
            Some("actions") => append_actions_line(&mut lines, block.get("elements")),
            Some("image") => push_non_empty(&mut lines, block.get("alt_text")),
            Some("table" | "data_table") => {
                append_text_object_line(&mut lines, block.get("caption"))
            }
            Some("context") => {
                for element in block
                    .get("elements")
                    .and_then(JsonValue::as_array)
                    .into_iter()
                    .flatten()
                {
                    if element["type"] == "image" {
                        push_non_empty(&mut lines, element.get("alt_text"));
                    }
                }
            }
            _ => {}
        }
    }
    lines
}

/// Derives inbound mrkdwn from top-level text plus Block Kit and legacy attachments.
///
/// eve wraps the whole derivation in a `try`/`catch` that falls back to the raw text; the Rust
/// port has no throwing paths, so the fallible step ([`format_slack_link`]) is handled inline and
/// this function is total.
pub fn resolve_slack_inbound_mrkdwn(text: &str, raw: &JsonObject) -> String {
    let extracted = extract_slack_structured_mrkdwn(raw.get("blocks"), raw.get("attachments"));
    let trimmed_text = text.trim();

    // Slack displays supported layout blocks instead of its notification fallback, regardless
    // of relative length (vercel/chat#1062). Retain Eve's richer action/image rendering and
    // legacy attachments; unknown or rich-text blocks keep the existing fallback policy.
    if has_complete_layout_body(raw.get("blocks")) && !extracted.is_empty() {
        return extracted;
    }

    if trimmed_text.is_empty() {
        return extracted;
    }
    if extracted.is_empty() {
        return text.to_string();
    }

    let normalized_extracted = normalize_comparable_text(&extracted);
    let normalized_trimmed = normalize_comparable_text(trimmed_text);
    if normalized_extracted == normalized_trimmed {
        return text.to_string();
    }

    if extracted.len() > trimmed_text.len() && normalized_extracted.contains(&normalized_trimmed) {
        return extracted;
    }

    if has_shared_message_attachment(raw.get("attachments")) {
        if normalized_trimmed.contains(&normalized_extracted) {
            return text.to_string();
        }
        return format!("{text}\n{extracted}");
    }

    if extracted.len() >= trimmed_text.len() * 2 {
        let has_legacy_attachments = raw
            .get("attachments")
            .and_then(JsonValue::as_array)
            .is_some_and(|attachments| !attachments.is_empty());
        if has_legacy_attachments && !normalized_extracted.contains(&normalized_trimmed) {
            return format!("{text}\n{extracted}");
        }
        return extracted;
    }

    text.to_string()
}

fn has_complete_layout_body(blocks: Option<&JsonValue>) -> bool {
    let Some(blocks) = blocks
        .and_then(JsonValue::as_array)
        .filter(|blocks| !blocks.is_empty())
    else {
        return false;
    };
    blocks.iter().all(|block| {
        matches!(
            block.get("type").and_then(JsonValue::as_str),
            Some(
                "section"
                    | "header"
                    | "context"
                    | "image"
                    | "divider"
                    | "actions"
                    | "table"
                    | "data_table"
            )
        )
    }) && blocks.iter().any(|block| {
        matches!(
            block.get("type").and_then(JsonValue::as_str),
            Some("section" | "header" | "context" | "image")
        )
    })
}

fn extract_slack_structured_mrkdwn(
    blocks: Option<&JsonValue>,
    legacy_attachments: Option<&JsonValue>,
) -> String {
    let mut lines = extract_block_kit_lines(blocks);
    lines.extend(extract_legacy_attachment_lines(legacy_attachments));
    lines.join("\n").trim().to_string()
}

fn extract_block_kit_lines(blocks: Option<&JsonValue>) -> Vec<String> {
    let Some(blocks) = blocks.and_then(JsonValue::as_array) else {
        return Vec::new();
    };

    let mut lines = Vec::new();
    for block in blocks {
        let Some(block) = block.as_object() else {
            continue;
        };
        match block.get("type").and_then(JsonValue::as_str) {
            Some("section") => {
                append_text_object_line(&mut lines, block.get("text"));
                append_field_lines(&mut lines, block.get("fields"));
                append_section_accessory_line(&mut lines, block.get("accessory"));
            }
            Some("header") => append_text_object_line(&mut lines, block.get("text")),
            Some("video") => {
                append_text_object_line(&mut lines, block.get("title"));
                append_text_object_line(&mut lines, block.get("description"));
            }
            // The markdown block carries a raw markdown string, not a text object.
            Some("markdown") => {
                if let Some(text) = block
                    .get("text")
                    .and_then(JsonValue::as_str)
                    .filter(|text| !text.is_empty())
                {
                    lines.push(text.to_string());
                }
            }
            Some("table") | Some("data_table") => append_table_lines(&mut lines, block),
            Some("card") => append_card_lines(&mut lines, block),
            Some("carousel") => {
                if let Some(elements) = block.get("elements").and_then(JsonValue::as_array) {
                    for card in elements {
                        if let Some(card) = card.as_object() {
                            append_card_lines(&mut lines, card);
                        }
                    }
                }
            }
            Some("container") => {
                append_text_object_line(&mut lines, block.get("title"));
                append_text_object_line(&mut lines, block.get("subtitle"));
                lines.extend(extract_block_kit_lines(block.get("child_blocks")));
            }
            Some("context") => append_element_lines(&mut lines, block.get("elements")),
            Some("actions") => append_actions_line(&mut lines, block.get("elements")),
            Some("rich_text") => append_rich_text_line(&mut lines, block.get("elements")),
            Some("image") => {
                if let Some(alt) = block
                    .get("alt_text")
                    .and_then(JsonValue::as_str)
                    .filter(|alt| !alt.is_empty())
                {
                    lines.push(alt.to_string());
                }
                if matches!(block.get("title"), Some(JsonValue::Object(_))) {
                    append_text_object_line(&mut lines, block.get("title"));
                }
            }
            _ => {}
        }
    }

    lines
}

fn extract_legacy_attachment_lines(legacy_attachments: Option<&JsonValue>) -> Vec<String> {
    let Some(attachments) = legacy_attachments.and_then(JsonValue::as_array) else {
        return Vec::new();
    };

    let mut lines: Vec<String> = Vec::new();
    for attachment in attachments {
        let Some(attachment) = attachment.as_object() else {
            continue;
        };
        let attachment_start = lines.len();

        push_non_empty(&mut lines, attachment.get("pretext"));
        push_non_empty(&mut lines, attachment.get("title"));
        push_non_empty(&mut lines, attachment.get("text"));
        append_legacy_field_lines(&mut lines, attachment.get("fields"));
        push_non_empty(&mut lines, attachment.get("footer"));
        lines.extend(extract_block_kit_lines(attachment.get("blocks")));
        lines.extend(extract_slack_message_unfurl_lines(
            attachment.get("message_blocks"),
        ));
        // Fallback is per-attachment and only when this attachment has no other visible fields;
        // nested blocks count, and earlier attachments must not suppress a later fallback.
        if lines.len() == attachment_start {
            push_non_empty(&mut lines, attachment.get("fallback"));
        }
    }

    lines
}

fn has_shared_message_attachment(legacy_attachments: Option<&JsonValue>) -> bool {
    let Some(attachments) = legacy_attachments.and_then(JsonValue::as_array) else {
        return false;
    };
    attachments.iter().any(|attachment| {
        attachment.as_object().is_some_and(|attachment| {
            attachment
                .get("message_blocks")
                .is_some_and(JsonValue::is_array)
                || attachment.get("is_share") == Some(&JsonValue::Bool(true))
                || attachment.get("is_msg_unfurl") == Some(&JsonValue::Bool(true))
                || attachment.get("is_reply_unfurl") == Some(&JsonValue::Bool(true))
        })
    })
}

fn extract_slack_message_unfurl_lines(message_blocks: Option<&JsonValue>) -> Vec<String> {
    let Some(message_blocks) = message_blocks.and_then(JsonValue::as_array) else {
        return Vec::new();
    };

    let mut lines = Vec::new();
    for message_block in message_blocks {
        let Some(message) = message_block
            .as_object()
            .and_then(|block| block.get("message"))
            .and_then(JsonValue::as_object)
        else {
            continue;
        };
        let block_lines = extract_block_kit_lines(message.get("blocks"));
        if !block_lines.is_empty() {
            lines.extend(block_lines);
        } else {
            push_non_empty(&mut lines, message.get("text"));
        }
    }

    lines
}

fn push_non_empty(lines: &mut Vec<String>, value: Option<&JsonValue>) {
    if let Some(text) = value
        .and_then(JsonValue::as_str)
        .filter(|text| !text.is_empty())
    {
        lines.push(text.to_string());
    }
}

fn append_text_object_line(lines: &mut Vec<String>, text_object: Option<&JsonValue>) {
    let text = read_slack_text_object(text_object);
    if !text.is_empty() {
        lines.push(text);
    }
}

fn append_field_lines(lines: &mut Vec<String>, fields: Option<&JsonValue>) {
    let Some(fields) = fields.and_then(JsonValue::as_array) else {
        return;
    };
    for field in fields {
        append_text_object_line(lines, Some(field));
    }
}

fn append_element_lines(lines: &mut Vec<String>, elements: Option<&JsonValue>) {
    let Some(elements) = elements.and_then(JsonValue::as_array) else {
        return;
    };
    for element in elements {
        let Some(object) = element.as_object() else {
            continue;
        };
        if object.get("type").and_then(JsonValue::as_str) == Some("image") {
            if let Some(alt) = object
                .get("alt_text")
                .and_then(JsonValue::as_str)
                .filter(|alt| !alt.is_empty())
            {
                lines.push(alt.to_string());
            }
            continue;
        }
        append_text_object_line(lines, Some(element));
    }
}

fn append_section_accessory_line(lines: &mut Vec<String>, accessory: Option<&JsonValue>) {
    let Some(object) = accessory.and_then(JsonValue::as_object) else {
        return;
    };
    if object.get("type").and_then(JsonValue::as_str) == Some("button") {
        append_actions_line(
            lines,
            Some(&JsonValue::Array(vec![JsonValue::Object(object.clone())])),
        );
    }
}

fn append_card_lines(lines: &mut Vec<String>, card: &JsonObject) {
    append_text_object_line(lines, card.get("title"));
    append_text_object_line(lines, card.get("subtitle"));
    append_text_object_line(lines, card.get("body"));
    append_text_object_line(lines, card.get("subtext"));
    append_actions_line(lines, card.get("actions"));
}

fn append_table_lines(lines: &mut Vec<String>, block: &JsonObject) {
    append_text_object_line(lines, block.get("caption"));
    let Some(rows) = block.get("rows").and_then(JsonValue::as_array) else {
        return;
    };
    for row in rows {
        let Some(row) = row.as_array() else {
            continue;
        };
        let cells: Vec<String> = row.iter().map(table_cell_to_plain).collect();
        if cells.iter().any(|cell| !cell.is_empty()) {
            lines.push(cells.join(" | "));
        }
    }
}

fn table_cell_to_plain(cell: &JsonValue) -> String {
    let Some(cell) = cell.as_object() else {
        return String::new();
    };
    if cell.get("type").and_then(JsonValue::as_str) == Some("rich_text") {
        return rich_text_parts_to_plain(cell.get("elements"));
    }
    if let Some(text) = cell.get("text").and_then(JsonValue::as_str) {
        return text.to_string();
    }
    match cell.get("value") {
        Some(JsonValue::String(value)) => value.clone(),
        Some(JsonValue::Number(value)) => value.to_string(),
        _ => String::new(),
    }
}

/// Bracketed so the model can tell interactive controls apart from body copy.
fn append_actions_line(lines: &mut Vec<String>, elements: Option<&JsonValue>) {
    let Some(elements) = elements.and_then(JsonValue::as_array) else {
        return;
    };
    let labels: Vec<String> = elements
        .iter()
        .map(|element| match element.as_object() {
            Some(element) => read_slack_text_object(element.get("text")),
            None => String::new(),
        })
        .filter(|label| !label.is_empty())
        .collect();
    if !labels.is_empty() {
        lines.push(
            labels
                .iter()
                .map(|label| format!("[{label}]"))
                .collect::<Vec<_>>()
                .join(" "),
        );
    }
}

fn append_legacy_field_lines(lines: &mut Vec<String>, fields: Option<&JsonValue>) {
    let Some(fields) = fields.and_then(JsonValue::as_array) else {
        return;
    };
    for field in fields {
        let Some(field) = field.as_object() else {
            continue;
        };
        let title = field
            .get("title")
            .and_then(JsonValue::as_str)
            .unwrap_or_default()
            .trim();
        let value = field
            .get("value")
            .and_then(JsonValue::as_str)
            .unwrap_or_default()
            .trim();
        if !title.is_empty() && !value.is_empty() {
            lines.push(format!("{title}: {value}"));
        } else if !value.is_empty() {
            lines.push(value.to_string());
        } else if !title.is_empty() {
            lines.push(title.to_string());
        }
    }
}

fn append_rich_text_line(lines: &mut Vec<String>, elements: Option<&JsonValue>) {
    let text = rich_text_parts_to_plain(elements);
    if !text.is_empty() {
        lines.push(text);
    }
}

fn rich_text_parts_to_plain(elements: Option<&JsonValue>) -> String {
    let Some(elements) = elements.and_then(JsonValue::as_array) else {
        return String::new();
    };
    elements
        .iter()
        .map(|element| match element.as_object() {
            Some(element) => rich_text_part_to_plain(element),
            None => String::new(),
        })
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join("\n")
}

fn rich_text_part_to_plain(element: &JsonObject) -> String {
    match element.get("type").and_then(JsonValue::as_str) {
        Some("rich_text_section") | Some("rich_text_preformatted") | Some("rich_text_quote") => {
            rich_text_inline_to_plain(element.get("elements"))
        }
        Some("rich_text_list") => rich_text_list_to_plain(element),
        _ => String::new(),
    }
}

fn rich_text_inline_to_plain(elements: Option<&JsonValue>) -> String {
    let Some(elements) = elements.and_then(JsonValue::as_array) else {
        return String::new();
    };

    let mut parts: Vec<String> = Vec::new();
    for element in elements {
        let Some(element) = element.as_object() else {
            continue;
        };
        let text = element.get("text").and_then(JsonValue::as_str);
        match element.get("type").and_then(JsonValue::as_str) {
            Some("text") => {
                if let Some(text) = text {
                    parts.push(text.to_string());
                }
            }
            Some("link") => {
                let url = element.get("url").and_then(JsonValue::as_str);
                match (url, text) {
                    (Some(url), Some(text)) => {
                        parts.push(format_inbound_rich_text_link(url, text));
                    }
                    (None, Some(text)) => parts.push(text.to_string()),
                    (Some(url), None) => parts.push(url.to_string()),
                    (None, None) => {}
                }
            }
            Some("emoji") => {
                if let Some(name) = element.get("name").and_then(JsonValue::as_str) {
                    parts.push(format!(":{name}:"));
                }
            }
            // Mentions become mrkdwn tokens so slack_mrkdwn_to_gfm renders them the same way it
            // renders mentions in top-level text.
            Some("user") => {
                if let Some(user_id) = element.get("user_id").and_then(JsonValue::as_str) {
                    parts.push(format!("<@{user_id}>"));
                }
            }
            Some("channel") => {
                if let Some(channel_id) = element.get("channel_id").and_then(JsonValue::as_str) {
                    parts.push(format!("<#{channel_id}>"));
                }
            }
            Some("usergroup") => {
                if let Some(usergroup_id) = element.get("usergroup_id").and_then(JsonValue::as_str)
                {
                    parts.push(format!("<!subteam^{usergroup_id}>"));
                }
            }
            Some("broadcast") => {
                if let Some(range) = element.get("range").and_then(JsonValue::as_str) {
                    parts.push(format!("<!{range}>"));
                }
            }
            Some("date") => {
                if let Some(fallback) = element.get("fallback").and_then(JsonValue::as_str) {
                    parts.push(fallback.to_string());
                }
            }
            _ => {}
        }
    }

    parts.concat()
}

fn rich_text_list_to_plain(list: &JsonObject) -> String {
    let Some(elements) = list.get("elements").and_then(JsonValue::as_array) else {
        return String::new();
    };
    elements
        .iter()
        .map(|item| match item.as_object() {
            Some(item) => rich_text_inline_to_plain(item.get("elements")),
            None => String::new(),
        })
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join("\n")
}

/// Reads the `text` string from a Slack composition text object (`{ text: "..." }`).
pub fn read_slack_text_object(text_object: Option<&JsonValue>) -> String {
    text_object
        .and_then(JsonValue::as_object)
        .and_then(|object| object.get("text"))
        .and_then(JsonValue::as_str)
        .unwrap_or_default()
        .to_string()
}

fn normalize_comparable_text(input: &str) -> String {
    input.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// eve catches a `TypeError` from `formatSlackLink` and falls back to `label (url)`.
fn format_inbound_rich_text_link(url: &str, label: &str) -> String {
    format_slack_link(url, label).unwrap_or_else(|_| format!("{label} ({url})"))
}
