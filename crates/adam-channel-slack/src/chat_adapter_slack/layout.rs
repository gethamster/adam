//! Typed layout-body extraction from pinned Chat #1062. Eve's richer context extraction is
//! separate: interactive labels and image descriptions never silently become visible body text.
use regex::Regex;
use serde_json::Value;
use std::{collections::HashSet, sync::LazyLock};

use super::format::slack_mrkdwn_to_markdown;

#[path = "layout_table.rs"]
mod table;
#[cfg(test)]
#[path = "layout_tests.rs"]
mod tests;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SlackLayoutText {
    Mrkdwn(String),
    PlainText(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SlackLayoutItem {
    Text(SlackLayoutText),
    Table {
        rows: Vec<Vec<SlackLayoutText>>,
        headerless: bool,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SlackLayoutBody {
    pub items: Vec<SlackLayoutItem>,
}

/// Returns a body only when every block is supported and some visible text is present.
/// A `None` result tells the caller to retain its text/table fallback path.
pub fn layout_block_body(event: &Value) -> Option<SlackLayoutBody> {
    let blocks = event["blocks"].as_array()?;
    if !blocks.iter().all(|block| {
        matches!(
            block["type"].as_str(),
            Some(
                "actions"
                    | "context"
                    | "divider"
                    | "header"
                    | "image"
                    | "section"
                    | "table"
                    | "data_table"
            )
        )
    }) {
        return None;
    }
    let mut items = Vec::new();
    for block in blocks {
        match block["type"].as_str() {
            Some("section") => {
                push_text(&mut items, &block["text"]);
                for field in block["fields"].as_array().into_iter().flatten() {
                    push_text(&mut items, field);
                }
            }
            Some("header") => push_text(&mut items, &block["text"]),
            Some("context") => {
                for element in block["elements"].as_array().into_iter().flatten() {
                    push_text(&mut items, element);
                }
            }
            Some("image") => push_text(&mut items, &block["title"]),
            Some("table" | "data_table") => {
                if let Some(item) = table::parse(block) {
                    items.push(item);
                }
            }
            _ => {}
        }
    }
    items
        .iter()
        .any(|item| matches!(item, SlackLayoutItem::Text(_)))
        .then_some(SlackLayoutBody { items })
}

fn push_text(items: &mut Vec<SlackLayoutItem>, object: &Value) {
    let Some(text) = object["text"]
        .as_str()
        .map(str::trim)
        .filter(|text| !text.is_empty())
    else {
        return;
    };
    let text = match object["type"].as_str() {
        Some("mrkdwn") => SlackLayoutText::Mrkdwn(text.to_string()),
        Some("plain_text") => SlackLayoutText::PlainText(text.to_string()),
        _ => return,
    };
    items.push(SlackLayoutItem::Text(text));
}

impl SlackLayoutBody {
    /// Native formatted content uses Markdown; literal objects are escaped before assembly.
    pub fn markdown(&self) -> String {
        self.markdown_with(slack_mrkdwn_to_markdown)
    }

    /// Allows the native Eve consumer to retain its code/identity-preserving conversion.
    pub fn markdown_with(&self, convert: impl Fn(&str) -> String) -> String {
        self.items
            .iter()
            .map(|item| match item {
                SlackLayoutItem::Text(text) => render_text_with(text, &convert),
                SlackLayoutItem::Table { rows, headerless } => {
                    table::markdown(rows, *headerless, &convert)
                }
            })
            .collect::<Vec<_>>()
            .join("\n\n")
    }

    /// Resolves only mrkdwn/table references through the caller's existing lookup boundary.
    /// Plain-text objects remain literal and never initiate identity lookups.
    pub fn map_mrkdwn(&self, resolve: impl Fn(&str) -> String) -> Self {
        let map = |text: &SlackLayoutText| match text {
            SlackLayoutText::Mrkdwn(text) => SlackLayoutText::Mrkdwn(resolve(text)),
            SlackLayoutText::PlainText(text) => SlackLayoutText::PlainText(text.clone()),
        };
        Self {
            items: self
                .items
                .iter()
                .map(|item| match item {
                    SlackLayoutItem::Text(text) => SlackLayoutItem::Text(map(text)),
                    SlackLayoutItem::Table { rows, headerless } => SlackLayoutItem::Table {
                        rows: rows
                            .iter()
                            .map(|row| row.iter().map(&map).collect())
                            .collect(),
                        headerless: *headerless,
                    },
                })
                .collect(),
        }
    }

    /// Links belong to the rendered mrkdwn body, never its notification or literal objects.
    pub fn link_urls(&self) -> Vec<String> {
        static URL: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r"<(https?://[^>]{1,2048})>").unwrap());
        let mut seen = HashSet::new();
        self.items
            .iter()
            .filter_map(|item| match item {
                SlackLayoutItem::Text(SlackLayoutText::Mrkdwn(text)) => Some(text),
                _ => None,
            })
            .flat_map(|text| URL.captures_iter(text))
            .filter_map(|capture| {
                let url = capture[1].split('|').next().unwrap_or_default().to_string();
                seen.insert(url.clone()).then_some(url)
            })
            .collect()
    }
}

fn render_text_with(text: &SlackLayoutText, convert: &dyn Fn(&str) -> String) -> String {
    match text {
        SlackLayoutText::Mrkdwn(text) => convert(text),
        SlackLayoutText::PlainText(text) => literal_paragraphs(text),
    }
}

fn literal_paragraphs(text: &str) -> String {
    let mut paragraphs = Vec::new();
    let mut lines = Vec::new();
    for line in text.lines() {
        if line.trim().is_empty() {
            if !lines.is_empty() {
                paragraphs.push(lines.join("  \n"));
                lines.clear();
            }
        } else {
            lines.push(escape_literal(line));
        }
    }
    if !lines.is_empty() {
        paragraphs.push(lines.join("  \n"));
    }
    paragraphs.join("\n\n")
}

fn escape_literal(text: &str) -> String {
    let mut result = String::with_capacity(text.len());
    let ordered = text
        .find(|character: char| !character.is_ascii_digit())
        .filter(|index| {
            *index > 0
                && matches!(text.as_bytes()[*index], b'.' | b')')
                && text
                    .as_bytes()
                    .get(index + 1)
                    .is_some_and(u8::is_ascii_whitespace)
        });
    let mut leading = true;
    for (index, character) in text.char_indices() {
        if leading && matches!(character, ' ' | '\t') {
            result.push_str(if character == ' ' { "&#32;" } else { "&#9;" });
            continue;
        }
        leading = false;
        if character == '&' {
            result.push_str("&amp;");
            continue;
        }
        let unordered = index == 0
            && matches!(character, '-' | '+')
            && text.as_bytes().get(1).is_some_and(u8::is_ascii_whitespace);
        if matches!(
            character,
            '\\' | '`' | '*' | '_' | '[' | ']' | '(' | ')' | '#' | '<' | '>' | '|' | '~' | '!'
        ) || unordered
            || ordered == Some(index)
        {
            result.push('\\');
        }
        result.push(character);
    }
    result
}
