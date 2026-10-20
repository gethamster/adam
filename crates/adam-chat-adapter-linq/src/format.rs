//! Native rendering of Linq text decorations, matching the pinned adapter's UTF-16 ranges.
use crate::BoxError;
use pulldown_cmark::{Event, Options, Parser, Tag, TagEnd};
use serde_json::{Value, json};

pub(crate) fn decorated(markdown: &str) -> (String, Vec<Value>) {
    let mut text = String::new();
    let mut utf16 = 0usize;
    let mut stack = Vec::new();
    let mut decorations = Vec::new();
    for event in Parser::new_ext(markdown, Options::ENABLE_STRIKETHROUGH) {
        match event {
            Event::Start(Tag::Strong) => stack.push((TagEnd::Strong, "bold", utf16)),
            Event::Start(Tag::Emphasis) => stack.push((TagEnd::Emphasis, "italic", utf16)),
            Event::Start(Tag::Strikethrough) => {
                stack.push((TagEnd::Strikethrough, "strikethrough", utf16))
            }
            Event::End(end) if stack.last().is_some_and(|(tag, _, _)| *tag == end) => {
                let (_, style, start) = stack.pop().expect("checked style stack");
                if utf16 > start {
                    decorations.push(json!({"range":[start,utf16],"style":style}));
                }
            }
            Event::Text(value)
            | Event::Code(value)
            | Event::Html(value)
            | Event::InlineHtml(value) => {
                utf16 += value.encode_utf16().count();
                text.push_str(&value);
            }
            Event::SoftBreak => {
                utf16 += 1;
                text.push('\n');
            }
            _ => {}
        }
    }
    let leading = text[..text.len() - text.trim_start().len()]
        .encode_utf16()
        .count();
    let trimmed = text.trim().to_owned();
    let length = trimmed.encode_utf16().count();
    let decorations = decorations
        .into_iter()
        .filter_map(|decoration| {
            let start = (decoration["range"][0].as_u64()? as usize)
                .saturating_sub(leading)
                .min(length);
            let end = (decoration["range"][1].as_u64()? as usize)
                .saturating_sub(leading)
                .min(length);
            (end > start).then(|| json!({"range":[start,end],"style":decoration["style"]}))
        })
        .collect();
    (trimmed, decorations)
}
fn card_text(child: &Value) -> String {
    match child["type"].as_str() {
        Some("text") => decorated(child["content"].as_str().unwrap_or_default()).0,
        Some("button") => child["label"].as_str().unwrap_or_default().into(),
        Some("actions") => {
            let labels = child["children"]
                .as_array()
                .into_iter()
                .flatten()
                .map(card_text)
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>();
            if labels.is_empty() {
                String::new()
            } else {
                format!("Options: {}", labels.join(", "))
            }
        }
        _ => String::new(),
    }
}
pub(crate) fn parts(body: &Value) -> Result<Value, BoxError> {
    let (text, decorations) = if let Some(markdown) = body["markdown"].as_str() {
        decorated(markdown)
    } else {
        (
            body["children"]
                .as_array()
                .into_iter()
                .flatten()
                .map(card_text)
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
                .join("\n"),
            Vec::new(),
        )
    };
    if text.is_empty() {
        return Err("Linq message must include text or media.".into());
    }
    let mut part = json!({"type":"text","value":text});
    if !decorations.is_empty() {
        part["text_decorations"] = Value::Array(decorations);
    }
    Ok(json!({"parts":[part]}))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn decorations_preserve_nested_utf16_ranges_and_trim_offsets() {
        let (value, ranges) = decorated("  **🦀 *hello***  ");
        assert_eq!(value, "🦀 hello");
        assert_eq!(
            ranges,
            vec![
                json!({"range":[3,8],"style":"italic"}),
                json!({"range":[0,8],"style":"bold"})
            ]
        );
    }
    #[test]
    fn plain_text_omits_markdown_link_targets_and_formats_card_choices() {
        assert_eq!(
            decorated("[hello](https://example.com) ~~old~~ `code`").0,
            "hello old code"
        );
        assert_eq!(parts(&json!({"children":[{"type":"text","content":"**Proceed?**"},{"type":"actions","children":[{"type":"button","label":"Yes"},{"type":"button","label":"No"}]}]})).unwrap(),json!({"parts":[{"type":"text","value":"Proceed?\nOptions: Yes, No"}]}));
    }
}
