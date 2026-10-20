//! Native Spectrum text formatting (UTF-16 offsets).
use crate::{BoxError, spectrum_wire::TextFormat};
use pulldown_cmark::{Event, Options, Parser, Tag, TagEnd};
use serde_json::Value;
fn markdown(value: &str) -> (String, Vec<TextFormat>) {
    let mut text = String::new();
    let mut length = 0i32;
    let mut stack = Vec::new();
    let mut formatting = Vec::new();
    for event in Parser::new_ext(value, Options::ENABLE_STRIKETHROUGH) {
        match event {
            Event::Start(Tag::Strong) => stack.push((TagEnd::Strong, "bold", length)),
            Event::Start(Tag::Emphasis) => stack.push((TagEnd::Emphasis, "italic", length)),
            Event::Start(Tag::Strikethrough) => {
                stack.push((TagEnd::Strikethrough, "strikethrough", length))
            }
            Event::End(end) if stack.last().is_some_and(|(tag, _, _)| *tag == end) => {
                let (_, kind, start) = stack.pop().expect("style exists");
                if length > start {
                    formatting.push(TextFormat {
                        r#type: kind.into(),
                        start,
                        length: length - start,
                    });
                }
            }
            Event::Text(value) | Event::Code(value) => {
                length += value.encode_utf16().count() as i32;
                text.push_str(&value);
            }
            Event::SoftBreak | Event::HardBreak => {
                length += 1;
                text.push('\n');
            }
            Event::End(TagEnd::Paragraph | TagEnd::Heading(_) | TagEnd::Item)
                if !text.ends_with('\n') =>
            {
                length += 1;
                text.push('\n');
            }
            _ => {}
        }
    }
    while text.ends_with('\n') {
        text.pop();
    }
    let size = text.encode_utf16().count() as i32;
    for run in &mut formatting {
        run.length = run.length.min(size - run.start);
    }
    (text, formatting)
}
fn card(child: &Value) -> String {
    match child["type"].as_str() {
        Some("text") => markdown(child["content"].as_str().unwrap_or_default()).0,
        Some("button") => child["label"].as_str().unwrap_or_default().into(),
        Some("actions") => child["children"]
            .as_array()
            .into_iter()
            .flatten()
            .map(card)
            .collect::<Vec<_>>()
            .join(", "),
        _ => String::new(),
    }
}
pub(crate) fn render(body: &Value) -> Result<(String, Vec<TextFormat>), BoxError> {
    let (text, formatting) = if let Some(text) = body["markdown"].as_str() {
        markdown(text)
    } else {
        (
            body["children"]
                .as_array()
                .into_iter()
                .flatten()
                .map(card)
                .collect::<Vec<_>>()
                .join("\n"),
            Vec::new(),
        )
    };
    if text.trim().is_empty() {
        return Err("Photon requires nonempty text or an attachment.".into());
    }
    Ok((text, formatting))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn markdown_uses_utf16_bold_and_preserves_paragraph_boundaries() {
        let (text, formatting) = render(
            &serde_json::json!({"markdown":"**🦀 hello**\n\nNext [label](https://example.com)"}),
        )
        .unwrap();
        assert_eq!(text, "🦀 hello\nNext label");
        assert_eq!(formatting.len(), 1);
        assert_eq!(
            formatting[0],
            TextFormat {
                r#type: "bold".into(),
                start: 0,
                length: 8
            }
        );
    }
}
