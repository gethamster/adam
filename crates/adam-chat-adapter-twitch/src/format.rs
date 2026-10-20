use adam_chat_adapter::{AdapterPostableMessage, CardChild};
use pulldown_cmark::{Event, Options, Parser, Tag, TagEnd};

fn children(nodes: &[CardChild]) -> String {
    nodes
        .iter()
        .map(|node| match node {
            CardChild::Text { content } => content.clone(),
            CardChild::Actions { children: items } => children(items),
            CardChild::Button { button } => button.label.clone(),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

pub(crate) fn render(message: &AdapterPostableMessage, limit: usize) -> String {
    let source = match message {
        AdapterPostableMessage::Markdown { markdown } => markdown.clone(),
        AdapterPostableMessage::Card(card) => children(&card.children),
    };
    let mut text = String::new();
    let mut links = Vec::new();
    for event in Parser::new_ext(
        &source,
        Options::ENABLE_TABLES | Options::ENABLE_STRIKETHROUGH,
    ) {
        match event {
            Event::Text(value) | Event::Code(value) => text.push_str(&value),
            Event::SoftBreak | Event::HardBreak => text.push('\n'),
            Event::Start(Tag::Link { dest_url, .. }) => {
                links.push((text.len(), dest_url.to_string()))
            }
            Event::End(TagEnd::Link) => {
                if let Some((start, url)) = links.pop()
                    && text[start..] != url
                {
                    text.push_str(&format!(" ({url})"));
                }
            }
            Event::Start(Tag::Item) => text.push_str("\n• "),
            Event::End(
                TagEnd::Paragraph | TagEnd::Heading(_) | TagEnd::CodeBlock | TagEnd::TableRow,
            ) => text.push('\n'),
            Event::End(TagEnd::TableCell) => text.push_str(" | "),
            _ => {}
        }
    }
    // Preserve intentional inline spacing while collapsing whitespace around line breaks.
    let lines = text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    truncate(&lines, limit)
}

fn truncate(text: &str, limit: usize) -> String {
    if text.chars().count() <= limit {
        return text.into();
    }
    let kept = text
        .chars()
        .take(limit.saturating_sub(1))
        .collect::<String>();
    let space = kept
        .char_indices()
        .rfind(|(_, c)| *c == ' ')
        .map(|(i, _)| i);
    let cut = space
        .filter(|i| kept[..*i].chars().count() >= limit / 2)
        .unwrap_or(kept.len());
    format!("{}…", kept[..cut].trim_end())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn truncation_counts_unicode_scalars_and_preserves_words() {
        assert_eq!(truncate(&"😀".repeat(501), 500).chars().count(), 500);
        assert_eq!(truncate("hello world again", 14), "hello world…");
        assert_eq!(
            render(&AdapterPostableMessage::markdown("one  two\n three"), 500),
            "one  two three"
        );
    }
}
