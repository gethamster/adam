//! Plaintext and mention boundaries for GitLab-flavored Markdown.
pub(super) fn plain_text(body: &str, mentions_only: bool) -> String {
    use pulldown_cmark::{Event, Tag, TagEnd};
    let mut text = String::new();
    let mut excluded = 0usize;
    let mut table_cell_index = 0usize;
    let mut table_row_start = 0usize;
    for event in pulldown_cmark::Parser::new_ext(
        body,
        pulldown_cmark::Options::ENABLE_GFM
            | pulldown_cmark::Options::ENABLE_TABLES
            | pulldown_cmark::Options::ENABLE_STRIKETHROUGH
            | pulldown_cmark::Options::ENABLE_TASKLISTS,
    ) {
        match event {
            Event::Start(Tag::CodeBlock(_) | Tag::BlockQuote(_)) => {
                excluded += 1;
                text.push(if mentions_only { ' ' } else { '\n' });
            }
            Event::End(TagEnd::CodeBlock | TagEnd::BlockQuote(_)) => {
                excluded = excluded.saturating_sub(1);
                text.push(if mentions_only { ' ' } else { '\n' });
            }
            Event::Start(Tag::TableHead | Tag::TableRow) => {
                if !text.is_empty() && !text.ends_with('\n') {
                    text.push('\n');
                }
                table_cell_index = 0;
                table_row_start = text.len();
            }
            Event::Start(Tag::TableCell) => {
                if table_cell_index > 0 {
                    text.push('\t');
                }
                table_cell_index += 1;
            }
            Event::End(TagEnd::TableHead | TagEnd::TableRow) => {
                if text[table_row_start..].trim().is_empty() {
                    text.truncate(table_row_start);
                } else {
                    text.push('\n');
                }
            }
            Event::End(TagEnd::TableCell) => {}
            Event::Html(value) | Event::InlineHtml(value) if !mentions_only => {
                text.push_str(&value)
            }
            Event::Start(Tag::Paragraph | Tag::Heading { .. } | Tag::Item)
            | Event::End(TagEnd::Paragraph | TagEnd::Heading(_) | TagEnd::Item) => text.push('\n'),
            Event::Text(value) if excluded == 0 || !mentions_only => text.push_str(&value),
            Event::Code(value) if !mentions_only => text.push_str(&value),
            Event::Code(_) | Event::Html(_) | Event::InlineHtml(_) if mentions_only => {
                text.push(' ')
            }
            Event::SoftBreak | Event::HardBreak => text.push('\n'),
            _ => {}
        }
    }
    text.trim_matches('\n').to_string()
}

pub(super) fn mentions(text: &str, name: &str) -> bool {
    let needle = format!("@{}", name.to_lowercase());
    let text = text.to_lowercase();
    text.match_indices(&needle).any(|(i, _)| {
        text[..i]
            .chars()
            .next_back()
            .is_none_or(|c| !c.is_alphanumeric() && c != '_')
            && text[i + needle.len()..]
                .chars()
                .next()
                .is_none_or(|c| !c.is_alphanumeric() && c != '_' && c != '-')
    })
}
