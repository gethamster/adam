//! Port of `cli/commands/registry-presentation.ts`/`registry-search-presentation.ts` as PLAIN TEXT
//! formatting: no ANSI color, no terminal-width wrapping (`wrapVisibleLine`/`clipVisible` are not
//! ported — a future `adam-cli`/`adam-tui` owns terminal rendering; this crate hands it data and
//! a simple single-paragraph rendering). `normalize_registry_text` keeps eve's exact behavior.

use crate::item::RegistryItem;
use crate::metadata::{Implementation, parse_registry_presentation_manifest};
use crate::search::{RegistryCatalogItem, RegistryCatalogResult};

/// Collapses internal whitespace and unescapes quotes, mirroring `sanitizeForTerminal` +
/// `normalizeRegistryText`'s string cleanup (terminal control-sequence stripping is N/A for plain
/// text output, so this only does the whitespace/quote normalization).
pub fn normalize_registry_text(value: &str) -> String {
    strip_terminal_controls(value)
        .replace("\\\"", "\"")
        .replace("\\'", "'")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

/// `sanitizeForTerminal`: drops escape sequences (CSI `ESC [ ... final`, OSC `ESC ] ... BEL|ST`,
/// and two-byte `ESC x`) and every other control character except whitespace, so registry text
/// cannot spoof the terminal (retitle it, move the cursor, or hide output).
fn strip_terminal_controls(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    let mut chars = value.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\u{1b}' {
            match chars.next() {
                Some('[') => {
                    for next in chars.by_ref() {
                        if ('\u{40}'..='\u{7e}').contains(&next) {
                            break;
                        }
                    }
                }
                Some(']') => {
                    while let Some(next) = chars.next() {
                        if next == '\u{7}' {
                            break;
                        }
                        if next == '\u{1b}' && chars.peek() == Some(&'\\') {
                            chars.next();
                            break;
                        }
                    }
                }
                _ => {}
            }
            continue;
        }
        if ch.is_control() && !ch.is_whitespace() {
            continue;
        }
        out.push(ch);
    }
    out
}

fn description_summary(description: &str) -> String {
    let normalized = normalize_registry_text(description);
    // The first sentence ends at `.`/`!`/`?` followed by whitespace (so `Next.js` stays whole).
    let bytes = normalized.as_bytes();
    let end = bytes.iter().enumerate().position(|(index, byte)| {
        matches!(byte, b'.' | b'!' | b'?')
            && bytes.get(index + 1).is_some_and(u8::is_ascii_whitespace)
    });
    match end {
        Some(index) => normalized[..=index].to_string(),
        None => normalized,
    }
}

/// One labeled group of search results, as rendered by [`format_search_results`].
pub struct SearchSection {
    pub label: String,
    pub items: Vec<RegistryCatalogItem>,
    pub total: usize,
}

fn render_search_item(item: &RegistryCatalogItem) -> String {
    let title = item.name.rsplit('/').next().unwrap_or(&item.name);
    let mut lines = vec![
        format!("  {title}"),
        format!("    {}", normalize_registry_text(&item.address)),
    ];
    if let Some(description) = &item.description {
        let summary = description_summary(description);
        if !summary.is_empty() {
            lines.push(format!("    {summary}"));
        }
    }
    lines.join("\n")
}

/// Formats catalog search results as plain text (`printRegistrySearchResults`, minus JSON output
/// and terminal theming — the caller decides `--json` output and coloring).
pub fn format_search_results(query: Option<&str>, sections: &[SearchSection]) -> String {
    if sections.iter().all(|section| section.items.is_empty()) {
        return match query.map(normalize_registry_text) {
            Some(query) if !query.is_empty() => format!("No registry items match \"{query}\"."),
            _ => "No registry items found.".to_string(),
        };
    }
    let rendered: Vec<String> = sections
        .iter()
        .filter(|section| !section.items.is_empty())
        .map(|section| {
            let count = format!(
                "{} result{}",
                section.total,
                if section.total == 1 { "" } else { "s" }
            );
            let detail = if section.items.len() < section.total {
                format!("showing {} of {count}", section.items.len())
            } else {
                count
            };
            let heading = format!("{} ({detail})", section.label);
            let body: Vec<String> = section.items.iter().map(render_search_item).collect();
            std::iter::once(heading)
                .chain(body)
                .collect::<Vec<_>>()
                .join("\n")
        })
        .collect();
    rendered.join("\n")
}

/// Renders one registry item's human-readable view (`registryViewText`); falls back to pretty JSON
/// when the manifest does not parse as a presentation manifest.
pub fn registry_view_text(item: &str, manifest: &RegistryItem) -> String {
    let raw = serde_json::to_value(manifest).unwrap_or(serde_json::Value::Null);
    let Some(presentation) = parse_registry_presentation_manifest(&raw) else {
        return serde_json::to_string_pretty(&raw).unwrap_or_default();
    };

    let mut lines = vec![
        presentation
            .title
            .clone()
            .unwrap_or_else(|| item.to_string()),
        item.to_string(),
    ];
    if let Some(description) = &presentation.description {
        lines.push(String::new());
        lines.push(description.clone());
    }
    if let Some(metadata) = &presentation.metadata {
        if let Some(implementation) = metadata.implementation {
            let label = match implementation {
                Implementation::Native => "First-class adam channel",
                Implementation::ChatSdk => "Chat SDK adapter",
            };
            lines.push(String::new());
            lines.push(format!("Implementation  {label}"));
        }
        if metadata.setup.is_some() {
            lines.push("Setup           Guided setup".to_string());
        }
        if let Some(docs) = &metadata.docs {
            // Site-relative docs paths (`/docs/channels/slack`) point at the repository's
            // `docs/` tree; there is no hosted docs site.
            let docs = if let Some(path) = docs.strip_prefix('/') {
                format!("https://github.com/gethamster/adam/blob/main/{path}.md")
            } else {
                docs.clone()
            };
            lines.push(format!("Documentation   {docs}"));
        }
    }
    lines.push("Source          Official adam registry".to_string());
    if !presentation.dependencies.is_empty() {
        lines.push(String::new());
        lines.push("Packages".to_string());
        lines.extend(
            presentation
                .dependencies
                .iter()
                .map(|value| format!("  {value}")),
        );
    }
    if !presentation.file_targets.is_empty() {
        lines.push(String::new());
        lines.push("Files".to_string());
        lines.extend(
            presentation
                .file_targets
                .iter()
                .map(|value| format!("  {value}")),
        );
    }
    lines.join("\n")
}

/// Builds the sections `format_search_results` renders from a raw [`RegistryCatalogResult`],
/// grouped by source.
pub fn sections_from_result(result: &RegistryCatalogResult, order: &[&str]) -> Vec<SearchSection> {
    order
        .iter()
        .filter_map(|source| {
            let items: Vec<RegistryCatalogItem> = result
                .items
                .iter()
                .filter(|item| item.source == *source)
                .cloned()
                .collect();
            if items.is_empty() {
                return None;
            }
            let total = items.len();
            Some(SearchSection {
                label: (*source).to_string(),
                items,
                total,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_whitespace_and_quotes() {
        assert_eq!(
            normalize_registry_text("  hello   \\\"world\\\"  "),
            "hello \"world\""
        );
    }

    #[test]
    fn formats_no_results_message() {
        assert_eq!(
            format_search_results(Some("xyz"), &[]),
            "No registry items match \"xyz\"."
        );
        assert_eq!(format_search_results(None, &[]), "No registry items found.");
    }

    #[test]
    fn formats_a_search_section() {
        let items = vec![RegistryCatalogItem {
            address: "channel/slack".into(),
            name: "channel/slack".into(),
            title: None,
            item_type: None,
            description: Some("Post messages to Slack.".into()),
            source: "adam".into(),
        }];
        let sections = vec![SearchSection {
            label: "adam".to_string(),
            items,
            total: 1,
        }];
        let text = format_search_results(Some("slack"), &sections);
        assert!(text.contains("adam (1 result)"));
        assert!(text.contains("slack"));
        assert!(text.contains("Post messages to Slack."));
    }

    #[test]
    fn renders_the_item_view() {
        let item: RegistryItem = serde_json::from_value(serde_json::json!({
            "name": "channel/slack",
            "type": "registry:channel",
            "title": "Slack",
            "description": "Slack channel.",
            "files": [{"target": "channels/slack.rs"}],
            "meta": {"adam": {"implementation": "native"}}
        }))
        .unwrap();
        let text = registry_view_text("channel/slack", &item);
        assert!(text.starts_with("Slack\nchannel/slack"));
        assert!(text.contains("First-class adam channel"));
        assert!(text.contains("channels/slack.rs"));
    }
}
