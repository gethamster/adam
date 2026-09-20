//! HTML conversion for `web_fetch` (`execution/web-fetch/html.ts`).

use std::sync::LazyLock;

use regex::Regex;

/// Converts an HTML string to Markdown with Turndown-equivalent options (ATX headings, `-`
/// bullets, fenced code blocks, `*` emphasis, `---` rules), dropping scripts, styles, meta and
/// link elements.
pub fn convert_html_to_markdown(html: &str) -> String {
    let converter = htmd::HtmlToMarkdown::builder()
        .skip_tags(vec!["script", "style", "meta", "link"])
        .options(htmd::options::Options {
            heading_style: htmd::options::HeadingStyle::Atx,
            hr_style: htmd::options::HrStyle::Dashes,
            bullet_list_marker: htmd::options::BulletListMarker::Dash,
            code_block_style: htmd::options::CodeBlockStyle::Fenced,
            code_block_fence: htmd::options::CodeBlockFence::Backticks,
            ..Default::default()
        })
        .build();
    converter
        .convert(html)
        .unwrap_or_else(|_| extract_text_from_html(html))
}

static SCRIPT_LIKE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?is)<(script|style|noscript)\b[^>]*>.*?</(?:script|style|noscript)>")
        .expect("regex")
});
static BLOCK_CLOSE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)</(p|div|br|h[1-6]|li|tr|blockquote|pre|section|article|header|footer|nav|aside|main|figure|figcaption|details|summary)>")
        .expect("regex")
});
static BR: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)<br\s*/?>").expect("regex"));
static TAG: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"<[^>]+>").expect("regex"));
static SPACES: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"[ \t]+").expect("regex"));
static BLANK_RUNS: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\n{3,}").expect("regex"));
static ENTITY: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)&amp;|&gt;|&lt;|&nbsp;|&quot;|&#39;|&#x27;|&#x2F;").expect("regex")
});

/// Strips HTML tags and extracts readable text content.
pub fn extract_text_from_html(html: &str) -> String {
    let text = SCRIPT_LIKE.replace_all(html, "");
    let text = BLOCK_CLOSE.replace_all(&text, "\n");
    let text = BR.replace_all(&text, "\n");
    let text = TAG.replace_all(&text, "");
    let text = decode_html_entities(&text);
    let collapsed = text
        .split('\n')
        .map(|line| SPACES.replace_all(line, " ").trim().to_string())
        .collect::<Vec<_>>()
        .join("\n");
    BLANK_RUNS
        .replace_all(&collapsed, "\n\n")
        .trim()
        .to_string()
}

fn decode_html_entities(text: &str) -> String {
    ENTITY
        .replace_all(text, |captures: &regex::Captures<'_>| {
            match captures[0].to_ascii_lowercase().as_str() {
                "&amp;" => "&",
                "&gt;" => ">",
                "&lt;" => "<",
                "&nbsp;" => " ",
                "&quot;" => "\"",
                "&#39;" | "&#x27;" => "'",
                "&#x2f;" => "/",
                _ => "",
            }
            .to_string()
        })
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_text() {
        let html = "<html><head><style>x{}</style><script>bad()</script></head><body><h1>Hi</h1><p>a &amp; b<br>c</p>\n\n\n<div>d</div></body></html>";
        assert_eq!(extract_text_from_html(html), "Hi\na & b\nc\n\nd");
    }

    #[test]
    fn converts_markdown() {
        let markdown =
            convert_html_to_markdown("<h1>Title</h1><ul><li>one</li></ul><script>x()</script>");
        assert!(markdown.contains("# Title"));
        assert!(markdown.contains("-   one"));
        assert!(!markdown.contains("x()"));
    }
}
