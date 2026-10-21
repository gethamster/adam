//! Native scanning for Slack's inline/token boundaries and paired code-fence normalization.
use super::{convert_slack_tokens, wrap_paired_emphasis};
use regex::Regex;
use std::sync::LazyLock;

fn angle_end(text: &str, start: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut end = start + 1;
    while end < bytes.len() && !matches!(bytes[end], b'<' | b'>' | b'\n' | b'\r') {
        end += 1;
    }
    (bytes.get(end) == Some(&b'>')).then_some(end + 1)
}
fn inline_end(text: &str, start: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut end = start + 1;
    while end < bytes.len() && !matches!(bytes[end], b'`' | b'\n' | b'\r') {
        end += 1;
    }
    (bytes.get(end) == Some(&b'`')).then_some(end + 1)
}
fn plain(text: &str) -> String {
    let text = wrap_paired_emphasis(&wrap_paired_emphasis(text, '*', "**"), '~', "~~");
    let mut result = String::with_capacity(text.len());
    let mut start = 0;
    let mut cursor = 0;
    while cursor < text.len() {
        let (end, code) = match text.as_bytes()[cursor] {
            b'<' => (angle_end(&text, cursor), false),
            b'`' if text[cursor..].starts_with("```") => {
                cursor += 3;
                continue;
            }
            b'`' => (inline_end(&text, cursor), true),
            _ => {
                cursor += 1;
                continue;
            }
        };
        let Some(end) = end else {
            cursor += 1;
            continue;
        };
        result.push_str(&convert_slack_tokens(&text[start..cursor], true));
        if code {
            result.push_str(&text[cursor..end]);
        } else {
            result.push_str(&convert_slack_tokens(&text[cursor..end], true));
        }
        cursor = end;
        start = end;
    }
    result.push_str(&convert_slack_tokens(&text[start..], true));
    result
}
fn escape_leading_block_marker(text: &str) -> String {
    static BLOCK: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^(?:&gt;|&lt;|#{1,6}(?:[ \t\n]|$)|[-+*](?:[ \t\n]|$)|`{3,}|~{3,}|(?:[-*_][ \t]*){3,}(?:\n|$))").unwrap()
    });
    static ORDERED: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^([0-9]{1,9})([.)])([ \t\n]|$)").unwrap());
    let rest = text.trim_start_matches([' ', '\t']);
    let prefix = if rest.len() < text.len() { " " } else { "" };
    if BLOCK.is_match(rest) {
        return format!("{prefix}\\{rest}");
    }
    format!("{prefix}{}", ORDERED.replace(rest, "$1\\$2$3"))
}
fn append_text(result: &mut String, text: &str, moved_to_own_line: bool) {
    if moved_to_own_line {
        result.push_str(&plain(&escape_leading_block_marker(text)));
    } else {
        result.push_str(&plain(text));
    }
}
fn append_fence(result: &mut String, content: &str) {
    if !result.is_empty() && !result.ends_with('\n') {
        result.push('\n');
    }
    result.push_str("```");
    if !content.starts_with('\n') {
        result.push('\n');
    }
    // Slack's special mentions stay literal in code. Ordinary link/user/channel tokens use
    // the same conversion as the pinned SDK, without interpreting emphasis inside the fence.
    result.push_str(&convert_slack_tokens(content, false));
    if !content.ends_with('\n') {
        result.push('\n');
    }
    result.push_str("```");
}

pub(super) fn convert(text: &str) -> String {
    if !text.contains("```") {
        return plain(text);
    }
    let mut result = String::with_capacity(text.len());
    let mut start = 0;
    let mut cursor = 0;
    let mut moved_to_own_line = false;
    let mut line_start = 0;
    let mut line_quoted = None;
    while cursor < text.len() {
        match text.as_bytes()[cursor] {
            b'<' => {
                cursor = angle_end(text, cursor).unwrap_or(cursor + 1);
                continue;
            }
            b'`' => {}
            _ => {
                if text.as_bytes()[cursor] == b'\n' {
                    line_start = cursor + 1;
                    line_quoted = None;
                }
                cursor += 1;
                continue;
            }
        }
        if !text[cursor..].starts_with("```") {
            cursor = inline_end(text, cursor).unwrap_or(cursor + 1);
            continue;
        }
        let content_start = cursor + 3;
        let Some(relative_end) = text[content_start..].find("```") else {
            cursor = content_start;
            continue;
        };
        if *line_quoted.get_or_insert_with(|| text[line_start..].trim_start().starts_with("&gt;")) {
            cursor = content_start;
            continue;
        }
        let content_end = content_start + relative_end;
        append_text(&mut result, &text[start..cursor], moved_to_own_line);
        moved_to_own_line = false;
        append_fence(&mut result, &text[content_start..content_end]);
        cursor = content_end + 3;
        if let Some(relative) = text[content_start..cursor].rfind('\n') {
            line_start = content_start + relative + 1;
            line_quoted = None;
        }
        start = cursor;
        if cursor < text.len() && text.as_bytes()[cursor] != b'\n' {
            result.push('\n');
            moved_to_own_line = true;
        }
    }
    append_text(&mut result, &text[start..], moved_to_own_line);
    result
}
