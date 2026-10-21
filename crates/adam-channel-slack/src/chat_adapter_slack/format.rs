//! `@chat-adapter/slack/format`: mrkdwn <-> Markdown primitives.
//!
//! Ported from the package's own source (`packages/adapter-slack/src/format/index.ts`). eve pins
//! `@chat-adapter/slack@4.34.0`; the source available here is 4.41.0, so where the two disagree
//! this port keeps the behaviour eve's `mrkdwn.test.ts` asserts and says so at the call site.
//!
//! - [`format_slack_link`] builds `<url|label>`, escaping Slack's three control characters in the
//!   label and rejecting a URL that already contains one (eve catches that rejection as a
//!   `TypeError` and leaves the original Markdown link in place).
//! - [`markdown_bold_to_slack_mrkdwn`] rewrites `**bold**` to Slack's single-star `*bold*`.
//! - [`slack_mrkdwn_to_markdown`] decodes mentions, channel references, links, paired emphasis and
//!   HTML entities back into GFM.

use std::sync::LazyLock;

use regex::{Captures, Regex};

/// Raised by [`format_slack_link`] for a URL Slack's link syntax cannot express. eve models this
/// as a `TypeError` and falls back to the unconverted Markdown.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct SlackLinkError(pub String);

/// Escapes the three characters Slack treats as mrkdwn control characters.
pub fn escape_slack_text(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

/// Reverses [`escape_slack_text`]. `&amp;` is decoded last so `&amp;lt;` round-trips to `&lt;`.
pub fn unescape_slack_text(text: &str) -> String {
    text.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&amp;", "&")
}

/// `formatSlackLink(url, label?)`: Slack's `<url|label>` syntax, or `<url>` for an empty label.
///
/// Returns [`SlackLinkError`] when the URL itself contains `<`, `>` or `|`, which Slack's link
/// syntax cannot carry (the package raises a `TypeError`, which eve's `mrkdwn.ts` and
/// `inbound-content.ts` both catch to fall back to the unconverted Markdown).
pub fn format_slack_link(url: &str, label: &str) -> Result<String, SlackLinkError> {
    if url.contains('<') || url.contains('>') || url.contains('|') {
        return Err(SlackLinkError(format!(
            "url cannot contain Slack control characters: {url}"
        )));
    }
    if label.is_empty() {
        return Ok(format!("<{url}>"));
    }
    Ok(format!("<{url}|{}>", escape_slack_text(label)))
}

/// `markdownBoldToSlackMrkdwn(input)`: `**bold**` becomes `*bold*`.
///
/// The package's pattern is `/\*\*(.+?)\*\*/g`, so the run may contain single stars and never
/// crosses a newline (JavaScript's `.` excludes `\n`, as Rust's does).
pub fn markdown_bold_to_slack_mrkdwn(input: &str) -> String {
    static BOLD: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\*\*(.+?)\*\*").unwrap());
    BOLD.replace_all(input, "*$1*").into_owned()
}

/// `convertSlackTokens(mrkdwn)`: rewrites Slack's `<…>` control tokens.
///
/// One deliberate difference from the 4.41.0 source: a labelled channel reference renders as
/// `#label`, not `#label (C1)`. eve pins 4.34.0 and `mrkdwn.test.ts` asserts
/// `"see <#C1|general> and <#C2>"` becomes `"see #general and #C2"`, so this port keeps eve's
/// behaviour.
fn convert_slack_tokens(input: &str) -> String {
    static USER_LABELLED: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"<@([A-Z0-9_]+)\|([^<>]+)>").unwrap());
    static USER: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"<@([A-Z0-9_]+)>").unwrap());
    static CHANNEL_LABELLED: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"<#([A-Z0-9_]+)\|([^<>]+)>").unwrap());
    static CHANNEL: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"<#([A-Z0-9_]+)>").unwrap());
    static REVERSED_LINK: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"<([^<>|]+)\|(https?://[^|<>]+)>").unwrap());
    static LABELLED_LINK: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"<(https?://[^|<>]+)\|([^<>]+)>").unwrap());
    static BARE_LINK: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"<(https?://[^<>]+)>").unwrap());
    static SPECIAL: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"<!(here|channel|everyone)(?:\|[^<>]*)?>").unwrap());
    static GROUP_LABELLED: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"<!subteam\^([A-Z0-9_]+)\|@?([^<>]+)>").unwrap());
    static GROUP: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"<!subteam\^([A-Z0-9_]+)>").unwrap());
    static CONTACT: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"<((?:mailto|tel):([^|<>]+))(?:\|([^<>]+))?>").unwrap());

    let output = SPECIAL.replace_all(input, "@$1").into_owned();
    let output = GROUP_LABELLED.replace_all(&output, "@$2").into_owned();
    let output = GROUP.replace_all(&output, "@$1").into_owned();
    let output = USER_LABELLED.replace_all(&output, "@$2").into_owned();
    let output = USER.replace_all(&output, "@$1").into_owned();
    let output = CHANNEL_LABELLED.replace_all(&output, "#$2").into_owned();
    let output = CHANNEL.replace_all(&output, "#$1").into_owned();
    // `<label|https://…>`: the package normalizes the reversed form before decoding it. The
    // negative lookahead `(?!https?://)` on the label has no Rust equivalent, so the guard is a
    // filter on the captured label instead.
    let output = REVERSED_LINK
        .replace_all(&output, |caps: &Captures<'_>| {
            if ["http://", "https://", "mailto:", "tel:"]
                .iter()
                .any(|scheme| caps[1].starts_with(scheme))
            {
                caps[0].to_string()
            } else {
                format!("<{}|{}>", &caps[2], &caps[1])
            }
        })
        .into_owned();
    let output = LABELLED_LINK.replace_all(&output, "[$2]($1)").into_owned();
    let output = BARE_LINK.replace_all(&output, "$1").into_owned();
    CONTACT
        .replace_all(&output, |caps: &Captures<'_>| {
            let label = caps.get(3).or_else(|| caps.get(2)).unwrap().as_str();
            format!(
                "[{}]({})",
                escape_markdown_label(label),
                caps[1]
                    .replace('\\', "\\\\")
                    .replace('(', "\\(")
                    .replace(')', "\\)")
            )
        })
        .into_owned()
}

fn escape_markdown_label(label: &str) -> String {
    let mut escaped = String::with_capacity(label.len());
    for character in label.chars() {
        if matches!(character, '\\' | '[' | ']' | '*' | '_' | '~' | '`') {
            escaped.push('\\');
        }
        escaped.push(character);
    }
    escaped
}

/// `slackMrkdwnToMarkdown(input)`: decodes Slack mrkdwn into GFM.
///
/// Rewrites Slack's control tokens, upgrades paired `*bold*` and `~strike~` to `**bold**` /
/// `~~strike~~`, and finally unescapes Slack's HTML entities. eve's `mrkdwn.ts` splits fenced and
/// inline code out before calling this, so the package's fence-normalization path is unreachable
/// from the Slack channel and is not ported.
pub fn slack_mrkdwn_to_markdown(input: &str) -> String {
    let output = wrap_paired_emphasis(input, '*', "**");
    let output = wrap_paired_emphasis(&output, '~', "~~");
    // Token conversion must not interpret literal Slack tokens in code (chat#960/#957).
    static CODE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?s)```.*?```|`[^`\r\n]*`").unwrap());
    let mut result = String::with_capacity(output.len());
    let mut start = 0;
    for code in CODE.find_iter(&output) {
        result.push_str(&unescape_slack_text(&convert_slack_tokens(
            &output[start..code.start()],
        )));
        result.push_str(code.as_str());
        start = code.end();
    }
    result.push_str(&unescape_slack_text(&convert_slack_tokens(
        &output[start..],
    )));
    result
}

/// The package guards both emphasis rewrites with lookarounds
/// (`(?<![_*\\])\*([^*\n]+)\*(?![_*])` and `(?<!~)~([^~\n]+)~(?!~)`) so an already-doubled run
/// is left alone. Rust's `regex` has no lookaround, so the scan is written out by hand.
fn wrap_paired_emphasis(input: &str, marker: char, replacement: &str) -> String {
    let chars: Vec<char> = input.chars().collect();
    let protected = protected_characters(&chars);
    let guarded_before: &[char] = if marker == '*' {
        &['_', '*', '\\']
    } else {
        &['~']
    };
    let guarded_after: &[char] = if marker == '*' { &['_', '*'] } else { &['~'] };

    let mut output = String::with_capacity(input.len());
    let mut index = 0usize;
    while index < chars.len() {
        if chars[index] != marker
            || protected[index]
            || index
                .checked_sub(1)
                .is_some_and(|previous| guarded_before.contains(&chars[previous]))
        {
            output.push(chars[index]);
            index += 1;
            continue;
        }
        let body_start = index + 1;
        let mut cursor = body_start;
        while cursor < chars.len() && chars[cursor] != marker && chars[cursor] != '\n' {
            cursor += 1;
        }
        if cursor >= chars.len()
            || chars[cursor] != marker
            || cursor == body_start
            || chars[body_start].is_whitespace()
            || chars[cursor - 1].is_whitespace()
            || protected[cursor]
        {
            output.push(chars[index]);
            index += 1;
            continue;
        }
        if chars
            .get(cursor + 1)
            .is_some_and(|next| guarded_after.contains(next))
        {
            output.push(chars[index]);
            index += 1;
            continue;
        }
        output.push_str(replacement);
        output.extend(&chars[body_start..cursor]);
        output.push_str(replacement);
        index = cursor + 1;
    }
    output
}

/// Mask code and angle tokens before identifying emphasis, preserving character positions.
fn protected_characters(chars: &[char]) -> Vec<bool> {
    let mut protected = vec![false; chars.len()];
    let mut index = 0;
    while index < chars.len() {
        let delimiter = match chars[index] {
            '`' => '`',
            '<' => '>',
            _ => {
                index += 1;
                continue;
            }
        };
        let mut end = index + 1;
        while end < chars.len()
            && chars[end] != delimiter
            && !matches!(chars[end], '\n' | '\r')
            && !(delimiter == '>' && chars[end] == '<')
        {
            end += 1;
        }
        if end < chars.len() && chars[end] == delimiter {
            protected[index..=end].fill(true);
            index = end + 1;
        } else {
            index = end;
        }
    }
    protected
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts_special_mentions_without_leaking_control_tokens() {
        assert_eq!(
            slack_mrkdwn_to_markdown(
                "<!here|here> <!channel> <!everyone|everyone> <!subteam^S123|@ops> <!subteam^S456>"
            ),
            "@here @channel @everyone @ops @S456"
        );
    }

    #[test]
    fn preserves_literal_emphasis_and_converts_contact_links() {
        assert_eq!(
            slack_mrkdwn_to_markdown("2 * 3 * 4 and *bold* and ~gone~"),
            "2 * 3 * 4 and **bold** and ~~gone~~"
        );
        assert_eq!(
            slack_mrkdwn_to_markdown("<mailto:alice@example.com|Alice> <tel:+15551234>"),
            "[Alice](mailto:alice@example.com) [+15551234](tel:+15551234)"
        );
        assert_eq!(
            slack_mrkdwn_to_markdown("`*literal* <!here>`"),
            "`*literal* <!here>`"
        );
    }

    #[test]
    fn format_slack_link_escapes_labels_and_rejects_control_urls() {
        assert_eq!(
            format_slack_link("https://x.dev", "docs").unwrap(),
            "<https://x.dev|docs>"
        );
        assert_eq!(
            format_slack_link("https://x.dev?a=1&b=2", "a < b").unwrap(),
            "<https://x.dev?a=1&b=2|a &lt; b>"
        );
        assert_eq!(
            format_slack_link("https://x.dev", "").unwrap(),
            "<https://x.dev>"
        );
        assert!(format_slack_link("https://x.dev/a|b", "bad").is_err());
    }
}
