//! Markdown <-> Slack mrkdwn conversion (`public/channels/slack/mrkdwn.ts`).

use std::sync::LazyLock;

use regex::{Captures, Regex};

use crate::chat_adapter_slack::format::{
    format_slack_link, markdown_bold_to_slack_mrkdwn, slack_mrkdwn_to_markdown,
};

/// Converts markdown into Slack mrkdwn for legacy Slack text surfaces.
pub fn gfm_to_slack_mrkdwn(input: &str) -> String {
    split_code_fences(input)
        .into_iter()
        .map(|segment| match segment.kind {
            SegmentKind::Code => segment.text.to_string(),
            SegmentKind::Text => markdown_to_slack(segment.text),
        })
        .collect()
}

/// Converts inbound Slack mrkdwn into markdown while preserving code spans and fences.
pub fn slack_mrkdwn_to_gfm(input: &str) -> String {
    split_code_fences(input)
        .into_iter()
        .map(|segment| match segment.kind {
            SegmentKind::Code => segment.text.to_string(),
            SegmentKind::Text => slack_to_markdown(segment.text),
        })
        .collect()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SegmentKind {
    Text,
    Code,
}

#[derive(Clone, Copy, Debug)]
struct Segment<'a> {
    kind: SegmentKind,
    text: &'a str,
}

/// `splitCodeFences`: ``` fenced blocks and `inline spans` are passed through untouched.
fn split_code_fences(input: &str) -> Vec<Segment<'_>> {
    static FENCE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?s)```.*?```|`[^`\n]+`").unwrap());

    let mut segments = Vec::new();
    let mut last_index = 0usize;
    for matched in FENCE.find_iter(input) {
        if matched.start() > last_index {
            segments.push(Segment {
                kind: SegmentKind::Text,
                text: &input[last_index..matched.start()],
            });
        }
        segments.push(Segment {
            kind: SegmentKind::Code,
            text: matched.as_str(),
        });
        last_index = matched.end();
    }
    if last_index < input.len() {
        segments.push(Segment {
            kind: SegmentKind::Text,
            text: &input[last_index..],
        });
    }
    segments
}

fn markdown_to_slack(input: &str) -> String {
    static UNDERSCORE_BOLD: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"__([^_\n]+)__").unwrap());
    static STRIKE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"~~([^~\n]+)~~").unwrap());
    static LINK: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"\[([^\]\n]+)\]\(([^)\s]+)\)").unwrap());

    let output = markdown_bold_to_slack_mrkdwn(input);
    let output = UNDERSCORE_BOLD.replace_all(&output, "*$1*").into_owned();
    let output = STRIKE.replace_all(&output, "~$1~").into_owned();
    LINK.replace_all(&output, |caps: &Captures<'_>| {
        format_markdown_link(&caps[0], &caps[1], &caps[2])
    })
    .into_owned()
}

fn slack_to_markdown(input: &str) -> String {
    static BROADCAST: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"<!(channel|here|everyone)>").unwrap());
    slack_mrkdwn_to_markdown(&BROADCAST.replace_all(input, "@$1"))
}

/// eve catches only `TypeError` from `formatSlackLink` and leaves the Markdown link in place;
/// every other failure propagates. [`format_slack_link`]'s single error variant is that case.
fn format_markdown_link(matched: &str, label: &str, url: &str) -> String {
    format_slack_link(url, label).unwrap_or_else(|_| matched.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use pretty_assertions::assert_eq;

    // gfmToSlackMrkdwn

    #[test]
    fn converts_double_star_and_underscore_bold_to_single_star_bold() {
        assert_eq!(gfm_to_slack_mrkdwn("**a** and __b__"), "*a* and *b*");
    }

    #[test]
    fn converts_double_tilde_strike_to_single_tilde() {
        assert_eq!(gfm_to_slack_mrkdwn("~~gone~~"), "~gone~");
    }

    #[test]
    fn converts_markdown_links_to_slack_link_syntax() {
        assert_eq!(
            gfm_to_slack_mrkdwn("see [docs](https://x.dev)"),
            "see <https://x.dev|docs>"
        );
    }

    #[test]
    fn escapes_slack_control_characters_in_link_labels() {
        assert_eq!(
            gfm_to_slack_mrkdwn("see [a < b](https://x.dev?a=1&b=2)"),
            "see <https://x.dev?a=1&b=2|a &lt; b>"
        );
    }

    #[test]
    fn leaves_links_with_slack_control_characters_in_the_url_unchanged() {
        assert_eq!(
            gfm_to_slack_mrkdwn("see [bad](https://x.dev/a|b)"),
            "see [bad](https://x.dev/a|b)"
        );
    }

    #[test]
    fn leaves_fenced_code_blocks_untouched() {
        let fenced = "before\n```\n**not bold**\n```\nafter";
        assert_eq!(gfm_to_slack_mrkdwn(fenced), fenced);
    }

    #[test]
    fn leaves_inline_code_spans_untouched() {
        assert_eq!(
            gfm_to_slack_mrkdwn("call `**foo**` here"),
            "call `**foo**` here"
        );
    }

    // slackMrkdwnToGfm

    #[test]
    fn decodes_user_mentions_with_and_without_a_display_name() {
        assert_eq!(slack_mrkdwn_to_gfm("hi <@U123|alice>"), "hi @alice");
        assert_eq!(slack_mrkdwn_to_gfm("hi <@U123>"), "hi @U123");
    }

    #[test]
    fn decodes_channel_mentions() {
        assert_eq!(
            slack_mrkdwn_to_gfm("see <#C1|general> and <#C2>"),
            "see #general (C1) and #C2"
        );
    }

    #[test]
    fn decodes_broadcast_mentions() {
        assert_eq!(
            slack_mrkdwn_to_gfm("<!channel> <!here> <!everyone>"),
            "@channel @here @everyone"
        );
    }

    #[test]
    fn decodes_link_syntax_with_and_without_a_label() {
        assert_eq!(
            slack_mrkdwn_to_gfm("<https://x.dev|home>"),
            "[home](https://x.dev)"
        );
        assert_eq!(slack_mrkdwn_to_gfm("<https://x.dev>"), "https://x.dev");
    }

    #[test]
    fn upgrades_paired_bold_and_strike_to_gfm() {
        assert_eq!(slack_mrkdwn_to_gfm("a *b* c ~d~"), "a **b** c ~~d~~");
    }

    #[test]
    fn unescapes_slack_control_entities_outside_code() {
        assert_eq!(slack_mrkdwn_to_gfm("a &lt; b &amp; c"), "a < b & c");
        assert_eq!(
            slack_mrkdwn_to_gfm("call `a &lt; b` here"),
            "call `a &lt; b` here"
        );
    }

    #[test]
    fn leaves_fenced_and_inline_code_untouched() {
        assert_eq!(
            slack_mrkdwn_to_gfm("```\n*not bold*\n```"),
            "```\n*not bold*\n```"
        );
        assert_eq!(
            slack_mrkdwn_to_gfm("call `*foo*` here"),
            "call `*foo*` here"
        );
    }
}
