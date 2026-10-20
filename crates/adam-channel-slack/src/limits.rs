//! Slack API string-length guards (`public/channels/slack/limits.ts`).
//!
//! Slack rejects payloads where a string exceeds its surface-specific limit (typing indicator,
//! Block Kit `plain_text` fields, modal titles, ...). Anything that overruns surfaces as a
//! `chat.postMessage` / `assistant.threads.setStatus` / `views.open` HTTP error, so these helpers
//! cap strings before they cross the wire and a single long tool name or option label cannot fail
//! the whole event handler.
//!
//! Lengths are counted in UTF-16 code units, matching JavaScript's `String.prototype.length`,
//! which is the unit Slack's own limits are expressed in.

use std::sync::LazyLock;

use regex::Regex;

/// Typing indicator (`assistant.threads.setStatus`) caps at roughly 100 characters; eve uses 50
/// to match the pre-existing UX.
pub const SLACK_TYPING_STATUS_MAX_LENGTH: usize = 50;

/// Block Kit `plain_text` fields used in `static_select` / `radio_buttons` options and button
/// labels are capped at 75 characters by Slack.
pub const SLACK_BLOCK_KIT_PLAIN_TEXT_MAX_LENGTH: usize = 75;

/// Block Kit `section` blocks cap `text.text` at 3000 chars. Anything longer fails the whole post
/// with `invalid_blocks`.
pub const SLACK_SECTION_TEXT_MAX_LENGTH: usize = 3000;

/// Block Kit `card` blocks cap `body.text` at 200 chars.
pub const SLACK_CARD_BODY_TEXT_MAX_LENGTH: usize = 200;

/// Block Kit `card` blocks cap `subtext.text` at 200 chars.
pub const SLACK_CARD_SUBTEXT_MAX_LENGTH: usize = 200;

/// Top-level `text` field on `chat.postMessage` is capped at 40000 chars.
pub const SLACK_MESSAGE_TEXT_MAX_LENGTH: usize = 40000;

/// Slack's native `markdown_text` field on `chat.postMessage` is capped at 12000 characters.
/// Default agent replies use this field so headings, tables, and other Markdown render natively.
pub const SLACK_MARKDOWN_TEXT_MAX_LENGTH: usize = 12000;

/// `chat.postMessage` rejects payloads with more than 50 blocks (`invalid_blocks`).
pub const SLACK_MAX_BLOCKS_PER_MESSAGE: usize = 50;

/// `views.open` modal title is capped at 24 characters.
pub const SLACK_MODAL_TITLE_MAX_LENGTH: usize = 24;

/// `String.prototype.length`: the number of UTF-16 code units in `value`.
pub fn js_length(value: &str) -> usize {
    value.chars().map(char::len_utf16).sum()
}

/// `value.slice(0, length)` in UTF-16 code units, rounded down so a surrogate pair is never split.
fn js_slice(value: &str, length: usize) -> &str {
    let mut units = 0usize;
    for (index, ch) in value.char_indices() {
        let next = units + ch.len_utf16();
        if next > length {
            return &value[..index];
        }
        units = next;
    }
    value
}

/// Normalizes a typing status: strips lightweight Markdown that Slack assistant-thread status
/// does not render, trims, collapses runs of whitespace into a single space, then truncates to
/// [`SLACK_TYPING_STATUS_MAX_LENGTH`] with a trailing ellipsis when needed.
pub fn truncate_typing_status(status: &str) -> String {
    static WHITESPACE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\s+").unwrap());
    let stripped = strip_typing_status_markdown(status);
    let normalized = WHITESPACE.replace_all(stripped.trim(), " ").into_owned();
    truncate_with_ellipsis(&normalized, SLACK_TYPING_STATUS_MAX_LENGTH)
}

/// Caps a Block Kit `plain_text` label/description at the Slack limit with a trailing ellipsis.
pub fn truncate_plain_text(value: &str) -> String {
    truncate_with_ellipsis(value, SLACK_BLOCK_KIT_PLAIN_TEXT_MAX_LENGTH)
}

/// [`truncate_plain_text`] for optional values (option descriptions are optional).
pub fn truncate_plain_text_opt(value: Option<&str>) -> Option<String> {
    value.map(truncate_plain_text)
}

/// Caps a section block's `text.text` at the Slack limit with a trailing ellipsis.
pub fn truncate_section_text(value: &str) -> String {
    truncate_with_ellipsis(value, SLACK_SECTION_TEXT_MAX_LENGTH)
}

/// Caps a card block's `body.text` at the Slack limit with a trailing ellipsis.
pub fn truncate_card_body_text(value: &str) -> String {
    truncate_with_ellipsis(value, SLACK_CARD_BODY_TEXT_MAX_LENGTH)
}

/// Caps a card block's `subtext.text` at the Slack limit with a trailing ellipsis.
pub fn truncate_card_subtext(value: &str) -> String {
    truncate_with_ellipsis(value, SLACK_CARD_SUBTEXT_MAX_LENGTH)
}

/// Caps a `chat.postMessage` `text` field at the Slack limit with a trailing ellipsis.
pub fn truncate_message_text(value: &str) -> String {
    truncate_with_ellipsis(value, SLACK_MESSAGE_TEXT_MAX_LENGTH)
}

/// Caps a modal title at the Slack limit with a trailing ellipsis.
pub fn truncate_modal_title(value: &str) -> String {
    truncate_with_ellipsis(value, SLACK_MODAL_TITLE_MAX_LENGTH)
}

/// `truncateWithEllipsis`: returns `value` unchanged when it fits, else the first
/// `max_length - 3` code units with trailing whitespace trimmed and `...` appended.
///
/// eve's private helper is signed `(value, maxLength)` with no lower clamp; the
/// `interaction-cards.ts` copy additionally returns `""` for a non-positive budget. That variant
/// lives in [`truncate_with_ellipsis_clamped`].
pub fn truncate_with_ellipsis(value: &str, max_length: usize) -> String {
    if js_length(value) <= max_length {
        return value.to_string();
    }
    let slice_length = max_length.saturating_sub(3);
    format!("{}...", js_slice(value, slice_length).trim_end())
}

/// [`truncate_with_ellipsis`] with `interaction-cards.ts`'s extra guard: a budget of zero or less
/// yields an empty string rather than a bare `...`.
pub fn truncate_with_ellipsis_clamped(value: &str, max_length: isize) -> String {
    if max_length <= 0 {
        return String::new();
    }
    truncate_with_ellipsis(value, max_length as usize)
}

/// Adapter card limits use one ellipsis and never split a UTF-16 surrogate pair
/// (`vercel/chat#1040`), preserving existing Eve-specific truncation helpers above.
pub fn truncate_adapter_text(value: &str, max_length: usize) -> String {
    if max_length == 0 {
        return String::new();
    }
    if js_length(value) <= max_length {
        return value.into();
    }
    format!("{}…", js_slice(value, max_length - 1))
}

/// Keeps mention/link/entity tokens intact and closes an open code fence when the budget
/// permits. URLs in link buttons are never passed to this text-only truncator.
pub fn truncate_adapter_mrkdwn(value: &str, max_length: usize) -> String {
    if js_length(value) <= max_length || max_length == 0 {
        return truncate_adapter_text(value, max_length);
    }
    let prefix = |budget: usize| {
        static PARTIAL_ENTITY: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r"&[A-Za-z0-9#]*$").unwrap());
        let cut = js_slice(value, budget.saturating_sub(1));
        let cut = PARTIAL_ENTITY.replace(cut, "");
        let end = cut
            .rfind('<')
            .filter(|start| !cut[*start..].contains('>'))
            .unwrap_or(cut.len());
        cut[..end].to_string()
    };
    let kept = prefix(max_length);
    if kept.matches("```").count() % 2 == 0 || max_length <= 5 {
        return format!("{kept}…");
    }
    let shorter = prefix(max_length - 4);
    if shorter.matches("```").count() % 2 == 1 {
        format!("{shorter}…\n```")
    } else {
        format!("{shorter}…")
    }
}

#[cfg(test)]
mod upstream_card_limit_tests {
    use super::*;

    #[test]
    fn adapter_text_limits_do_not_split_emoji_or_overrun_small_budgets() {
        assert_eq!(truncate_adapter_text("😀😀", 3), "😀…");
        assert_eq!(truncate_adapter_text("long", 1), "…");
        assert_eq!(truncate_adapter_text("long", 0), "");
    }

    #[test]
    fn adapter_mrkdwn_cuts_back_over_tokens_and_closes_code_fences() {
        assert_eq!(truncate_adapter_mrkdwn("abc <@SOMEONE>", 8), "abc …");
        assert_eq!(truncate_adapter_mrkdwn("abc &amp;rest", 7), "abc …");
        let truncated = truncate_adapter_mrkdwn("```\nhello world long\n```", 16);
        assert!(truncated.ends_with("\n```"), "{truncated}");
        assert!(js_length(&truncated) <= 16);
    }
}

fn strip_typing_status_markdown(status: &str) -> String {
    static LINK: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\[([^\]]+)\]\([^)]+\)").unwrap());
    static CODE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"`([^`]+)`").unwrap());
    static STRIKE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"~~([^~]+)~~").unwrap());

    let output = LINK.replace_all(status, "$1").into_owned();
    let output = CODE.replace_all(&output, "$1").into_owned();
    let output = STRIKE.replace_all(&output, "$1").into_owned();
    let output = strip_paired_emphasis(&output, &["**", "__"]);
    let output = strip_paired_emphasis(&output, &["*"]);
    strip_paired_emphasis(&output, &["_"])
}

/// Removes `**bold**` / `__bold__` / `*italic*` / `_italic_` runs whose delimiters sit on a
/// word boundary, matching eve's `(^|[^\p{L}\p{N}])` guards. Written by hand because Rust's
/// `regex` crate has no backreferences (eve's pattern closes the run with `\2`).
fn strip_paired_emphasis(input: &str, delimiters: &[&str]) -> String {
    let chars: Vec<char> = input.chars().collect();
    let mut output = String::with_capacity(input.len());
    let mut index = 0usize;
    'outer: while index < chars.len() {
        for delimiter in delimiters {
            let delimiter_chars: Vec<char> = delimiter.chars().collect();
            let width = delimiter_chars.len();
            if !starts_with_at(&chars, index, &delimiter_chars) {
                continue;
            }
            // The character before the opening delimiter must not be alphanumeric. Single-marker
            // runs additionally reject a preceding marker of the same family.
            let before = index.checked_sub(1).map(|i| chars[i]);
            if !boundary_before(before, delimiters, width) {
                continue;
            }
            let body_start = index + width;
            let mut cursor = body_start;
            while cursor < chars.len() {
                if starts_with_at(&chars, cursor, &delimiter_chars) {
                    break;
                }
                if chars[cursor] == '*' || chars[cursor] == '_' {
                    // eve's `[^*_]+` body class: any stray marker ends the candidate run.
                    cursor = chars.len();
                    break;
                }
                cursor += 1;
            }
            if cursor >= chars.len() || cursor == body_start {
                continue;
            }
            let after = chars.get(cursor + width).copied();
            if !boundary_after(after, delimiters, width) {
                continue;
            }
            output.extend(&chars[body_start..cursor]);
            index = cursor + width;
            continue 'outer;
        }
        output.push(chars[index]);
        index += 1;
    }
    output
}

fn starts_with_at(chars: &[char], index: usize, needle: &[char]) -> bool {
    chars.len() >= index + needle.len() && chars[index..index + needle.len()] == *needle
}

fn boundary_before(before: Option<char>, delimiters: &[&str], width: usize) -> bool {
    match before {
        None => true,
        Some(ch) if ch.is_alphanumeric() => false,
        Some(ch) if width == 1 => !delimiters.iter().any(|d| d.starts_with(ch)),
        Some(_) => true,
    }
}

fn boundary_after(after: Option<char>, delimiters: &[&str], width: usize) -> bool {
    match after {
        None => true,
        Some(ch) if ch.is_alphanumeric() => false,
        Some(ch) if width == 1 => !delimiters.iter().any(|d| d.starts_with(ch)),
        Some(_) => true,
    }
}

// -------------------------------------------------------------------------------------------
// Transliteration of eve's `limits.test.ts`.
// -------------------------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    // ---- describe("truncateTypingStatus") ----

    #[test]
    fn returns_short_strings_unchanged() {
        assert_eq!(truncate_typing_status("Working..."), "Working...");
    }

    #[test]
    fn collapses_runs_of_whitespace_and_trims_surrounding_space() {
        assert_eq!(
            truncate_typing_status("   Running   foo,   bar  "),
            "Running foo, bar"
        );
    }

    #[test]
    fn strips_markdown_formatting_that_assistant_status_renders_literally() {
        assert_eq!(
            truncate_typing_status("**Considering turbo tasks**"),
            "Considering turbo tasks"
        );
        assert_eq!(
            truncate_typing_status("Running `turbo` for [eve](https://github.com/vercel/eve)"),
            "Running turbo for eve"
        );
    }

    #[test]
    fn preserves_underscores_within_tool_names() {
        assert_eq!(
            truncate_typing_status("kernel_browser_manage_browsers"),
            "kernel_browser_manage_browsers"
        );
        assert_eq!(
            truncate_typing_status("kernel__browser__manage_browsers"),
            "kernel__browser__manage_browsers"
        );
        assert_eq!(
            truncate_typing_status("Running kernel_browser_manage_browsers now"),
            "Running kernel_browser_manage_browsers now"
        );
    }

    #[test]
    fn caps_at_the_typing_status_limit_with_a_trailing_ellipsis() {
        let long = "a".repeat(SLACK_TYPING_STATUS_MAX_LENGTH + 20);
        let result = truncate_typing_status(&long);
        assert!(js_length(&result) <= SLACK_TYPING_STATUS_MAX_LENGTH);
        assert!(result.ends_with("..."));
    }

    #[test]
    fn does_not_append_ellipsis_when_the_input_is_exactly_at_the_limit() {
        let exact = "a".repeat(SLACK_TYPING_STATUS_MAX_LENGTH);
        assert_eq!(truncate_typing_status(&exact), exact);
    }

    #[test]
    fn trims_trailing_whitespace_before_appending_the_ellipsis() {
        let padded = format!(
            "{}     trailing",
            "a".repeat(SLACK_TYPING_STATUS_MAX_LENGTH - 5)
        );
        let result = truncate_typing_status(&padded);
        assert!(!result.ends_with(" ..."));
        assert!(result.ends_with("..."));
    }

    // ---- describe("truncatePlainText") ----

    #[test]
    fn plain_text_returns_short_strings_unchanged() {
        assert_eq!(truncate_plain_text("Approve"), "Approve");
    }

    #[test]
    fn plain_text_caps_long_strings_at_the_block_kit_plain_text_limit() {
        let long = "x".repeat(SLACK_BLOCK_KIT_PLAIN_TEXT_MAX_LENGTH + 50);
        let result = truncate_plain_text(&long);
        assert!(js_length(&result) <= SLACK_BLOCK_KIT_PLAIN_TEXT_MAX_LENGTH);
        assert!(result.ends_with("..."));
    }

    #[test]
    fn plain_text_passes_none_through_unchanged_for_optional_descriptions() {
        assert_eq!(truncate_plain_text_opt(None), None);
    }

    // ---- describe("truncateModalTitle") ----

    #[test]
    fn modal_title_returns_short_strings_unchanged() {
        assert_eq!(truncate_modal_title("Your answer"), "Your answer");
    }

    #[test]
    fn modal_title_caps_at_the_modal_title_limit_with_a_trailing_ellipsis() {
        let long = "y".repeat(SLACK_MODAL_TITLE_MAX_LENGTH + 10);
        let result = truncate_modal_title(&long);
        assert!(js_length(&result) <= SLACK_MODAL_TITLE_MAX_LENGTH);
        assert!(result.ends_with("..."));
    }

    // ---- describe("truncateSectionText") ----

    #[test]
    fn section_text_returns_short_strings_unchanged() {
        assert_eq!(truncate_section_text("Approve deploy?"), "Approve deploy?");
    }

    #[test]
    fn section_text_caps_long_strings_at_the_section_text_limit_with_a_trailing_ellipsis() {
        let long = "p".repeat(SLACK_SECTION_TEXT_MAX_LENGTH + 500);
        let result = truncate_section_text(&long);
        assert!(js_length(&result) <= SLACK_SECTION_TEXT_MAX_LENGTH);
        assert!(result.ends_with("..."));
    }

    #[test]
    fn section_text_does_not_append_ellipsis_when_the_input_is_exactly_at_the_limit() {
        let exact = "p".repeat(SLACK_SECTION_TEXT_MAX_LENGTH);
        assert_eq!(truncate_section_text(&exact), exact);
    }

    // ---- describe("truncateCardBodyText") ----

    #[test]
    fn card_body_text_returns_short_strings_unchanged() {
        assert_eq!(
            truncate_card_body_text("Approve deploy?"),
            "Approve deploy?"
        );
    }

    #[test]
    fn card_body_text_caps_long_strings_at_the_card_body_limit_with_a_trailing_ellipsis() {
        let long = "c".repeat(SLACK_CARD_BODY_TEXT_MAX_LENGTH + 50);
        let result = truncate_card_body_text(&long);
        assert!(js_length(&result) <= SLACK_CARD_BODY_TEXT_MAX_LENGTH);
        assert!(result.ends_with("..."));
    }

    // ---- describe("truncateCardSubtext") ----

    #[test]
    fn card_subtext_returns_short_strings_unchanged() {
        assert_eq!(
            truncate_card_subtext(":white_check_mark: *Allow*"),
            ":white_check_mark: *Allow*"
        );
    }

    #[test]
    fn card_subtext_caps_long_strings_at_the_card_subtext_limit_with_a_trailing_ellipsis() {
        let long = "s".repeat(SLACK_CARD_SUBTEXT_MAX_LENGTH + 50);
        let result = truncate_card_subtext(&long);
        assert!(js_length(&result) <= SLACK_CARD_SUBTEXT_MAX_LENGTH);
        assert!(result.ends_with("..."));
    }

    // ---- describe("truncateMessageText") ----

    #[test]
    fn message_text_returns_short_strings_unchanged() {
        assert_eq!(truncate_message_text("Pick one"), "Pick one");
    }

    #[test]
    fn message_text_caps_long_strings_at_the_message_text_limit_with_a_trailing_ellipsis() {
        let long = "m".repeat(SLACK_MESSAGE_TEXT_MAX_LENGTH + 1000);
        let result = truncate_message_text(&long);
        assert!(js_length(&result) <= SLACK_MESSAGE_TEXT_MAX_LENGTH);
        assert!(result.ends_with("..."));
    }

    // ---- extra coverage for the clamped variant used by interaction-cards.ts ----

    #[test]
    fn clamped_variant_returns_empty_string_for_a_non_positive_budget() {
        assert_eq!(truncate_with_ellipsis_clamped("hello", 0), "");
        assert_eq!(truncate_with_ellipsis_clamped("hello", -5), "");
    }
}
