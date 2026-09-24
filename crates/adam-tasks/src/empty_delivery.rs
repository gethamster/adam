//! `shared/empty-delivery.ts`.

pub const EMPTY_DELIVERY_SENTINEL: &str = "<eve-empty-delivery/>";
const HTML_ESCAPED_EMPTY_DELIVERY_SENTINEL: &str = "&lt;eve-empty-delivery/&gt;";

pub const CONDITIONAL_DELIVERY_INSTRUCTION: &str = "Conditional delivery\nOnly when the current task explicitly makes delivery conditional and there is nothing new to report, reply with exactly <eve-empty-delivery/> and no other text. This includes results already delivered or incorporated into an earlier response; do not send an acknowledgement of that redundancy. Do not use this marker for ordinary conversations, after input or approval responses, or to omit commentary from a response that still needs delivery. Never return an empty response; use the marker to intentionally deliver nothing.";

pub fn has_empty_delivery_sentinel(text: Option<&str>) -> bool {
    let trimmed = text.map(str::trim);
    trimmed == Some(EMPTY_DELIVERY_SENTINEL)
        || trimmed == Some(HTML_ESCAPED_EMPTY_DELIVERY_SENTINEL)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_plain_and_html_escaped_sentinels() {
        assert!(has_empty_delivery_sentinel(Some(
            "  <eve-empty-delivery/>\n"
        )));
        assert!(has_empty_delivery_sentinel(Some(
            "&lt;eve-empty-delivery/&gt;"
        )));
        assert!(!has_empty_delivery_sentinel(Some("hello")));
        assert!(!has_empty_delivery_sentinel(None));
        assert!(CONDITIONAL_DELIVERY_INSTRUCTION.contains(EMPTY_DELIVERY_SENTINEL));
    }

    // --- eve `shared/empty-delivery.test.ts` (both the plain and HTML-escaped sentinel forms,
    // mirroring eve's `describe.each`) ------------------------------------------------------

    const SENTINELS: [&str; 2] = [
        EMPTY_DELIVERY_SENTINEL,
        HTML_ESCAPED_EMPTY_DELIVERY_SENTINEL,
    ];

    /// eve: "recognizes a standalone sentinel with optional surrounding whitespace".
    #[test]
    fn recognizes_a_standalone_sentinel_with_optional_surrounding_whitespace() {
        for sentinel in SENTINELS {
            assert!(has_empty_delivery_sentinel(Some(sentinel)));
            assert!(has_empty_delivery_sentinel(Some(&format!(
                " \n{sentinel}\t "
            ))));
        }
    }

    /// eve: "preserves message content: %s".
    #[test]
    fn preserves_message_content() {
        for sentinel in SENTINELS {
            for message in [
                format!("before {sentinel}"),
                format!("{sentinel} after"),
                format!("before {sentinel} after"),
                format!("`{sentinel}`"),
                format!("```\n{sentinel}\n```"),
                format!("{sentinel}\n{sentinel}"),
            ] {
                assert!(
                    !has_empty_delivery_sentinel(Some(&message)),
                    "{message:?} must not count as an empty delivery"
                );
            }
        }
    }

    /// eve: "rejects absent, empty, and partial sentinels".
    #[test]
    fn rejects_absent_empty_and_partial_sentinels() {
        assert!(!has_empty_delivery_sentinel(Some("<eve-empty-delivery>")));
        assert!(!has_empty_delivery_sentinel(Some("")));
        assert!(!has_empty_delivery_sentinel(Some(" \n\t")));
        assert!(!has_empty_delivery_sentinel(None));
    }
}
