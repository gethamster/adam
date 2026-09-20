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
}
