//! Byte-bounded telemetry text (`tracing/telemetry-budget.ts`).
//!
//! Ported here rather than left to `adam-tracing` because [`crate::principal_summary`] needs
//! [`bounded_principal_id`] directly, and `adam-instrumentation` must not depend on
//! `adam-tracing` (the dependency runs the other way: `adam-tracing` depends on this crate). See
//! the crate's module docs.

pub const TELEMETRY_PRINCIPAL_ID_BYTES: usize = 1024;
const MARKER: &str = "... [truncated]";

/// A principal id is telemetry text only when it fits the budget outright: eve never truncates an
/// identity, only conversational content.
pub fn bounded_principal_id(value: Option<&str>) -> Option<String> {
    let value = value?;
    if !value.is_empty()
        && value.len() <= TELEMETRY_PRINCIPAL_ID_BYTES
        && telemetry_byte_length(value) <= TELEMETRY_PRINCIPAL_ID_BYTES
    {
        Some(value.to_string())
    } else {
        None
    }
}

pub fn telemetry_byte_length(text: &str) -> usize {
    text.len()
}

/// Truncates `text` to at most `max_bytes` UTF-8 bytes, appending a truncation marker when it
/// does not fit whole. Never splits a UTF-8 code point.
pub fn truncate_telemetry_text(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_string();
    }
    let marker_len = MARKER.len().min(max_bytes);
    let marker = &MARKER[..marker_len];
    let mut end = max_bytes.saturating_sub(marker_len);
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{}", &text[..end], marker)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_principal_id_rejects_empty_and_oversized() {
        assert_eq!(bounded_principal_id(None), None);
        assert_eq!(bounded_principal_id(Some("")), None);
        assert_eq!(
            bounded_principal_id(Some("user-1")),
            Some("user-1".to_string())
        );
        let oversized = "x".repeat(TELEMETRY_PRINCIPAL_ID_BYTES + 1);
        assert_eq!(bounded_principal_id(Some(&oversized)), None);
    }

    #[test]
    fn truncate_telemetry_text_keeps_short_text_verbatim() {
        assert_eq!(truncate_telemetry_text("hello", 100), "hello");
    }

    #[test]
    fn truncate_telemetry_text_appends_marker_when_too_long() {
        let text = "a".repeat(20);
        let truncated = truncate_telemetry_text(&text, 10);
        assert_eq!(truncated.len(), 10);
        assert!(
            truncated.ends_with(MARKER)
                || truncated.ends_with(&MARKER[..(10usize.min(MARKER.len()))])
        );
    }

    #[test]
    fn truncate_telemetry_text_never_splits_a_code_point() {
        let text = "é".repeat(10); // each 'é' is 2 bytes in UTF-8
        let truncated = truncate_telemetry_text(&text, 5);
        assert!(String::from_utf8(truncated.into_bytes()).is_ok());
    }
}
