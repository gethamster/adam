//! Duplicated per-channel-crate porting of eve's `internal/logging.ts` `extractErrorId` /
//! `formatErrorHint` / `truncateForDisplay`.
//!
//! Intentionally not shared with other channel crates (each channel crate ports its own copy)
//! to avoid cross-agent edit conflicts on a shared file while the channel ports proceed in
//! parallel. Not part of this crate's public API.

use adam_protocol::JsonObject;

/// Reads `details.errorId` when it is a non-empty string (`extractErrorId`).
pub(crate) fn extract_error_id(details: Option<&JsonObject>) -> Option<String> {
    let value = details?.get("errorId")?.as_str()?;
    if value.is_empty() {
        None
    } else {
        Some(value.to_string())
    }
}

/// Formats an "in parentheses" hint summarizing a failed-event payload for user-visible display.
/// Returns an empty string when neither the structured error name nor message is useful
/// (`formatErrorHint`).
pub(crate) fn format_error_hint(message: Option<&str>, details: Option<&JsonObject>) -> String {
    let name = details
        .and_then(|details| details.get("name"))
        .and_then(|value| value.as_str())
        .filter(|value| !value.is_empty());
    let trimmed_message = message.map(str::trim).unwrap_or_default();

    match (name, !trimmed_message.is_empty()) {
        (Some(name), true) => format!(" ({name}: {})", truncate_for_display(trimmed_message, 160)),
        (Some(name), false) => format!(" ({name})"),
        (None, true) => format!(" ({})", truncate_for_display(trimmed_message, 160)),
        (None, false) => String::new(),
    }
}

/// `truncateForDisplay`: truncates on `char` boundaries (eve truncates on UTF-16 code units;
/// adam-observed callers only ever pass short ASCII-leaning provider error text, so `char`-count
/// truncation is the closest byte-safe equivalent).
fn truncate_for_display(value: &str, max_chars: usize) -> String {
    if value.chars().count() <= max_chars {
        return value.to_string();
    }
    let truncated: String = value.chars().take(max_chars.saturating_sub(1)).collect();
    format!("{}…", truncated.trim_end())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn details(value: serde_json::Value) -> JsonObject {
        match value {
            serde_json::Value::Object(object) => object,
            _ => panic!("expected object"),
        }
    }

    #[test]
    fn extract_error_id_reads_non_empty_string() {
        assert_eq!(extract_error_id(None), None);
        assert_eq!(
            extract_error_id(Some(&details(json!({ "errorId": "" })))),
            None
        );
        assert_eq!(
            extract_error_id(Some(&details(json!({ "errorId": "err_1" })))),
            Some("err_1".to_string())
        );
        assert_eq!(
            extract_error_id(Some(&details(json!({ "other": "x" })))),
            None
        );
    }

    #[test]
    fn format_error_hint_combines_name_and_message() {
        assert_eq!(format_error_hint(None, None), "");
        assert_eq!(
            format_error_hint(Some("  "), None),
            "",
            "whitespace-only message is treated as absent"
        );
        assert_eq!(format_error_hint(Some("boom"), None), " (boom)".to_string());
        assert_eq!(
            format_error_hint(None, Some(&details(json!({ "name": "TimeoutError" })))),
            " (TimeoutError)".to_string()
        );
        assert_eq!(
            format_error_hint(
                Some("boom"),
                Some(&details(json!({ "name": "TimeoutError" })))
            ),
            " (TimeoutError: boom)".to_string()
        );
    }

    #[test]
    fn format_error_hint_truncates_long_messages() {
        let long = "x".repeat(200);
        let hint = format_error_hint(Some(&long), None);
        // " (" + 159 chars + "…" + ")"
        assert_eq!(hint.chars().count(), 2 + 159 + 1 + 1);
        assert!(hint.ends_with("…)"));
    }
}
