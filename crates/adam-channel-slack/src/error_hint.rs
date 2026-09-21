//! Small, intentionally-duplicated error-formatting helpers (`internal/logging.ts`).
//!
//! Each channel crate carries its own copy of `extractErrorId` / `formatErrorHint` /
//! `truncateForDisplay` rather than sharing one through `adam-channel`, so concurrent per-channel
//! ports never conflict on a shared file.

use adam_protocol::JsonObject;

/// Reads a non-empty `details.errorId` string (`extractErrorId`).
pub(crate) fn extract_error_id(details: Option<&JsonObject>) -> Option<String> {
    let value = details?.get("errorId")?.as_str()?;
    if value.is_empty() {
        None
    } else {
        Some(value.to_string())
    }
}

/// Builds the `" (name: message)"`-shaped hint appended to terminal-error text
/// (`formatErrorHint`). Distinct from [`crate::limits`]'s three-dot truncation: this helper trims
/// with a single ellipsis character.
pub(crate) fn format_error_hint(message: Option<&str>, details: Option<&JsonObject>) -> String {
    let name = details
        .and_then(|details| details.get("name"))
        .and_then(|value| value.as_str())
        .filter(|value| !value.is_empty());
    let truncated = message
        .filter(|value| !value.is_empty())
        .map(|value| truncate_for_display(value, 160));

    match (name, truncated) {
        (Some(name), Some(message)) => format!(" ({name}: {message})"),
        (Some(name), None) => format!(" ({name})"),
        (None, Some(message)) => format!(" ({message})"),
        (None, None) => String::new(),
    }
}

/// Truncates `value` to at most `max` characters, appending a single ellipsis character
/// (`truncateForDisplay`).
pub(crate) fn truncate_for_display(value: &str, max: usize) -> String {
    if value.chars().count() <= max {
        return value.to_string();
    }
    let head: String = value.chars().take(max.saturating_sub(1)).collect();
    format!("{}…", head.trim_end())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn extract_error_id_reads_non_empty_string() {
        assert_eq!(extract_error_id(None), None);
        let details = json!({ "errorId": "" }).as_object().cloned().unwrap();
        assert_eq!(extract_error_id(Some(&details)), None);
        let details = json!({ "errorId": "err_1" }).as_object().cloned().unwrap();
        assert_eq!(extract_error_id(Some(&details)), Some("err_1".to_string()));
    }

    #[test]
    fn format_error_hint_combines_name_and_message() {
        assert_eq!(format_error_hint(None, None), "");
        assert_eq!(format_error_hint(Some("boom"), None), " (boom)");
        let details = json!({ "name": "TimeoutError" })
            .as_object()
            .cloned()
            .unwrap();
        assert_eq!(format_error_hint(None, Some(&details)), " (TimeoutError)");
        assert_eq!(
            format_error_hint(Some("boom"), Some(&details)),
            " (TimeoutError: boom)"
        );
    }

    #[test]
    fn truncate_for_display_uses_a_single_ellipsis() {
        assert_eq!(truncate_for_display("short", 160), "short");
        let long = "x".repeat(200);
        let truncated = truncate_for_display(&long, 160);
        assert_eq!(truncated.chars().count(), 160);
        assert!(truncated.ends_with('…'));
        assert!(!truncated.ends_with("..."));
    }
}
