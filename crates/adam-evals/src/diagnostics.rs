//! Assertion naming and diagnostic value formatting (`evals/diagnostics.ts`).

use adam_protocol::JsonValue;

const DEFAULT_VALUE_LENGTH: usize = 160;

/// Adds an optional user label without replacing the assertion's stable family name.
///
/// Returns `Err` for a blank label; eve throws.
pub fn format_assertion_name(name: &str, label: &str) -> Result<String, String> {
    let normalized = label.trim();
    if normalized.is_empty() {
        return Err("Assertion labels must be non-empty.".to_string());
    }
    Ok(format!("{name} [{normalized}]"))
}

/// Formats an assertion value for a compact human-readable diagnostic.
pub fn format_diagnostic_value(value: &JsonValue) -> String {
    format_diagnostic_value_with(value, DEFAULT_VALUE_LENGTH)
}

/// [`format_diagnostic_value`] with an explicit length bound.
pub fn format_diagnostic_value_with(value: &JsonValue, max_length: usize) -> String {
    let text = serde_json::to_string(value).unwrap_or_else(|_| value.to_string());
    truncate_diagnostic(&text, max_length)
}

/// Converts arbitrary assertion evidence into an artifact-safe JSON value.
///
/// eve has to defend against `bigint`, functions, symbols, `Error` instances and cycles in the
/// structured-clone sense; adam's evidence is already `serde_json::Value`, which has none of
/// those hazards, so this is the identity. It stays as a named seam so the call sites read the
/// same as eve's and so a future non-JSON evidence type has one place to normalize.
pub fn to_diagnostic_metadata_value(value: JsonValue) -> JsonValue {
    value
}

/// Bounds diagnostic text while leaving full structured evidence in metadata.
pub fn truncate_diagnostic(text: &str, max_length: usize) -> String {
    if text.chars().count() <= max_length {
        return text.to_string();
    }
    let head: String = text.chars().take(max_length).collect();
    format!("{head}…")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn labels_extend_the_family_name() {
        assert_eq!(
            format_assertion_name("calledTool(get_weather)", "paris").unwrap(),
            "calledTool(get_weather) [paris]"
        );
        assert_eq!(
            format_assertion_name("succeeded", "  ").unwrap_err(),
            "Assertion labels must be non-empty."
        );
    }

    #[test]
    fn formats_and_truncates_values() {
        assert_eq!(format_diagnostic_value(&json!({ "a": 1 })), r#"{"a":1}"#);
        assert_eq!(truncate_diagnostic("abcdef", 3), "abc…");
        assert_eq!(truncate_diagnostic("abc", 3), "abc");
    }
}
