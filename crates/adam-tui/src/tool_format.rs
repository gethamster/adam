//! Port of eve's `cli/dev/tui/tool-format.ts`.
//!
//! Formats tool-call inputs and outputs for the terminal UI.
//!
//! Two registers: a *compact* one-line summary used while streaming and once a call resolves
//! (`get_weather  city="San Francisco" → 73°F`), and a *full* pretty-printed value used when the
//! user opts into `--tools full`. Both are plain strings — color is applied by the block
//! renderer.
//!
//! eve's `unknown` inputs/outputs arrive here as `serde_json::Value` (`adam_protocol::json::JsonValue`).
//! The top-level entry points take `Option<&JsonValue>` so eve's `input === undefined` check has
//! a real `None` to match; a present `JsonValue::Null` (JSON's only "no value" literal) is folded
//! into the same branch, since both produce the same `""` output in eve. Nested object/array
//! entries are always-present `JsonValue`s (a JSON object property can't be "present but
//! undefined" the way a JS one can), so eve's `formatInlineValue`'s `value === undefined` branch
//! is unreachable there and is omitted; its `value === null` branch is kept.

use adam_protocol::json::JsonValue;

use crate::terminal_text::strip_terminal_controls;

const ELLIPSIS: &str = "…";

/// eve's default `maxLength` for [`summarize_tool_args`] and [`summarize_tool_result`]
/// (`maxLength = 80`).
pub const DEFAULT_MAX_LENGTH: usize = 80;

/// Summarizes a tool's input as a compact, single-line `key=value` list. eve's
/// `summarizeToolArgs`. Shallow object fields are shown inline; nested values collapse to a type
/// hint (`{…}`, `[3]`). Non-object inputs are rendered as a short literal.
#[must_use]
pub fn summarize_tool_args(input: Option<&JsonValue>, max_length: usize) -> String {
    match input {
        None | Some(JsonValue::Null) => String::new(),
        Some(other) => summarize_tool_args_present(other, max_length),
    }
}

fn summarize_tool_args_present(input: &JsonValue, max_length: usize) -> String {
    match input {
        JsonValue::Null => String::new(),
        JsonValue::Array(items) => truncate(&format!("[{}]", items.len()), max_length),
        JsonValue::Object(map) => {
            if map.is_empty() {
                return String::new();
            }
            let parts: Vec<String> = map
                .iter()
                .map(|(key, value)| {
                    format!(
                        "{}={}",
                        strip_terminal_controls(key),
                        format_inline_value(value)
                    )
                })
                .collect();
            truncate(&parts.join("  "), max_length)
        }
        other => truncate(&format_scalar(other), max_length),
    }
}

/// Summarizes a tool's output as a compact, single-line result. eve's `summarizeToolResult`.
/// Scalars render directly; strings collapse to their first non-empty line; arrays and objects
/// collapse to a count / key hint.
#[must_use]
pub fn summarize_tool_result(output: Option<&JsonValue>, max_length: usize) -> String {
    match output {
        None | Some(JsonValue::Null) => String::new(),
        Some(other) => summarize_tool_result_present(other, max_length),
    }
}

fn summarize_tool_result_present(output: &JsonValue, max_length: usize) -> String {
    match output {
        JsonValue::Null => String::new(),
        JsonValue::String(text) => {
            let first_line = text
                .split('\n')
                .find(|line| !line.trim().is_empty())
                .unwrap_or("");
            truncate(first_line.trim(), max_length)
        }
        JsonValue::Array(items) => {
            let noun = if items.len() == 1 { "item" } else { "items" };
            truncate(&format!("{} {noun}", items.len()), max_length)
        }
        JsonValue::Object(map) => {
            // Prefer a human-meaningful scalar field if one is present.
            for key in ["result", "text", "message", "summary", "value", "output"] {
                if let Some(value) = map.get(key)
                    && !matches!(
                        value,
                        JsonValue::Null | JsonValue::Object(_) | JsonValue::Array(_)
                    )
                {
                    return truncate(&format_scalar(value), max_length);
                }
            }

            if map.is_empty() {
                return "{}".to_string();
            }

            let keys: Vec<&String> = map.keys().collect();
            let inline = keys
                .iter()
                .take(3)
                .map(|key| {
                    format!(
                        "{key}={}",
                        format_inline_value(map.get(key.as_str()).expect("key came from map"))
                    )
                })
                .collect::<Vec<_>>()
                .join("  ");
            let text = if keys.len() > 3 {
                format!("{inline}  {ELLIPSIS}")
            } else {
                inline
            };
            truncate(&text, max_length)
        }
        other => truncate(&format_scalar(other), max_length),
    }
}

/// Pretty-prints a value across multiple lines for the expanded `--tools full` view. eve's
/// `formatValuePretty`. Strings render directly; everything else is JSON with 2-space
/// indentation.
#[must_use]
pub fn format_value_pretty(value: &JsonValue) -> String {
    match value {
        JsonValue::String(text) => strip_terminal_controls(text),
        other => {
            let pretty = serde_json::to_string_pretty(other).unwrap_or_else(|_| other.to_string());
            strip_terminal_controls(&pretty)
        }
    }
}

/// eve's inline `formatInlineValue`: a shallow object/array entry's value, reduced to a short
/// literal.
fn format_inline_value(value: &JsonValue) -> String {
    match value {
        JsonValue::Null => "null".to_string(),
        JsonValue::String(text) => format!("\"{}\"", truncate(text, 32)),
        JsonValue::Array(items) => format!("[{}]", items.len()),
        JsonValue::Object(_) => format!("{{{ELLIPSIS}}}"),
        other => format_scalar(other),
    }
}

/// eve's inline `formatScalar`: a non-string, non-container value rendered as JS `String(value)`
/// would, with terminal controls stripped.
fn format_scalar(value: &JsonValue) -> String {
    match value {
        JsonValue::String(text) => strip_terminal_controls(text),
        JsonValue::Bool(flag) => flag.to_string(),
        JsonValue::Number(number) => number.to_string(),
        JsonValue::Null => "null".to_string(),
        // Unreachable from the module's own call sites (arrays/objects are always handled
        // before reaching `format_scalar`), kept as a safe fallback rather than a panic.
        other => strip_terminal_controls(&other.to_string()),
    }
}

/// Truncates `text` to at most `max_length` visible characters, appending an ellipsis. eve's
/// `truncate`. Operates on plain text (no ANSI) by contract; length is measured in Unicode
/// scalar values, matching eve's UTF-16 `.length` closely enough for the plain strings this
/// module handles.
#[must_use]
pub fn truncate(text: &str, max_length: usize) -> String {
    let collapsed = collapse_whitespace(&strip_terminal_controls(text));
    if collapsed.chars().count() <= max_length {
        return collapsed;
    }
    let take = max_length.saturating_sub(1);
    let head: String = collapsed.chars().take(take).collect();
    format!("{}{ELLIPSIS}", head.trim_end())
}

/// eve's `text.replace(/\s+/g, " ").trim()`.
fn collapse_whitespace(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn summarize_tool_args_renders_shallow_objects_as_key_value() {
        let input = json!({ "city": "SF", "units": "metric" });
        assert_eq!(
            summarize_tool_args(Some(&input), DEFAULT_MAX_LENGTH),
            "city=\"SF\" units=\"metric\""
        );
    }

    #[test]
    fn summarize_tool_args_collapses_nested_values_to_type_hints() {
        let input = json!({ "filters": { "a": 1 }, "ids": [1, 2, 3] });
        assert_eq!(
            summarize_tool_args(Some(&input), DEFAULT_MAX_LENGTH),
            "filters={…} ids=[3]"
        );
    }

    #[test]
    fn summarize_tool_args_returns_empty_string_for_empty_input() {
        assert_eq!(
            summarize_tool_args(Some(&json!({})), DEFAULT_MAX_LENGTH),
            ""
        );
        assert_eq!(summarize_tool_args(None, DEFAULT_MAX_LENGTH), "");
    }

    #[test]
    fn summarize_tool_args_strips_terminal_controls_from_keys_and_values() {
        let input = json!({ "city\u{1b}]0;title\u{07}": "SF\u{1b}Pqpayload\u{1b}\\" });
        assert_eq!(
            summarize_tool_args(Some(&input), DEFAULT_MAX_LENGTH),
            "city]0;title=\"SFPqpayload\\\""
        );
    }

    #[test]
    fn summarize_tool_result_prefers_a_meaningful_scalar_field() {
        let output = json!({ "result": "ok", "extra": 1 });
        assert_eq!(
            summarize_tool_result(Some(&output), DEFAULT_MAX_LENGTH),
            "ok"
        );
    }

    #[test]
    fn summarize_tool_result_counts_array_results() {
        assert_eq!(
            summarize_tool_result(Some(&json!([1, 2])), DEFAULT_MAX_LENGTH),
            "2 items"
        );
    }

    #[test]
    fn summarize_tool_result_uses_the_first_non_empty_line_of_a_string() {
        let output = json!("\n  first\nsecond");
        assert_eq!(
            summarize_tool_result(Some(&output), DEFAULT_MAX_LENGTH),
            "first"
        );
    }

    #[test]
    fn summarize_tool_result_strips_terminal_controls_from_scalar_fields() {
        let output = json!({ "result": "ok\u{1b}]52;c;cGFzdGU=\u{07}" });
        assert_eq!(
            summarize_tool_result(Some(&output), DEFAULT_MAX_LENGTH),
            "ok]52;c;cGFzdGU="
        );
    }

    #[test]
    fn format_value_pretty_strips_terminal_controls_from_expanded_string_values() {
        let value = json!("ok\u{1b}Pqpayload\u{1b}\\");
        assert_eq!(format_value_pretty(&value), "okPqpayload\\");
    }

    #[test]
    fn format_value_pretty_strips_terminal_controls_from_expanded_structured_values() {
        let value = json!({ "text": "ok\u{9d}0;title\u{9c}" });
        assert_eq!(
            format_value_pretty(&value),
            "{\n  \"text\": \"ok0;title\"\n}"
        );
    }

    #[test]
    fn truncate_appends_an_ellipsis_past_the_limit() {
        assert_eq!(truncate("abcdefghij", 5), "abcd…");
    }

    #[test]
    fn truncate_collapses_whitespace() {
        assert_eq!(truncate("a   b\tc", 80), "a b c");
    }
}
