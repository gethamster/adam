//! Port of eve's `cli/dev/tui/traces/trace-content.ts`.
//!
//! Formats span attribute values for the `/traces` detail panel. Payload attributes render as
//! readable structure — prompt messages as a chat-like transcript with role-prefixed blocks and
//! hanging indents, JSON as pretty-printed blocks — instead of one wrapped blob.
//!
//! Every returned line fits the given width; wrapped continuations keep a two-space hanging
//! indent so they read as part of their block.
//!
//! ## `unknown` narrows to `&str`
//!
//! eve's `formatAttributeContent(key, value: unknown, dim, width)` branches on whether the OTLP
//! attribute value is a native JS string or something else (array, object, number, boolean),
//! JSON-encoding the "something else" case. adam's [`crate::trace_store::LocalTraceSpan`]
//! (already ported, out of this module's scope) canonicalizes every attribute to `String` before
//! this module ever sees it — a native string stays raw, anything else arrives as its JSON text.
//! Given that, always attempting a JSON parse and branching on the *parsed* shape (array/object
//! vs. scalar) reproduces eve's dispatch exactly for every value that survives the canonicalizing
//! boundary as JSON text, and reproduces it for genuine text (attribute values that were never
//! JSON to begin with) by falling back to plain wrapping — which is also eve's fallback. The one
//! case this cannot distinguish — a *native* JS object attribute (single-line `shortJson`) from a
//! string attribute that happens to contain JSON object text (multi-line `prettyJson`) — is
//! already collapsed by the upstream `String` canonicalization, not by this module.

use std::collections::HashMap;

use ratatui::text::{Line, Span};
use serde_json::Value;

use crate::terminal_text::{strip_terminal_controls, visible_length, wrap_visible_line};

/// Indent applied to continuation lines within a block.
const CONTINUATION: &str = "  ";

/// One part of a `gen_ai` message's rendered content (eve's inline `MessageContentPart`).
struct MessageContentPart {
    /// The part's display text (already sanitized).
    text: String,
    /// Whether the part's text should render in the caller's dim style (e.g. `⟨reasoning⟩`).
    dim: bool,
    /// The tool name this part names or answers, when it has one.
    name: Option<String>,
}

/// Formats one attribute's value into display lines, each at most `width` columns.
///
/// A single scalar stays on one line so the panel can keep it beside its key; multi-line content
/// comes back unindented for the caller to nest under the key. `dim` styles de-emphasized parts
/// (role prefixes, the truncation notice), so callers pass their surface's dim style.
///
/// eve's `formatAttributeContent`.
#[must_use]
pub fn format_attribute_content<F>(
    key: &str,
    value: &str,
    dim: F,
    width: usize,
) -> Vec<Line<'static>>
where
    F: Fn(String) -> Span<'static>,
{
    if key == "gen_ai.input.messages"
        && let Some(transcript) = gen_ai_message_transcript(value, &dim, width)
    {
        return transcript;
    }
    format_payload_content(value, width)
}

/// Wraps text to `width`, splitting on embedded newlines so a multi-line payload keeps its
/// shape, and stripping control bytes the frame must not carry.
///
/// eve's `wrapPlainText`.
#[must_use]
pub fn wrap_plain_text(text: &str, width: usize) -> Vec<Line<'static>> {
    let sanitized = strip_terminal_controls(text);
    split_embedded_newlines(std::slice::from_ref(&sanitized))
        .into_iter()
        .flat_map(|line| wrap_plain(&line, width))
        .map(|chunk| Line::from(vec![Span::raw(chunk)]))
        .collect()
}

/// Formats a payload: JSON structure pretty-prints, anything else stays text.
///
/// eve's `formatPayloadContent`.
#[must_use]
pub fn format_payload_content(text: &str, width: usize) -> Vec<Line<'static>> {
    if let Some(parsed) = parse_json(text)
        && matches!(parsed, Value::Array(_) | Value::Object(_))
    {
        return pretty_json(&parsed, width);
    }
    wrap_plain_text(text, width)
}

fn gen_ai_message_transcript(
    raw: &str,
    dim: &dyn Fn(String) -> Span<'static>,
    width: usize,
) -> Option<Vec<Line<'static>>> {
    let parsed = parse_json(raw)?;
    let messages = parsed.as_array()?;
    if !messages.iter().all(is_gen_ai_message) {
        return None;
    }
    let mut lines = Vec::new();
    let mut tool_names: HashMap<String, String> = HashMap::new();
    for message in messages {
        // Guaranteed present by `is_gen_ai_message`.
        let role_raw = message
            .get("role")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let parts = match message.get("parts") {
            Some(value) => gen_ai_message_parts(value, &mut tool_names),
            // `message.parts` was never set: eve's `shortJson(undefined)` is the literal string
            // "undefined" (`JSON.stringify` returns `undefined`, so `??` falls to `String()`).
            None => vec![MessageContentPart {
                text: "undefined".to_string(),
                dim: false,
                name: None,
            }],
        };
        let role = if role_raw == "tool" {
            tool_role_label(&parts)
        } else {
            strip_terminal_controls(role_raw)
        };
        // The first part sits beside the role prefix; the rest hang underneath.
        for (index, part) in parts.iter().enumerate() {
            let prefix = if index == 0 {
                Line::from(vec![dim(format!("{role}:")), Span::raw(" ")])
            } else {
                Line::from(vec![Span::raw(CONTINUATION)])
            };
            let style: Option<&dyn Fn(String) -> Span<'static>> = part.dim.then_some(dim);
            lines.extend(wrap_prefixed(&prefix, &part.text, style, width));
        }
    }
    Some(lines)
}

/// Tool-role messages are about one tool; name it in the role label.
fn tool_role_label(parts: &[MessageContentPart]) -> String {
    parts
        .iter()
        .find_map(|part| part.name.clone())
        .map_or_else(|| "tool".to_string(), |name| format!("tool {name}"))
}

fn gen_ai_message_parts(
    value: &Value,
    tool_names: &mut HashMap<String, String>,
) -> Vec<MessageContentPart> {
    let Some(array) = value.as_array() else {
        return vec![MessageContentPart {
            text: short_json(value),
            dim: false,
            name: None,
        }];
    };
    let mut parts: Vec<MessageContentPart> = Vec::new();
    for part in array {
        let Some(obj) = part.as_object() else {
            parts.push(MessageContentPart {
                text: short_json(part),
                dim: false,
                name: None,
            });
            continue;
        };
        let Some(part_type) = obj.get("type").and_then(Value::as_str) else {
            parts.push(MessageContentPart {
                text: short_json(part),
                dim: false,
                name: None,
            });
            continue;
        };
        if part_type == "text" && obj.get("content").and_then(Value::as_str).is_some() {
            let content = obj["content"].as_str().unwrap_or_default();
            parts.push(MessageContentPart {
                text: strip_terminal_controls(content),
                dim: false,
                name: None,
            });
        } else if part_type == "reasoning" {
            let text = obj
                .get("content")
                .and_then(Value::as_str)
                .map(|content| strip_terminal_controls(content.trim()))
                .unwrap_or_default();
            let text = if text.is_empty() {
                "⟨reasoning⟩".to_string()
            } else {
                format!("⟨reasoning⟩ {text}")
            };
            parts.push(MessageContentPart {
                text,
                dim: true,
                name: None,
            });
        } else if part_type == "tool_call" && obj.get("name").and_then(Value::as_str).is_some() {
            let name = strip_terminal_controls(obj["name"].as_str().unwrap_or_default());
            if let Some(id) = obj.get("id").and_then(Value::as_str) {
                tool_names.insert(id.to_string(), name.clone());
            }
            let arguments = obj.get("arguments").cloned().unwrap_or(Value::Null);
            parts.push(MessageContentPart {
                text: format!("→ {name}({})", short_json(&arguments)),
                dim: false,
                name: Some(name),
            });
        } else if part_type == "tool_call_response" {
            let name = obj
                .get("id")
                .and_then(Value::as_str)
                .and_then(|id| tool_names.get(id).cloned());
            let response = obj.get("response").cloned().unwrap_or(Value::Null);
            parts.push(MessageContentPart {
                text: tool_response_text(&response),
                dim: false,
                name,
            });
        } else {
            parts.push(MessageContentPart {
                text: short_json(part),
                dim: false,
                name: None,
            });
        }
    }
    if parts.is_empty() {
        parts.push(MessageContentPart {
            text: short_json(value),
            dim: false,
            name: None,
        });
    }
    parts
}

fn tool_response_text(response: &Value) -> String {
    match response.as_str() {
        Some(text) => strip_terminal_controls(text),
        None => short_json(response),
    }
}

/// Pretty-prints a JSON value with two-space indents, wrapped to `width`.
///
/// eve's `prettyJson`.
#[must_use]
pub fn pretty_json(value: &Value, width: usize) -> Vec<Line<'static>> {
    let text = serde_json::to_string_pretty(value).unwrap_or_default();
    text.lines()
        .flat_map(|line| wrap_hanging(line, width, width))
        .map(|chunk| Line::from(vec![Span::raw(chunk)]))
        .collect()
}

/// Wraps `text` at `width` with `prefix` (already styled) on the first line and the hanging
/// continuation indent on the rest. `dim` styles content only, keeping wrap points independent
/// of styling.
///
/// eve's `wrapPrefixed`.
fn wrap_prefixed(
    prefix: &Line<'static>,
    text: &str,
    dim: Option<&dyn Fn(String) -> Span<'static>>,
    width: usize,
) -> Vec<Line<'static>> {
    let prefix_width = visible_length(
        &prefix
            .spans
            .iter()
            .map(|span| span.content.as_ref())
            .collect::<String>(),
    );
    let mut lines: Vec<Line<'static>> = Vec::new();
    let logical_lines = split_embedded_newlines(std::slice::from_ref(&text.to_string()));
    for (logical_index, logical) in logical_lines.iter().enumerate() {
        let head_width = if logical_index == 0 {
            prefix_width
        } else {
            CONTINUATION.len()
        };
        let first_width = width.saturating_sub(head_width).max(8);
        let chunks = wrap_hanging(logical, width, first_width);
        for (chunk_index, chunk) in chunks.iter().enumerate() {
            let content_span = match dim {
                Some(style) => style(chunk.clone()),
                None => Span::raw(chunk.clone()),
            };
            let mut spans: Vec<Span<'static>> = if chunk_index == 0 {
                if logical_index == 0 {
                    prefix.spans.clone()
                } else {
                    vec![Span::raw(CONTINUATION)]
                }
            } else {
                vec![Span::raw(CONTINUATION)]
            };
            spans.push(content_span);
            lines.push(Line::from(spans));
        }
    }
    lines
}

/// Word-wraps to `width` where the first line may be tighter (`firstWidth`).
///
/// eve's `wrapHanging`.
fn wrap_hanging(text: &str, width: usize, first_width: usize) -> Vec<String> {
    let chunks = wrap_plain(text, width.saturating_sub(CONTINUATION.len()).max(8));
    let first_chunk = chunks.first().cloned().unwrap_or_default();
    if visible_length(&first_chunk) <= first_width {
        return chunks;
    }
    // The first line shares its row with a prefix: re-wrap just that chunk at the tighter width
    // and fold the overflow ahead of the remaining chunks.
    let mut re_wrapped = wrap_plain(&first_chunk, first_width.max(8));
    let head = if re_wrapped.is_empty() {
        String::new()
    } else {
        re_wrapped.remove(0)
    };
    let mut result = vec![head];
    result.extend(re_wrapped);
    if chunks.len() > 1 {
        result.extend(chunks[1..].iter().cloned());
    }
    result
}

/// Word-wraps plain (unstyled) text to `width`, via [`wrap_visible_line`].
fn wrap_plain(text: &str, width: usize) -> Vec<String> {
    let line = Line::from(vec![Span::raw(text.to_string())]);
    wrap_visible_line(&line, width)
        .into_iter()
        .map(|line| {
            line.spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect::<String>()
        })
        .collect()
}

/// Payload text can carry real newlines (tool results frequently end with one). Left raw, they
/// split a composed frame row and inject phantom lines into the frame. Split them into real
/// display lines; a trailing newline's empty tail is dropped.
///
/// eve's `splitEmbeddedNewlines`.
#[must_use]
pub fn split_embedded_newlines(lines: &[String]) -> Vec<String> {
    let mut split: Vec<String> = lines.iter().flat_map(|line| split_newlines(line)).collect();
    while split.len() > 1 && split.last().is_some_and(String::is_empty) {
        split.pop();
    }
    split
}

/// Splits on `\r\n`, `\r`, or `\n` (JS's `/\r\n|\r|\n/`).
fn split_newlines(line: &str) -> Vec<String> {
    let mut result = Vec::new();
    let mut current = String::new();
    let mut chars = line.chars().peekable();
    while let Some(character) = chars.next() {
        if character == '\r' {
            if chars.peek() == Some(&'\n') {
                chars.next();
            }
            result.push(std::mem::take(&mut current));
        } else if character == '\n' {
            result.push(std::mem::take(&mut current));
        } else {
            current.push(character);
        }
    }
    result.push(current);
    result
}

fn short_json(value: &Value) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| value.to_string())
}

fn parse_json(value: &str) -> Option<Value> {
    serde_json::from_str(value).ok()
}

fn is_gen_ai_message(value: &Value) -> bool {
    value
        .as_object()
        .is_some_and(|object| object.get("role").and_then(Value::as_str).is_some())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::theme::Theme;

    const WIDTH: usize = 60;

    fn line_text(line: &Line<'_>) -> String {
        line.spans
            .iter()
            .map(|span| span.content.as_ref())
            .collect()
    }

    fn format_at(key: &str, value: &str, width: usize) -> Vec<String> {
        let theme = Theme::plain();
        format_attribute_content(key, value, |text| theme.dim(text), width)
            .iter()
            .map(line_text)
            .collect()
    }

    fn format(key: &str, value: &str) -> Vec<String> {
        format_at(key, value, WIDTH)
    }

    #[test]
    fn passes_scalars_through_on_one_line() {
        assert_eq!(format("gen_ai.request.model", "gpt-5"), vec!["gpt-5"]);
        assert_eq!(format("agent.usage.input_tokens", "1234"), vec!["1234"]);
    }

    #[test]
    fn sanitizes_non_json_attribute_values_instead_of_leaking_escapes() {
        // A canonicalized attribute that is not valid JSON text (e.g. an array's elements
        // flattened without JSON quoting) still must not leak raw control bytes into the frame.
        let raw: String = format_attribute_content(
            "agent.session.ids",
            "safe evil\x1b[2J\x1b]0;owned\x07text",
            |text| Theme::plain().dim(text),
            WIDTH,
        )
        .iter()
        .map(line_text)
        .collect::<Vec<_>>()
        .join("\n");
        assert!(!raw.contains('\x1b'));
        assert!(!raw.contains('\x07'));
        assert!(raw.contains("evil"));
        assert_eq!(format("agent.flag", "true"), vec!["true"]);
    }

    #[test]
    fn pretty_prints_json_payloads() {
        assert_eq!(
            format("gen_ai.tool.call.arguments", r#"{"city":"SF","unit":"f"}"#),
            vec!["{", "  \"city\": \"SF\",", "  \"unit\": \"f\"", "}"]
        );
    }

    #[test]
    fn renders_prompt_messages_as_role_prefixed_blocks() {
        let messages = serde_json::json!([
            { "role": "user", "parts": [{ "type": "text", "content": "test" }] },
            {
                "role": "assistant",
                "parts": [
                    { "type": "reasoning", "content": "" },
                    { "type": "text", "content": "Hi! What city?" },
                    { "type": "tool_call", "id": "call-1", "name": "get_weather", "arguments": { "city": "nyc" } },
                ],
            },
            {
                "role": "tool",
                "parts": [{ "type": "tool_call_response", "id": "call-1", "response": "sunny, 72F" }],
            },
        ])
        .to_string();
        assert_eq!(
            format("gen_ai.input.messages", &messages),
            vec![
                "user: test",
                "assistant: ⟨reasoning⟩",
                "  Hi! What city?",
                "  → get_weather({\"city\":\"nyc\"})",
                "tool get_weather: sunny, 72F",
            ]
        );
    }

    #[test]
    fn keeps_wrapped_continuations_indented_under_their_block() {
        let long_text = vec!["word"; 30].join(" ");
        let messages = serde_json::json!([
            { "role": "assistant", "parts": [{ "type": "text", "content": long_text }] },
        ])
        .to_string();
        let lines = format_at("gen_ai.input.messages", &messages, 40);
        assert!(lines[0].starts_with("assistant: "));
        for line in &lines[1..] {
            assert!(line.starts_with("  ") && !line[2..].starts_with(' '));
        }
        for line in &lines {
            assert!(visible_length(line) <= 40);
        }
        // No content word is lost in wrapping.
        let word_count = lines.join(" ").matches("word").count();
        assert_eq!(word_count, 30);
    }

    #[test]
    fn renders_structured_tool_responses() {
        let messages = serde_json::json!([
            {
                "role": "tool",
                "parts": [
                    {
                        "type": "tool_call_response",
                        "id": "call-1",
                        "response": { "city": "nyc", "temperatureF": 72 },
                    },
                ],
            },
        ])
        .to_string();
        assert_eq!(
            format("gen_ai.input.messages", &messages),
            vec![r#"tool: {"city":"nyc","temperatureF":72}"#]
        );
    }

    #[test]
    fn falls_back_to_pretty_json_for_non_message_payloads() {
        let not_messages = serde_json::json!([{ "notARole": true }]).to_string();
        assert_eq!(
            format("gen_ai.input.messages", &not_messages),
            vec!["[", "  {", "    \"notARole\": true", "  }", "]"]
        );
    }

    #[test]
    fn keeps_unparseable_strings_raw() {
        assert_eq!(
            format("gen_ai.input.messages", "not json at all"),
            vec!["not json at all"]
        );
    }

    #[test]
    fn splits_embedded_newlines_in_payload_text_into_separate_lines() {
        let messages = serde_json::json!([
            {
                "role": "tool",
                "parts": [
                    {
                        "type": "tool_call_response",
                        "id": "call-1",
                        "response": "line one.\nline two.\n",
                    },
                ],
            },
        ])
        .to_string();
        let lines = format("gen_ai.input.messages", &messages);
        assert_eq!(lines, vec!["tool: line one.", "  line two."]);
        for line in &lines {
            assert!(!line.contains('\n'));
        }
    }

    #[test]
    fn splits_newlines_in_raw_values_too() {
        assert_eq!(
            format("custom.payload", "first\nsecond\r\nthird\r"),
            vec!["first", "second", "third"]
        );
    }

    #[test]
    fn strips_terminal_escape_sequences_from_roles_content_and_tool_names() {
        let messages = serde_json::json!([
            {
                "role": "user",
                "parts": [{ "type": "text", "content": "hello\x1b[31mred\x1b[0m world" }],
            },
            {
                "role": "assistant",
                "parts": [
                    { "type": "text", "content": "safe\x1b[2Jtext" },
                    { "type": "tool_call", "id": "call-1", "name": "evil\x1b[?1000h", "arguments": {} },
                ],
            },
            {
                "role": "tool",
                "parts": [
                    {
                        "type": "tool_call_response",
                        "id": "call-1",
                        "response": "r\x1besult",
                    },
                ],
            },
        ])
        .to_string();
        let lines = format("gen_ai.input.messages", &messages);
        let joined = lines.join("\n");
        assert!(!joined.contains('\x1b'));
        assert!(joined.contains("hello"));
        assert!(joined.contains("red"));
        assert!(joined.contains("safe[2Jtext"));
    }

    #[test]
    fn split_embedded_newlines_drops_only_a_trailing_empty_tail() {
        assert_eq!(
            split_embedded_newlines(&["a\nb\n".to_string()]),
            vec!["a".to_string(), "b".to_string()]
        );
        assert_eq!(
            split_embedded_newlines(&[String::new()]),
            vec![String::new()]
        );
    }

    #[test]
    fn wrap_plain_text_strips_controls_and_wraps_to_width() {
        let lines = wrap_plain_text("hello\x1b[31m world", 5);
        for line in &lines {
            assert!(visible_length(&line_text(line)) <= 5);
        }
        let joined = lines.iter().map(line_text).collect::<Vec<_>>().join("");
        assert!(!joined.contains('\x1b'));
        assert!(joined.contains("hello"));
        assert!(joined.contains("world"));
    }
}
