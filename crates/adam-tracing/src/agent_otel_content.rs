//! Serializes model and tool payloads into span content attributes for the local trace viewer
//! (`tracing/agent-otel-content.ts`): prompt messages, the system prompt, responses, and tool
//! arguments/results. Everything is capped so a giant payload cannot bloat a span segment past
//! the reader's per-file limit, and message payloads stay valid JSON through every truncation
//! path.
//!
//! eve's `genAiInputMessagesAttribute` additionally tags a user message with its harness-owned
//! `kind` (`isUserMessageKind`, from `#harness/messages.js`) when the harness recognizes it. That
//! validator lives above this crate's dependency boundary (see the crate's module docs), so this
//! port carries a message's `kind` field through verbatim whenever the message is a `user`
//! message and the field is a string, without re-validating it against the harness's known set.

use serde_json::{Map, Value, json};

/// Content attributes are capped so a giant payload cannot bloat a span segment.
pub const CONTENT_ATTRIBUTE_LIMIT: usize = 32 * 1024;
const TRUNCATION_MARKER: &str = "… [truncated]";

/// Serializes one payload value as capped JSON.
pub fn content_attribute(value: &Value) -> Option<String> {
    if value.is_null() {
        return None;
    }
    let json = serde_json::to_string(value).ok()?;
    text_content_attribute(&json)
}

fn is_user_message_kind(value: &Value) -> Option<String> {
    value.as_str().map(str::to_string)
}

/// Serializes model messages using the OpenTelemetry GenAI message schema.
pub fn gen_ai_input_messages_attribute(messages: &Value) -> Option<String> {
    let messages = messages.as_array()?;
    let mut formatted: Vec<Map<String, Value>> = Vec::new();
    for message in messages {
        let Some(message) = message.as_object() else {
            continue;
        };
        let Some(role) = message.get("role").and_then(Value::as_str) else {
            continue;
        };
        if role == "system" {
            continue;
        }
        let parts = semantic_parts(message.get("content"));
        if parts.is_empty() {
            continue;
        }
        let kind = (role == "user")
            .then(|| message.get("kind"))
            .flatten()
            .and_then(is_user_message_kind);
        let mut entry = Map::new();
        if let Some(kind) = kind {
            entry.insert("kind".to_string(), Value::String(kind));
        }
        entry.insert("parts".to_string(), Value::Array(parts));
        entry.insert("role".to_string(), Value::String(role.to_string()));
        formatted.push(entry);
    }
    for start in 0..formatted.len() {
        if let Some(json) = semantic_json_attribute(&Value::Array(
            formatted[start..]
                .iter()
                .cloned()
                .map(Value::Object)
                .collect(),
        )) {
            return Some(json);
        }
    }
    truncate_single_semantic_message(&formatted).or_else(|| semantic_json_attribute(&json!([])))
}

/// Serializes the system prompt using the OpenTelemetry GenAI instruction schema.
pub fn gen_ai_system_instructions_attribute(instructions: &Value) -> Option<String> {
    let text = system_prompt_attribute(instructions)?;
    semantic_json_attribute(&json!([{"content": text, "type": "text"}]))
}

/// Serializes one model response using the OpenTelemetry GenAI message schema.
pub fn gen_ai_output_messages_attribute(content: &[Value], finish_reason: &str) -> Option<String> {
    let parts = semantic_parts(Some(&Value::Array(content.to_vec())));
    let finish_reason = if finish_reason == "tool-calls" {
        "tool_call"
    } else {
        finish_reason
    };
    semantic_json_attribute(&json!([{
        "finish_reason": finish_reason,
        "parts": parts,
        "role": "assistant",
    }]))
}

/// Serializes memory records using the OpenTelemetry GenAI memory-records schema.
pub fn gen_ai_memory_records_attribute(records: &[Value]) -> Option<String> {
    semantic_json_attribute(&Value::Array(records.to_vec()))
}

/// Serializes provider-executed tool results, keeping the attribute valid JSON under the cap:
/// when the full payload is too big, each entry's input and output collapse to capped text at
/// progressively smaller budgets instead of cutting the JSON mid-string.
pub fn tool_results_content_attribute(results: &[Map<String, Value>]) -> Option<String> {
    if results.is_empty() {
        return None;
    }
    if let Some(full) = stringify_content(&Value::Array(
        results.iter().cloned().map(Value::Object).collect(),
    )) && full.len() <= CONTENT_ATTRIBUTE_LIMIT
    {
        return Some(full);
    }
    let mut cap = CONTENT_ATTRIBUTE_LIMIT as i64;
    while cap >= 0 {
        let capped: Vec<Value> = results
            .iter()
            .map(|entry| Value::Object(capped_tool_result(entry, cap as usize)))
            .collect();
        if let Some(json) = stringify_content(&Value::Array(capped))
            && json.len() <= CONTENT_ATTRIBUTE_LIMIT
        {
            return Some(json);
        }
        cap = if cap >= 256 { cap / 2 } else { -1 };
    }
    None
}

fn capped_tool_result(entry: &Map<String, Value>, cap: usize) -> Map<String, Value> {
    let mut out = Map::new();
    if let Some(tool_name) = entry.get("toolName") {
        out.insert("toolName".to_string(), tool_name.clone());
    }
    for key in ["input", "output", "error"] {
        let Some(value) = entry.get(key) else {
            continue;
        };
        let text = value
            .as_str()
            .map(str::to_string)
            .unwrap_or_else(|| stringify_content(value).unwrap_or_default());
        let capped = if text.len() <= cap {
            text
        } else {
            format!(
                "{}{TRUNCATION_MARKER}",
                &text[..floor_char_boundary(&text, cap)]
            )
        };
        out.insert(key.to_string(), Value::String(capped));
    }
    out
}

/// Normalizes the model's `instructions` prompt to plain text for `ai.prompt.system`.
pub fn system_prompt_attribute(instructions: &Value) -> Option<String> {
    if let Some(text) = instructions.as_str() {
        return text_content_attribute(text);
    }
    let messages: Vec<&Value> = if let Some(array) = instructions.as_array() {
        array.iter().collect()
    } else if instructions.is_object() {
        vec![instructions]
    } else {
        return None;
    };
    let mut texts = Vec::new();
    for message in messages {
        let Some(message) = message.as_object() else {
            continue;
        };
        match message.get("content") {
            Some(Value::String(text)) => texts.push(text.clone()),
            Some(Value::Array(parts)) => {
                for part in parts {
                    if let Some(part) = part.as_object()
                        && part.get("type").and_then(Value::as_str) == Some("text")
                        && let Some(text) = part.get("text").and_then(Value::as_str)
                    {
                        texts.push(text.to_string());
                    }
                }
            }
            _ => {}
        }
    }
    let joined = texts.join("\n\n");
    let joined = joined.trim();
    if joined.is_empty() {
        None
    } else {
        text_content_attribute(joined)
    }
}

/// Caps plain text, marking the cut.
pub fn text_content_attribute(text: &str) -> Option<String> {
    if text.is_empty() {
        return None;
    }
    if text.chars().count() <= CONTENT_ATTRIBUTE_LIMIT {
        Some(text.to_string())
    } else {
        let boundary = floor_char_boundary_by_chars(text, CONTENT_ATTRIBUTE_LIMIT);
        Some(format!("{}{TRUNCATION_MARKER}", &text[..boundary]))
    }
}

fn floor_char_boundary(text: &str, index: usize) -> usize {
    let mut index = index.min(text.len());
    while index > 0 && !text.is_char_boundary(index) {
        index -= 1;
    }
    index
}

fn floor_char_boundary_by_chars(text: &str, max_chars: usize) -> usize {
    text.char_indices()
        .nth(max_chars)
        .map(|(i, _)| i)
        .unwrap_or(text.len())
}

fn stringify_content(value: &Value) -> Option<String> {
    serde_json::to_string(value).ok()
}

fn semantic_json_attribute(value: &Value) -> Option<String> {
    let json = stringify_content(value)?;
    (json.len() <= CONTENT_ATTRIBUTE_LIMIT).then_some(json)
}

fn truncate_single_semantic_message(messages: &[Map<String, Value>]) -> Option<String> {
    let message = messages.last()?;
    let role = message.get("role")?.as_str()?.to_string();
    let text = semantic_message_text(message.get("parts"));
    let mut base = Map::new();
    if let Some(kind) = message.get("kind") {
        base.insert("kind".to_string(), kind.clone());
    }
    base.insert("role".to_string(), Value::String(role));

    let mut length = text.chars().count().min(CONTENT_ATTRIBUTE_LIMIT);
    while length > 0 {
        let cut = floor_char_boundary_by_chars(&text, length);
        let mut entry = base.clone();
        entry.insert(
            "parts".to_string(),
            json!([{"content": format!("{}{TRUNCATION_MARKER}", &text[..cut]), "type": "text"}]),
        );
        if let Some(json) = semantic_json_attribute(&Value::Array(vec![Value::Object(entry)])) {
            return Some(json);
        }
        length = length.saturating_sub(256);
    }
    let mut entry = base;
    entry.insert(
        "parts".to_string(),
        json!([{"content": TRUNCATION_MARKER, "type": "text"}]),
    );
    semantic_json_attribute(&Value::Array(vec![Value::Object(entry)]))
}

fn semantic_message_text(parts: Option<&Value>) -> String {
    let Some(parts) = parts.and_then(Value::as_array) else {
        return String::new();
    };
    let mut text = String::new();
    for part in parts {
        let Some(part) = part.as_object() else {
            continue;
        };
        if part.get("type").and_then(Value::as_str) != Some("text") {
            continue;
        }
        let Some(content) = part.get("content").and_then(Value::as_str) else {
            continue;
        };
        let separator = if text.is_empty() { "" } else { "\n" };
        let remaining = (CONTENT_ATTRIBUTE_LIMIT + 1)
            .saturating_sub(text.chars().count() + separator.chars().count());
        if remaining == 0 {
            break;
        }
        let boundary = floor_char_boundary_by_chars(content, remaining);
        text.push_str(separator);
        text.push_str(&content[..boundary]);
    }
    text
}

fn semantic_parts(content: Option<&Value>) -> Vec<Value> {
    match content {
        Some(Value::String(text)) => vec![json!({"content": text, "type": "text"})],
        Some(Value::Array(items)) => items.iter().filter_map(semantic_part).collect(),
        _ => Vec::new(),
    }
}

fn semantic_part(value: &Value) -> Option<Value> {
    let object = value.as_object()?;
    let kind = object.get("type")?.as_str()?;
    match kind {
        "text" | "reasoning" => {
            let content = object
                .get("text")
                .and_then(Value::as_str)
                .or_else(|| object.get("content").and_then(Value::as_str))?;
            Some(json!({"content": content, "type": kind}))
        }
        "tool-call" => Some(json!({
            "arguments": object.get("input").cloned().unwrap_or(Value::Null),
            "id": string_value(object, "toolCallId").or_else(|| string_value(object, "callId")),
            "name": object.get("toolName").cloned().unwrap_or(Value::Null),
            "type": "tool_call",
        })),
        "tool-result" => Some(json!({
            "id": string_value(object, "toolCallId").or_else(|| string_value(object, "callId")),
            "response": tool_response(object.get("output")),
            "type": "tool_call_response",
        })),
        "tool-error" => Some(json!({
            "id": string_value(object, "toolCallId").or_else(|| string_value(object, "callId")),
            "response": object.get("error").cloned().unwrap_or(Value::Null),
            "type": "tool_call_response",
        })),
        other => Some(json!({"type": other})),
    }
}

fn tool_response(output: Option<&Value>) -> Value {
    let Some(output) = output.and_then(Value::as_object) else {
        return output.cloned().unwrap_or(Value::Null);
    };
    let kind = output.get("type").and_then(Value::as_str);
    if matches!(kind, Some("text" | "error-text" | "json" | "error-json"))
        && output.contains_key("value")
    {
        return output.get("value").cloned().unwrap_or(Value::Null);
    }
    if kind == Some("execution-denied") {
        return json!({"denied": true, "reason": output.get("reason").cloned().unwrap_or(Value::Null)});
    }
    Value::Object(output.clone())
}

fn string_value(object: &Map<String, Value>, key: &str) -> Option<Value> {
    object
        .get(key)
        .and_then(Value::as_str)
        .map(|s| Value::String(s.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_content_attribute_truncates_long_text() {
        let text = "a".repeat(CONTENT_ATTRIBUTE_LIMIT + 10);
        let truncated = text_content_attribute(&text).unwrap();
        assert!(truncated.ends_with(TRUNCATION_MARKER));
    }

    #[test]
    fn text_content_attribute_empty_is_none() {
        assert_eq!(text_content_attribute(""), None);
    }

    #[test]
    fn gen_ai_input_messages_skips_system_messages() {
        let messages = json!([
            {"role": "system", "content": "be nice"},
            {"role": "user", "content": "hi"},
        ]);
        let attribute = gen_ai_input_messages_attribute(&messages).unwrap();
        let parsed: Value = serde_json::from_str(&attribute).unwrap();
        assert_eq!(parsed.as_array().unwrap().len(), 1);
        assert_eq!(parsed[0]["role"], "user");
    }

    #[test]
    fn gen_ai_output_messages_maps_tool_calls_finish_reason() {
        let attribute = gen_ai_output_messages_attribute(&[], "tool-calls").unwrap();
        let parsed: Value = serde_json::from_str(&attribute).unwrap();
        assert_eq!(parsed[0]["finish_reason"], "tool_call");
    }

    #[test]
    fn tool_results_content_attribute_caps_large_payloads() {
        let mut entry = Map::new();
        entry.insert("toolName".to_string(), json!("search"));
        entry.insert(
            "output".to_string(),
            json!("x".repeat(CONTENT_ATTRIBUTE_LIMIT * 2)),
        );
        let attribute = tool_results_content_attribute(&[entry]).unwrap();
        assert!(attribute.len() <= CONTENT_ATTRIBUTE_LIMIT);
    }

    #[test]
    fn system_prompt_attribute_joins_message_array() {
        let instructions = json!([
            {"content": "first"},
            {"content": [{"type": "text", "text": "second"}]},
        ]);
        assert_eq!(
            system_prompt_attribute(&instructions).as_deref(),
            Some("first\n\nsecond")
        );
    }
}

/// 1:1 ports of eve's `tracing/agent-otel-content.test.ts`. Messages are the JSON wire shapes
/// eve passes; eve's `Buffer`/`Uint8Array` attachment payloads are their JSON forms (a byte
/// array). Lengths are compared in chars, as eve's `.length` counts UTF-16 code units.
#[cfg(test)]
mod eve_ports {
    use super::*;

    const FRAMEWORK_MESSAGE_KINDS: [&str; 7] = [
        "context.instruction",
        "context.state",
        "context.compaction",
        "memory.load",
        "execution.background_task",
        "execution.continuation",
        "execution.retry",
    ];

    fn chars(text: &str) -> usize {
        text.chars().count()
    }

    #[test]
    fn omits_attachment_payloads() {
        let payloads = [
            ("Buffer", json!(vec![97u8; 64])),
            ("Uint8Array", json!(vec![97u8; 64])),
            ("base64", json!("a".repeat(CONTENT_ATTRIBUTE_LIMIT * 2))),
            (
                "data URL",
                json!(format!(
                    "data:image/png;base64,{}",
                    "a".repeat(CONTENT_ATTRIBUTE_LIMIT * 2)
                )),
            ),
        ];
        for (label, data) in payloads {
            let attribute = gen_ai_input_messages_attribute(&json!([{
                "role": "user",
                "content": [
                    { "type": "text", "text": "Summarize file." },
                    { "type": "file", "mediaType": "application/octet-stream", "filename": "test.bin", "data": data },
                ],
            }]));
            assert_eq!(
                attribute.as_deref(),
                Some(
                    r#"[{"parts":[{"content":"Summarize file.","type":"text"},{"type":"file"}],"role":"user"}]"#
                ),
                "{label}"
            );
        }
    }

    #[test]
    fn preserves_every_user_message_kind_in_the_gen_ai_input_attribute() {
        assert_eq!(
            gen_ai_input_messages_attribute(&json!([
                { "content": "A real user message.", "kind": "user", "role": "user" },
                { "content": "A background task completed.", "kind": "execution.background_task", "role": "user" },
            ]))
            .as_deref(),
            Some(
                r#"[{"kind":"user","parts":[{"content":"A real user message.","type":"text"}],"role":"user"},{"kind":"execution.background_task","parts":[{"content":"A background task completed.","type":"text"}],"role":"user"}]"#
            )
        );
    }

    #[test]
    fn preserves_framework_kind_in_the_gen_ai_input_attribute() {
        for kind in FRAMEWORK_MESSAGE_KINDS {
            let attribute = gen_ai_input_messages_attribute(&json!([
                { "content": "Framework message.", "kind": kind, "role": "user" },
            ]))
            .unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&attribute).unwrap(),
                json!([{
                    "kind": kind,
                    "parts": [{ "content": "Framework message.", "type": "text" }],
                    "role": "user",
                }]),
                "{kind}"
            );
        }
    }

    #[test]
    fn keeps_a_truncated_message_when_it_alone_exceeds_the_cap() {
        let cases = [
            (
                "only",
                json!([{ "content": "x".repeat(CONTENT_ATTRIBUTE_LIMIT + 1), "role": "user" }]),
                None,
            ),
            (
                "newest",
                json!([
                    { "content": "older message", "role": "assistant" },
                    { "content": "x".repeat(CONTENT_ATTRIBUTE_LIMIT * 2), "kind": "context.state", "role": "user" },
                ]),
                Some("context.state"),
            ),
        ];
        for (label, messages, kind) in cases {
            let attribute = gen_ai_input_messages_attribute(&messages).expect(label);
            assert!(chars(&attribute) <= CONTENT_ATTRIBUTE_LIMIT, "{label}");
            let parsed: Vec<Value> = serde_json::from_str(&attribute).unwrap();
            assert_eq!(parsed.len(), 1, "{label}");
            assert_eq!(parsed[0]["role"], "user", "{label}");
            assert_eq!(parsed[0]["parts"][0]["type"], "text", "{label}");
            assert!(
                parsed[0]["parts"][0]["content"]
                    .as_str()
                    .unwrap()
                    .ends_with("… [truncated]"),
                "{label}"
            );
            assert_eq!(
                parsed[0].get("kind").and_then(Value::as_str),
                kind,
                "{label}"
            );
            assert!(!attribute.contains("older message"), "{label}");
        }
    }

    #[test]
    fn formats_model_input_output_and_system_instructions_for_inspectors() {
        assert_eq!(
            gen_ai_input_messages_attribute(&json!([
                { "content": "hello", "kind": "user", "role": "user" },
                {
                    "content": [{
                        "input": { "message": "echo" },
                        "toolCallId": "call-1",
                        "toolName": "delegate",
                        "type": "tool-call",
                    }],
                    "role": "assistant",
                },
            ]))
            .as_deref(),
            Some(
                r#"[{"kind":"user","parts":[{"content":"hello","type":"text"}],"role":"user"},{"parts":[{"arguments":{"message":"echo"},"id":"call-1","name":"delegate","type":"tool_call"}],"role":"assistant"}]"#
            )
        );
        assert_eq!(
            gen_ai_system_instructions_attribute(&json!("Be concise.")).as_deref(),
            Some(r#"[{"content":"Be concise.","type":"text"}]"#)
        );
        assert_eq!(
            gen_ai_output_messages_attribute(
                &[
                    json!({ "text": "Working.", "type": "text" }),
                    json!({
                        "callId": "call-1",
                        "input": { "message": "echo" },
                        "toolName": "delegate",
                        "type": "tool-call",
                    }),
                ],
                "tool-calls",
            )
            .as_deref(),
            Some(
                r#"[{"finish_reason":"tool_call","parts":[{"content":"Working.","type":"text"},{"arguments":{"message":"echo"},"id":"call-1","name":"delegate","type":"tool_call"}],"role":"assistant"}]"#
            )
        );
    }

    fn entry(value: Value) -> Map<String, Value> {
        value.as_object().cloned().unwrap()
    }

    #[test]
    fn returns_the_full_payload_when_it_fits() {
        assert_eq!(
            tool_results_content_attribute(&[entry(json!({
                "input": { "query": "weather" },
                "output": { "results": ["sunny"] },
                "toolName": "web_search",
            }))])
            .as_deref(),
            Some(
                r#"[{"input":{"query":"weather"},"output":{"results":["sunny"]},"toolName":"web_search"}]"#
            )
        );
    }

    #[test]
    fn returns_undefined_for_no_results() {
        assert_eq!(tool_results_content_attribute(&[]), None);
    }

    #[test]
    fn keeps_oversized_payloads_valid_json_by_capping_entry_text() {
        let json = tool_results_content_attribute(&[entry(json!({
            "input": { "query": "weather" },
            "output": { "excerpts": "x".repeat(CONTENT_ATTRIBUTE_LIMIT * 2) },
            "toolName": "web_search",
        }))])
        .unwrap();
        assert!(chars(&json) <= CONTENT_ATTRIBUTE_LIMIT);
        let parsed: Vec<Value> = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed[0]["toolName"], "web_search");
        assert_eq!(parsed[0]["input"], r#"{"query":"weather"}"#);
        assert!(
            parsed[0]["output"]
                .as_str()
                .unwrap()
                .contains("… [truncated]")
        );
    }

    #[test]
    fn preserves_the_error_key_through_truncation() {
        let json = tool_results_content_attribute(&[entry(json!({
            "error": format!("quota exceeded {}", "y".repeat(CONTENT_ATTRIBUTE_LIMIT * 2)),
            "input": { "query": "again" },
            "toolName": "web_search",
        }))])
        .unwrap();
        let parsed: Vec<Value> = serde_json::from_str(&json).unwrap();
        let error = parsed[0]["error"].as_str().unwrap();
        assert!(error.contains("quota exceeded"));
        assert!(error.contains("… [truncated]"));
        assert!(parsed[0].get("output").is_none());
    }

    #[test]
    fn splits_the_budget_across_many_oversized_entries() {
        let entries: Vec<Map<String, Value>> = (0..8)
            .map(|index| {
                entry(json!({
                    "input": { "index": index },
                    "output": "z".repeat(CONTENT_ATTRIBUTE_LIMIT),
                    "toolName": format!("tool_{index}"),
                }))
            })
            .collect();
        let json = tool_results_content_attribute(&entries).unwrap();
        assert!(chars(&json) <= CONTENT_ATTRIBUTE_LIMIT);
        let parsed: Vec<Value> = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.len(), 8);
        assert_eq!(parsed[7]["toolName"], "tool_7");
    }
}
