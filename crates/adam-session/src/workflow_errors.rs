//! Serializable error normalization for durable payloads (`execution/workflow-errors.ts`).

use adam_protocol::{JsonObject, JsonValue};

/// Normalizes any error into the serializable `{name, message, stack?}` shape eve persists.
pub fn normalize_serializable_error(error: &dyn std::fmt::Display) -> JsonValue {
    let mut object = JsonObject::new();
    object.insert("name".into(), JsonValue::String("Error".into()));
    object.insert("message".into(), JsonValue::String(error.to_string()));
    JsonValue::Object(object)
}

/// A non-`Error` value a workflow body threw (`throw result.output` in `invoke-agent.ts`).
///
/// eve's `normalizeSerializableError` passes anything that is not an `Error` instance through
/// unchanged, so a delegated child's `{ code, message }` failure reaches the task outcome as that
/// object rather than as an `Error` wrapping its JSON text. Carried inside
/// `ToolError::Other` so the body can recover it with [`normalize_tool_error`].
#[derive(Debug, Clone)]
pub struct ThrownValue(pub JsonValue);

/// Displays the thrown value as JSON, so a caller that only sees the error text (an authored
/// tool body's `anyhow` chain) still reads both the code and the message eve's callers inspect
/// structurally (`error.code === "SUBAGENT_EXECUTION_FAILED"`).
impl std::fmt::Display for ThrownValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            JsonValue::String(text) => f.write_str(text),
            other => f.write_str(&other.to_string()),
        }
    }
}

impl std::error::Error for ThrownValue {}

/// `normalizeSerializableError` for a tool body's error: a [`ThrownValue`] passes through as
/// the value itself; every other error becomes the `{ name, message }` object.
pub fn normalize_tool_error(error: &adam_definitions::tool::ToolError) -> JsonValue {
    if let adam_definitions::tool::ToolError::Other(inner) = error
        && let Some(thrown) = inner.downcast_ref::<ThrownValue>()
    {
        return thrown.0.clone();
    }
    normalize_serializable_error(error)
}

/// Reads the message out of a normalized error payload, falling back to its JSON text.
pub fn serializable_error_message(value: &JsonValue) -> String {
    value
        .get("message")
        .and_then(JsonValue::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| value.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_thrown_value_passes_through_unchanged() {
        let value = serde_json::json!({ "code": "SUBAGENT_EXECUTION_FAILED", "message": "boom" });
        let error = adam_definitions::tool::ToolError::Other(Box::new(ThrownValue(value.clone())));
        assert_eq!(normalize_tool_error(&error), value);
        let plain = adam_definitions::tool::ToolError::message("boom");
        assert_eq!(
            normalize_tool_error(&plain),
            serde_json::json!({ "name": "Error", "message": "boom" })
        );
    }

    #[test]
    fn normalizes_errors_into_serializable_objects() {
        let value = normalize_serializable_error(&"boom");
        assert_eq!(value.get("message").unwrap(), "boom");
        assert_eq!(serializable_error_message(&value), "boom");
    }
}
