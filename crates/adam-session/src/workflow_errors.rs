//! Serializable error normalization for durable payloads (`execution/workflow-errors.ts`).

use adam_protocol::{JsonObject, JsonValue};

/// Normalizes any error into the serializable `{name, message, stack?}` shape eve persists.
pub fn normalize_serializable_error(error: &dyn std::fmt::Display) -> JsonValue {
    let mut object = JsonObject::new();
    object.insert("name".into(), JsonValue::String("Error".into()));
    object.insert("message".into(), JsonValue::String(error.to_string()));
    JsonValue::Object(object)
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
    fn normalizes_errors_into_serializable_objects() {
        let value = normalize_serializable_error(&"boom");
        assert_eq!(value.get("message").unwrap(), "boom");
        assert_eq!(serializable_error_message(&value), "boom");
    }
}
