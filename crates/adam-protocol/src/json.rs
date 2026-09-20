//! JSON value aliases and helpers (`shared/json.ts`).

/// JSON-serializable value that can safely cross workflow and step boundaries.
pub type JsonValue = serde_json::Value;
/// JSON-serializable object value.
pub type JsonObject = serde_json::Map<String, serde_json::Value>;

/// Compares two JSON structures by value (object key order is ignored).
pub fn json_values_equal(left: &JsonValue, right: &JsonValue) -> bool {
    match (left, right) {
        (JsonValue::Array(l), JsonValue::Array(r)) => {
            l.len() == r.len() && l.iter().zip(r).all(|(a, b)| json_values_equal(a, b))
        }
        (JsonValue::Object(l), JsonValue::Object(r)) => {
            l.len() == r.len()
                && l.iter()
                    .all(|(k, v)| r.get(k).is_some_and(|rv| json_values_equal(v, rv)))
        }
        (JsonValue::Number(l), JsonValue::Number(r)) => {
            // JS compares numbers numerically; serde distinguishes 1 from 1.0.
            l.as_f64() == r.as_f64()
        }
        _ => left == right,
    }
}

/// Narrows a JSON value to an object.
pub fn as_json_object(value: &JsonValue) -> Option<&JsonObject> {
    value.as_object()
}

/// Returns true for a non-null, non-array JSON object (`shared/guards.ts::isObject`).
pub fn is_json_object_value(value: &JsonValue) -> bool {
    value.is_object()
}

/// Reads a non-empty string field (`shared/guards.ts::readNonEmptyString`).
pub fn read_non_empty_string(value: Option<&JsonValue>) -> Option<&str> {
    value.and_then(JsonValue::as_str).filter(|s| !s.is_empty())
}

/// Number of UTF-16 code units in `s`, i.e. JavaScript's `String.prototype.length`.
pub fn js_length(s: &str) -> usize {
    s.encode_utf16().count()
}
