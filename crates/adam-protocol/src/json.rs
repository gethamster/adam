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

/// eve `shared/guards.test.ts`, for the guards that have a JSON-value counterpart.
///
/// Eve-only, with no adam equivalent:
/// - isObject "accepts class instances and Error objects" — adam keeps real errors in
///   `Thrown::Error(BoxError)`, disjoint from `JsonValue`; there is no JSON-object guard to apply
///   a class instance to.
/// - isThenable "accepts objects with a then function" — a `serde_json::Value` has no duck-typed
///   "thenable" concept (no promises cross the JSON boundary).
/// - isThenable "rejects non-thenables" — same: nothing to reject when nothing can be thenable.
#[cfg(test)]
mod guards_tests {
    use super::*;
    use serde_json::json;

    /// eve: isObject "accepts plain objects", isPlainRecord "accepts plain objects" — a
    /// `serde_json::Value` has no class-instance concept, so the two guards coincide exactly.
    #[test]
    fn is_object_accepts_plain_objects() {
        assert!(is_json_object_value(&json!({})));
        assert!(is_json_object_value(&json!({ "a": 1 })));
    }

    /// eve: isObject "rejects null, primitives, and arrays", isPlainRecord "rejects null,
    /// primitives, arrays, and class instances" (the class-instance part is vacuous over
    /// `JsonValue`, which coincides with isObject's rejections here).
    #[test]
    fn is_object_rejects_null_primitives_and_arrays() {
        for value in [
            json!(null),
            json!("s"),
            json!(0),
            json!(true),
            json!([]),
            json!([1, 2]),
        ] {
            assert!(!is_json_object_value(&value), "{value}");
        }
        assert_eq!(as_json_object(&json!([])), None);
    }

    /// eve: isNonEmptyString "accepts strings with at least one character".
    #[test]
    fn is_non_empty_string_accepts_strings_with_at_least_one_character() {
        for value in ["a", " ", "multi word"] {
            assert_eq!(read_non_empty_string(Some(&json!(value))), Some(value));
        }
        assert_eq!(read_non_empty_string(Some(&json!("value"))), Some("value"));
    }

    /// eve: isNonEmptyString "rejects empty strings, non-strings, and nullish values".
    #[test]
    fn is_non_empty_string_rejects_empty_strings_non_strings_and_nullish_values() {
        for value in [json!(""), json!(null), json!(0), json!(["a"])] {
            assert_eq!(read_non_empty_string(Some(&value)), None, "{value}");
        }
        assert_eq!(read_non_empty_string(None), None);
    }
}
