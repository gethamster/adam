//! Shared pure error projections used by public helpers and internals (`shared/errors.ts`).
//!
//! eve's `toErrorMessage` / `toError` accept an `unknown` throwable. In adam a throwable is either
//! a real Rust error or a JSON value that crossed a durable boundary (a step result, a persisted
//! event), which is exactly the "Error-shaped plain object" case eve guards against:
//! structured-clone strips the `Error` prototype but keeps `message`, `name`, `stack` and `cause`.
//! [`Thrown`] models those three shapes, including JavaScript's `undefined`.

use serde_json::Value as JsonValue;

/// Boxed error type the projections return.
pub type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// An unknown throwable (`error: unknown`).
#[derive(Debug)]
pub enum Thrown {
    /// A real error instance (`error instanceof Error`).
    Error(BoxError),
    /// A JSON value: a primitive, `null`, or a plain object that lost its prototype.
    Value(JsonValue),
    /// JavaScript's `undefined`.
    Undefined,
}

impl From<BoxError> for Thrown {
    fn from(error: BoxError) -> Self {
        Thrown::Error(error)
    }
}

impl From<JsonValue> for Thrown {
    fn from(value: JsonValue) -> Self {
        Thrown::Value(value)
    }
}

/// Projects an unknown throwable into a human-readable string (`toErrorMessage`).
///
/// Plain objects are rendered as JSON rather than `"[object Object]"`.
pub fn to_error_message(error: &Thrown) -> String {
    match error {
        Thrown::Error(error) => error.to_string(),
        Thrown::Undefined => "undefined".to_string(),
        Thrown::Value(value) => json_error_message(value),
    }
}

/// [`to_error_message`] over a JSON throwable.
pub fn json_error_message(value: &JsonValue) -> String {
    match value {
        JsonValue::String(text) => text.clone(),
        JsonValue::Object(object) => match object.get("message") {
            Some(JsonValue::String(message)) if !message.is_empty() => message.clone(),
            // `JSON.stringify` cannot fail on a serde value: JSON has no cycles.
            _ => serde_json::to_string(value).unwrap_or_default(),
        },
        other => js_string(other),
    }
}

/// JavaScript's `String(value)` for a non-object JSON value.
fn js_string(value: &JsonValue) -> String {
    match value {
        JsonValue::Null => "null".to_string(),
        JsonValue::Bool(flag) => flag.to_string(),
        JsonValue::Number(number) => number.to_string(),
        JsonValue::String(text) => text.clone(),
        JsonValue::Array(items) => items
            .iter()
            .map(|item| match item {
                // `Array.prototype.join` renders nullish entries as the empty string.
                JsonValue::Null => String::new(),
                JsonValue::Object(_) => "[object Object]".to_string(),
                other => js_string(other),
            })
            .collect::<Vec<_>>()
            .join(","),
        JsonValue::Object(_) => "[object Object]".to_string(),
    }
}

/// A real error rebuilt from an Error-shaped plain object (`toError`'s `new Error(...)`).
#[derive(Clone, Debug, PartialEq)]
pub struct ProjectedError {
    pub message: String,
    /// `error.name`; `"Error"` unless the plain object carried a non-empty name.
    pub name: String,
    pub stack: Option<String>,
    /// The plain object's `cause`, when present and not the object itself.
    pub cause: Option<JsonValue>,
}

impl std::fmt::Display for ProjectedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ProjectedError {}

/// Coerces an unknown throwable into a proper error (`toError`).
///
/// Returns real errors unchanged (the same box, so a downcast still recovers the original type).
/// For plain-object shapes, copies useful `message`, `name`, `stack`, and `cause` fields onto a
/// fresh [`ProjectedError`].
pub fn to_error(raw: Thrown) -> BoxError {
    let value = match raw {
        Thrown::Error(error) => return error,
        Thrown::Undefined => return Box::new(projected("undefined".to_string())),
        Thrown::Value(value) => value,
    };
    let mut error = projected(json_error_message(&value));
    if let JsonValue::Object(object) = value {
        if let Some(JsonValue::String(name)) = object.get("name")
            && !name.is_empty()
        {
            error.name = name.clone();
        }
        if let Some(JsonValue::String(stack)) = object.get("stack")
            && !stack.is_empty()
        {
            error.stack = Some(stack.clone());
        }
        // A JSON value cannot reference itself, so eve's `raw.cause !== raw` guard has no
        // counterpart here.
        error.cause = object.get("cause").cloned();
    }
    Box::new(error)
}

fn projected(message: String) -> ProjectedError {
    ProjectedError {
        message,
        name: "Error".to_string(),
        stack: None,
        cause: None,
    }
}

#[cfg(test)]
mod tests {
    //! Port of `shared/errors.test.ts`.
    //!
    //! Adapted: "falls back to String() when JSON.stringify throws (circular refs)" and "drops a
    //! self-referential cause to avoid cycles" — a `serde_json::Value` is a tree, so a circular
    //! throwable cannot be built. eve's `TypeError` / `RangeError` subclasses are distinct Rust
    //! error types here; identity is checked by pointer and by downcast.

    use super::*;
    use serde_json::json;

    fn message(value: JsonValue) -> String {
        to_error_message(&Thrown::Value(value))
    }

    #[derive(Debug)]
    struct TypeError(&'static str);
    impl std::fmt::Display for TypeError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.0)
        }
    }
    impl std::error::Error for TypeError {}

    fn projected_of(error: &BoxError) -> &ProjectedError {
        error
            .downcast_ref::<ProjectedError>()
            .expect("a projected error")
    }

    /// eve: "returns the message of a real Error instance".
    #[test]
    fn returns_the_message_of_a_real_error_instance() {
        assert_eq!(to_error_message(&Thrown::Error("kaboom".into())), "kaboom");
        assert_eq!(
            to_error_message(&Thrown::Error(Box::new(TypeError("bad input")))),
            "bad input"
        );
    }

    /// eve: "stringifies primitives and nullish values".
    #[test]
    fn stringifies_primitives_and_nullish_values() {
        assert_eq!(message(json!("string throw")), "string throw");
        assert_eq!(message(json!(42)), "42");
        assert_eq!(message(JsonValue::Null), "null");
        assert_eq!(to_error_message(&Thrown::Undefined), "undefined");
    }

    /// eve: "prefers the .message field on Error-shaped plain objects".
    #[test]
    fn prefers_the_message_field_on_error_shaped_plain_objects() {
        assert_eq!(
            message(json!({ "message": "upstream 429", "name": "APICallError" })),
            "upstream 429"
        );
    }

    /// eve: "falls back to JSON for plain objects without a .message".
    #[test]
    fn falls_back_to_json_for_plain_objects_without_a_message() {
        assert_eq!(message(json!({ "kind": "weird" })), r#"{"kind":"weird"}"#);
    }

    /// eve: "falls back to JSON for plain objects whose .message is not a string".
    #[test]
    fn falls_back_to_json_for_plain_objects_whose_message_is_not_a_string() {
        assert_eq!(
            message(json!({ "message": { "nested": "bad" }, "code": "E_BAD" })),
            r#"{"message":{"nested":"bad"},"code":"E_BAD"}"#
        );
    }

    /// eve: "never emits the useless '[object Object]' default".
    #[test]
    fn never_emits_the_useless_object_object_default() {
        assert_ne!(
            message(json!({ "upstream": { "status": 500 } })),
            "[object Object]"
        );
    }

    /// eve: "returns Error instances unchanged".
    #[test]
    fn returns_error_instances_unchanged() {
        let original: BoxError = "boom".into();
        let address = &*original as *const _ as *const u8;
        let error = to_error(Thrown::Error(original));
        assert_eq!(&*error as *const _ as *const u8, address);
        assert_eq!(error.to_string(), "boom");
    }

    /// eve: "preserves the TypeError / RangeError subclass identity".
    #[test]
    fn preserves_the_type_error_range_error_subclass_identity() {
        let original: BoxError = Box::new(TypeError("bad arg"));
        let address = &*original as *const _ as *const u8;
        let error = to_error(Thrown::Error(original));
        assert_eq!(&*error as *const _ as *const u8, address);
        assert!(error.downcast_ref::<TypeError>().is_some());
    }

    /// eve: "rebuilds a real Error from an Error-shaped plain object".
    #[test]
    fn rebuilds_a_real_error_from_an_error_shaped_plain_object() {
        let error = to_error(Thrown::Value(json!({
            "message": "upstream 429",
            "name": "APICallError",
            "stack": "fake stack",
        })));
        let error = projected_of(&error);
        assert_eq!(error.message, "upstream 429");
        assert_eq!(error.name, "APICallError");
        assert_eq!(error.stack.as_deref(), Some("fake stack"));
    }

    /// eve: "preserves the cause field when present on a plain-object throwable".
    #[test]
    fn preserves_the_cause_field_when_present_on_a_plain_object_throwable() {
        let cause = json!({ "message": "root", "name": "Error" });
        let error = to_error(Thrown::Value(
            json!({ "message": "wrapped", "cause": cause }),
        ));
        assert_eq!(projected_of(&error).cause.as_ref(), Some(&cause));
    }

    /// eve: "produces a readable message for plain objects without .message".
    #[test]
    fn produces_a_readable_message_for_plain_objects_without_message() {
        let error = to_error(Thrown::Value(
            json!({ "statusCode": 500, "body": "upstream exploded" }),
        ));
        assert_eq!(
            error.to_string(),
            r#"{"statusCode":500,"body":"upstream exploded"}"#
        );
        assert_ne!(error.to_string(), "[object Object]");
    }

    /// eve: "wraps primitives in Errors carrying the stringified value".
    #[test]
    fn wraps_primitives_in_errors_carrying_the_stringified_value() {
        assert_eq!(
            to_error(Thrown::Value(json!("string throw"))).to_string(),
            "string throw"
        );
        assert_eq!(to_error(Thrown::Value(json!(42))).to_string(), "42");
        assert_eq!(to_error(Thrown::Value(JsonValue::Null)).to_string(), "null");
        assert_eq!(to_error(Thrown::Undefined).to_string(), "undefined");
    }
}
