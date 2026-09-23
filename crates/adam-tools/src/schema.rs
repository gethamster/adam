//! Builders that emit JSON Schema in zod 4's `toJSONSchema` key order (draft-07 target with the
//! `$schema` key stripped), so hand-written framework schemas match eve's byte for byte.
//!
//! Emission rules reproduced here:
//! - objects: `type`, `properties`, `required` (only when non-empty), `additionalProperties`
//!   (`false` for strict objects; `{}` for loose objects; omitted for plain objects in input
//!   mode and `false` in output mode);
//! - described values lead with `description` because zod applies metadata to a clone that
//!   references its parent;
//! - `.optional()` only removes the key from `required`;
//! - `.nullable()` widens a bare primitive's `type` to `[T, "null"]`, and becomes
//!   `anyOf: [inner, { type: "null" }]` otherwise.

use adam_protocol::{JsonObject, JsonValue};
use serde_json::json;

/// One object property.
#[derive(Clone, Debug)]
pub struct Property {
    pub name: &'static str,
    pub schema: JsonValue,
    pub required: bool,
}

/// A required property.
pub fn required(name: &'static str, schema: JsonValue) -> Property {
    Property {
        name,
        schema,
        required: true,
    }
}

/// An optional property.
pub fn optional(name: &'static str, schema: JsonValue) -> Property {
    Property {
        name,
        schema,
        required: false,
    }
}

/// Which direction the schema is emitted for; plain objects are strict only in output mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SchemaIo {
    Input,
    Output,
}

fn object_with(properties: &[Property], additional: Option<JsonValue>) -> JsonValue {
    let mut object = JsonObject::new();
    object.insert("type".into(), json!("object"));
    let mut props = JsonObject::new();
    for property in properties {
        props.insert(property.name.to_string(), property.schema.clone());
    }
    object.insert("properties".into(), JsonValue::Object(props));
    let required: Vec<&str> = properties
        .iter()
        .filter(|property| property.required)
        .map(|property| property.name)
        .collect();
    if !required.is_empty() {
        object.insert("required".into(), json!(required));
    }
    if let Some(additional) = additional {
        object.insert("additionalProperties".into(), additional);
    }
    JsonValue::Object(object)
}

/// `z.strictObject({...})` / `z.object({...}).strict()`.
pub fn strict_object(properties: &[Property]) -> JsonValue {
    object_with(properties, Some(json!(false)))
}

/// `z.object({...})`: additional properties are forbidden only in output mode.
pub fn plain_object(properties: &[Property], io: SchemaIo) -> JsonValue {
    object_with(
        properties,
        match io {
            SchemaIo::Input => None,
            SchemaIo::Output => Some(json!(false)),
        },
    )
}

/// `z.looseObject({...})`.
pub fn loose_object(properties: &[Property]) -> JsonValue {
    object_with(properties, Some(json!({})))
}

/// `.describe(text)`: metadata leads the emitted object.
pub fn described(schema: JsonValue, description: &str) -> JsonValue {
    let mut object = JsonObject::new();
    object.insert("description".into(), json!(description));
    if let JsonValue::Object(inner) = schema {
        for (key, value) in inner {
            object.insert(key, value);
        }
    }
    JsonValue::Object(object)
}

pub fn string() -> JsonValue {
    json!({ "type": "string" })
}

/// `z.string().min(n)`.
pub fn string_min(min: u64) -> JsonValue {
    json!({ "type": "string", "minLength": min })
}

pub fn boolean() -> JsonValue {
    json!({ "type": "boolean" })
}

pub fn number() -> JsonValue {
    json!({ "type": "number" })
}

/// `z.number().positive()`.
pub fn positive_number() -> JsonValue {
    json!({ "type": "number", "exclusiveMinimum": 0 })
}

/// `z.number().positive().max(max)`.
pub fn positive_number_max(max: f64) -> JsonValue {
    json!({ "type": "number", "exclusiveMinimum": 0, "maximum": max })
}

/// `z.number().finite().nonnegative()` and friends: `.min(0)`.
pub fn number_min(min: f64) -> JsonValue {
    json!({ "type": "number", "minimum": min })
}

pub fn integer() -> JsonValue {
    json!({ "type": "integer" })
}

/// `z.number().int().min(min)`.
pub fn integer_min(min: i64) -> JsonValue {
    json!({ "type": "integer", "minimum": min })
}

/// `z.number().int().min(min).max(max)`.
pub fn integer_range(min: i64, max: i64) -> JsonValue {
    json!({ "type": "integer", "minimum": min, "maximum": max })
}

/// `z.enum([...])`.
pub fn string_enum(values: &[&str]) -> JsonValue {
    json!({ "type": "string", "enum": values })
}

/// `z.literal("x")`.
pub fn string_literal(value: &str) -> JsonValue {
    json!({ "type": "string", "const": value })
}

/// `z.array(items)`.
pub fn array(items: JsonValue) -> JsonValue {
    json!({ "type": "array", "items": items })
}

/// `z.array(items).min(n)`.
pub fn array_min(items: JsonValue, min: u64) -> JsonValue {
    json!({ "type": "array", "items": items, "minItems": min })
}

/// `z.unknown()`.
pub fn unknown() -> JsonValue {
    json!({})
}

/// `inner.nullable()`: a bare primitive (`{ "type": T }`) widens its `type` to `[T, "null"]`, as
/// zod 4.5 emits it (eve's `test/runtime-subagent-registry.test.ts` pins the subagent tool's
/// `agentId` as `type: ["string", "null"]`); any other schema becomes `anyOf: [inner, null]`.
pub fn nullable(inner: JsonValue) -> JsonValue {
    if let JsonValue::Object(object) = &inner
        && object.len() == 1
        && let Some(JsonValue::String(kind)) = object.get("type")
    {
        return json!({ "type": [kind, "null"] });
    }
    json!({ "anyOf": [inner, { "type": "null" }] })
}

/// `z.discriminatedUnion` / `z.union`: `anyOf` in declaration order.
pub fn any_of(variants: Vec<JsonValue>) -> JsonValue {
    json!({ "anyOf": variants })
}

/// Converts a schema value into the `JsonObject` tool definitions carry.
pub fn schema_object(value: JsonValue) -> JsonObject {
    match value {
        JsonValue::Object(object) => object,
        _ => unreachable!("schemas are objects"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strict_object_key_order() {
        let schema = strict_object(&[
            required(
                "command",
                described(string(), "The shell command to execute."),
            ),
            optional("limit", integer_range(1, 1000)),
        ]);
        assert_eq!(
            serde_json::to_string(&schema).unwrap(),
            r#"{"type":"object","properties":{"command":{"description":"The shell command to execute.","type":"string"},"limit":{"type":"integer","minimum":1,"maximum":1000}},"required":["command"],"additionalProperties":false}"#
        );
    }

    #[test]
    fn plain_and_loose_objects() {
        assert_eq!(
            serde_json::to_string(&plain_object(&[], SchemaIo::Input)).unwrap(),
            r#"{"type":"object","properties":{}}"#
        );
        assert_eq!(
            serde_json::to_string(&plain_object(&[], SchemaIo::Output)).unwrap(),
            r#"{"type":"object","properties":{},"additionalProperties":false}"#
        );
        assert_eq!(
            serde_json::to_string(&loose_object(&[])).unwrap(),
            r#"{"type":"object","properties":{},"additionalProperties":{}}"#
        );
        assert_eq!(
            serde_json::to_string(&described(nullable(string()), "x")).unwrap(),
            r#"{"description":"x","type":["string","null"]}"#
        );
        assert_eq!(
            serde_json::to_string(&nullable(loose_object(&[]))).unwrap(),
            r#"{"anyOf":[{"type":"object","properties":{},"additionalProperties":{}},{"type":"null"}]}"#
        );
    }
}
