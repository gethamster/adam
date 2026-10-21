//! Moonshot structured-output dependencies (#22497/#22523/#22525).
//! Only wire copies change; schema-valued keywords are distinct from instance data.
use crate::{ModelError, ModelResult};
use adam_protocol::{JsonObject, JsonValue};
use serde_json::json;

pub(super) fn normalize_body(body: &mut JsonObject) -> ModelResult<()> {
    let strict = match body.remove("strictJsonSchema") {
        None => true,
        Some(JsonValue::Bool(strict)) => strict,
        Some(_) => {
            return Err(ModelError::Config(
                "Moonshot strictJsonSchema must be a boolean.".into(),
            ));
        }
    };
    if let Some(format) = body
        .get_mut("response_format")
        .filter(|format| format["type"] == "json_schema")
    {
        let schema = format
            .get_mut("json_schema")
            .and_then(|schema| schema.get_mut("schema"))
            .ok_or_else(invalid_root)?;
        let mut wire = schema.clone();
        if let Some(object) = wire.as_object_mut() {
            object.remove("$schema");
        }
        *schema = normalize(wire, true, 0)?;
        format["json_schema"]["strict"] = json!(strict);
    }
    if let Some(tools) = body.get_mut("tools").and_then(JsonValue::as_array_mut) {
        for tool in tools.iter_mut().filter(|tool| tool["type"] == "function") {
            if let Some(schema) = tool
                .get_mut("function")
                .and_then(|function| function.get_mut("parameters"))
            {
                *schema = normalize(schema.clone(), true, 0)?;
            }
        }
    }
    Ok(())
}
fn invalid_root() -> ModelError {
    ModelError::Config("Moonshot structured output and tool parameters require a JSON Schema object with type object (MFJS).".into())
}
fn normalize(value: JsonValue, root: bool, depth: usize) -> ModelResult<JsonValue> {
    if depth > 128 {
        return Err(ModelError::Config(
            "Moonshot JSON Schema exceeds the nesting limit.".into(),
        ));
    }
    let mut result = match value {
        JsonValue::Object(object) => object,
        _ if root => return Err(invalid_root()),
        other => return Ok(other),
    };
    if root && result.get("type") != Some(&json!("object")) {
        return Err(invalid_root());
    }
    if result.get("items").is_some_and(JsonValue::is_array) {
        let tuple = result.remove("items").unwrap();
        let mut prefix = result
            .get("prefixItems")
            .and_then(JsonValue::as_array)
            .cloned()
            .unwrap_or_default();
        prefix.extend(tuple.as_array().unwrap().iter().cloned());
        result.insert("prefixItems".into(), json!(prefix));
    }
    if let Some(parent) = result.get("type").filter(|kind| kind.is_string()).cloned()
        && result.get("anyOf").is_some_and(JsonValue::is_array)
    {
        result.remove("type");
        for branch in result.get_mut("anyOf").unwrap().as_array_mut().unwrap() {
            if let Some(object) = branch.as_object_mut() {
                // Match the source spread order: an explicitly authored null type remains null.
                object.entry("type").or_insert_with(|| parent.clone());
            }
        }
    }
    for key in ["allOf", "anyOf", "oneOf", "prefixItems"] {
        if let Some(values) = result.get_mut(key).and_then(JsonValue::as_array_mut) {
            for value in values {
                *value = normalize(value.clone(), false, depth + 1)?;
            }
        }
    }
    for key in [
        "properties",
        "patternProperties",
        "$defs",
        "dependentSchemas",
    ] {
        if let Some(values) = result.get_mut(key).and_then(JsonValue::as_object_mut) {
            for value in values.values_mut() {
                *value = normalize(value.clone(), false, depth + 1)?;
            }
        }
    }
    for key in [
        "additionalProperties",
        "propertyNames",
        "items",
        "contains",
        "not",
        "if",
        "then",
        "else",
    ] {
        if let Some(value) = result
            .get_mut(key)
            .filter(|value| value.is_object() || value.is_boolean())
        {
            *value = normalize(value.clone(), false, depth + 1)?;
        }
    }
    Ok(JsonValue::Object(result))
}
