//! OpenAI's JSON Schema subset (vercel/ai#21037, #21678).
//! Authored schemas remain intact for local validation; only the provider copy is adapted.
use adam_protocol::{JsonObject, JsonValue};

use crate::{ModelError, ModelResult};

#[derive(Default)]
struct Removed {
    property_names: bool,
    lookaround: bool,
}

pub(super) fn normalize_body(body: &mut JsonObject) -> ModelResult<Vec<String>> {
    let mut removed = Removed::default();
    if let Some(tools) = body.get_mut("tools").and_then(JsonValue::as_array_mut) {
        for tool in tools {
            if tool["type"] != "function" {
                continue;
            }
            if let Some(schema) = tool
                .get_mut("function")
                .and_then(|f| f.get_mut("parameters"))
            {
                *schema = normalize(schema.clone(), true, 0, &mut removed)?;
            } else if let Some(schema) = tool.get_mut("parameters") {
                *schema = normalize(schema.clone(), true, 0, &mut removed)?;
            }
            if let Some(schema) = tool.get_mut("output_schema") {
                *schema = normalize(schema.clone(), true, 0, &mut removed)?;
            }
        }
    }
    for (container, format) in [("text", "format"), ("response_format", "json_schema")] {
        if let Some(schema) = body
            .get_mut(container)
            .and_then(|value| value.get_mut(format))
            .and_then(|value| value.get_mut("schema"))
        {
            *schema = normalize(schema.clone(), true, 0, &mut removed)?;
        }
    }
    let mut warnings = Vec::new();
    if removed.property_names {
        warnings.push("OpenAI does not support JSON Schema propertyNames; the provider will not enforce that constraint. Local validation is unchanged.".into());
    }
    if removed.lookaround {
        warnings.push("OpenAI does not support regex lookaround in JSON Schema patterns; the provider will not enforce that constraint. Local validation is unchanged.".into());
    }
    Ok(warnings)
}

fn normalize(
    schema: JsonValue,
    root: bool,
    depth: usize,
    removed: &mut Removed,
) -> ModelResult<JsonValue> {
    if depth > 128 {
        return Err(ModelError::config(
            "OpenAI JSON Schema exceeds the nesting limit.",
        ));
    }
    let mut object = match schema {
        JsonValue::Object(object) => object,
        other => return Ok(other),
    };
    if let Some(names) = object.remove("propertyNames").filter(|v| !v.is_null()) {
        if names["type"] != "string" {
            return Err(ModelError::config(
                "OpenAI propertyNames requires a string schema.",
            ));
        }
        removed.property_names = true;
    }
    if object
        .get("pattern")
        .and_then(JsonValue::as_str)
        .is_some_and(contains_lookaround)
    {
        object.remove("pattern");
        removed.lookaround = true;
    }
    for key in [
        "properties",
        "patternProperties",
        "definitions",
        "$defs",
        "dependencies",
    ] {
        if let Some(children) = object.get_mut(key).and_then(JsonValue::as_object_mut) {
            for child in children.values_mut() {
                if !child.is_array() {
                    *child = normalize(std::mem::take(child), false, depth + 1, removed)?;
                }
            }
        }
    }
    for key in [
        "additionalProperties",
        "additionalItems",
        "contains",
        "not",
        "if",
        "then",
        "else",
        "items",
    ] {
        if let Some(child) = object.get_mut(key) {
            if let Some(children) = child.as_array_mut() {
                for child in children {
                    *child = normalize(std::mem::take(child), false, depth + 1, removed)?;
                }
            } else {
                *child = normalize(std::mem::take(child), false, depth + 1, removed)?;
            }
        }
    }
    for key in ["allOf", "anyOf", "oneOf"] {
        if let Some(children) = object.get_mut(key).and_then(JsonValue::as_array_mut) {
            for child in children {
                *child = normalize(std::mem::take(child), false, depth + 1, removed)?;
            }
        }
    }
    rewrite_reference(object, root)
}

fn rewrite_reference(mut object: JsonObject, root: bool) -> ModelResult<JsonValue> {
    let reference = object
        .get("allOf")
        .and_then(JsonValue::as_array)
        .filter(|a| a.len() == 1)
        .and_then(|a| a[0].as_object())
        .filter(|o| o.len() == 1)
        .and_then(|o| o.get("$ref"))
        .and_then(JsonValue::as_str)
        .map(str::to_string);
    let Some(reference) = reference else {
        return Ok(JsonValue::Object(object));
    };
    if !root {
        object.remove("allOf");
        object.insert("$ref".into(), JsonValue::String(reference));
        return Ok(JsonValue::Object(object));
    }
    let definition = reference
        .strip_prefix("#/")
        .and_then(|r| r.split_once('/'))
        // Match the source's /^#\/(definitions|\$defs)\/(.+)$/ reference syntax:
        // the encoded name must be nonempty and contain no ECMAScript line terminator.
        .filter(|(key, name)| {
            matches!(*key, "definitions" | "$defs")
                && !name.is_empty()
                && !name
                    .chars()
                    .any(|c| matches!(c, '\n' | '\r' | '\u{2028}' | '\u{2029}'))
        })
        .and_then(|(key, name)| {
            object
                .get(key)?
                .get(name.replace("~1", "/").replace("~0", "~"))
        })
        .and_then(JsonValue::as_object)
        .cloned();
    if let Some(mut definition) = definition {
        object.remove("allOf");
        definition.extend(object);
        return Ok(JsonValue::Object(definition));
    }
    Ok(JsonValue::Object(object))
}

fn contains_lookaround(pattern: &str) -> bool {
    let bytes = pattern.as_bytes();
    let mut escaped = false;
    let mut in_class = false;
    for (index, character) in bytes.iter().enumerate() {
        if escaped {
            escaped = false;
            continue;
        }
        match character {
            b'\\' => escaped = true,
            b'[' => in_class = true,
            b']' => in_class = false,
            b'(' if !in_class
                && bytes.get(index + 1) == Some(&b'?')
                && (matches!(bytes.get(index + 2), Some(b'=' | b'!'))
                    || bytes.get(index + 2) == Some(&b'<')
                        && matches!(bytes.get(index + 3), Some(b'=' | b'!'))) =>
            {
                return true;
            }
            _ => {}
        }
    }
    false
}
