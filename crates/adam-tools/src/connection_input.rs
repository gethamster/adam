//! Connection execution validates before applying immutable JSON Schema defaults.
use adam_definitions::{connection::ConnectionToolMetadata, tool::ToolError};
use adam_protocol::{JsonObject, JsonValue};
use std::collections::HashSet;

pub fn validate_connection_input(
    connection: &str,
    tool: &ConnectionToolMetadata,
    input: &JsonValue,
) -> Result<JsonObject, ToolError> {
    let original = input
        .as_object()
        .ok_or_else(|| ToolError::InvalidInput("Connection input must be an object".into()))?;
    let schema = JsonValue::Object(tool.input_schema.clone());
    let normalized = prepare_schema(schema.clone(), 0);
    let validator = normalized.as_ref().ok().and_then(|schema| {
        jsonschema::options()
            .with_draft(jsonschema::Draft::Draft202012)
            .with_retriever(NoExternalSchema)
            .should_validate_formats(false)
            .build(schema)
            .ok()
    });
    let Some(validator) = validator else {
        tracing::warn!(connection, tool = %tool.name, "Connection schema cannot be validated locally; the remote executor retains authority");
        return Ok(original.clone());
    };
    let issues: Vec<_> = validator
        .iter_errors(input)
        .take(16)
        .map(|error| format!("{}: {error}", error.instance_path()))
        .collect();
    if !issues.is_empty() {
        return Err(ToolError::InvalidInput(format!(
            "Invalid input for \"{}\" on connection \"{connection}\": {}. Signature: {}",
            tool.name,
            issues.join("; "),
            crate::connection_signature::render_tool_signature(tool)
        )));
    }
    Ok(apply_defaults(&schema, &schema, input, 0)
        .as_object()
        .expect("defaults retain object input")
        .clone())
}

// Keep validation local even if a consuming crate enables jsonschema network/file features.
struct NoExternalSchema;
impl jsonschema::Retrieve for NoExternalSchema {
    fn retrieve(
        &self,
        _uri: &jsonschema::Uri<String>,
    ) -> Result<JsonValue, adam_definitions::BoxError> {
        Err("External connection schemas are not retrieved locally".into())
    }
}

// Only schema-bearing keywords are walked; defaults/examples remain arbitrary user data.
fn prepare_schema(mut schema: JsonValue, depth: usize) -> Result<JsonValue, ()> {
    if schema.is_boolean() {
        return Ok(schema);
    }
    if depth > 128 {
        return Err(());
    }
    let node = schema.as_object_mut().ok_or(())?;
    node.remove("format");
    // Eve accepts legacy dependencies and tuple items alongside modern keywords.
    // Preserve both constraints when modern equivalents are already present.
    let mut constraints = Vec::new();
    if let Some(dependencies) = node.remove("dependencies") {
        let mut required = JsonObject::new();
        let mut schemas = JsonObject::new();
        for (name, dependency) in dependencies.as_object().ok_or(())? {
            if dependency.is_array() {
                required.insert(name.clone(), dependency.clone());
            } else {
                schemas.insert(name.clone(), dependency.clone());
            }
        }
        constraints
            .push(serde_json::json!({"dependentRequired": required, "dependentSchemas": schemas}));
    }
    if node.get("items").is_some_and(JsonValue::is_array) {
        let items = node.remove("items").expect("items exists");
        let additional = node
            .remove("additionalItems")
            .unwrap_or(JsonValue::Bool(true));
        constraints.push(serde_json::json!({"prefixItems":items,"items":additional}));
    }
    if !constraints.is_empty() {
        let branches = node
            .entry("allOf")
            .or_insert_with(|| JsonValue::Array(Vec::new()));
        branches.as_array_mut().ok_or(())?.extend(constraints);
    }
    for (flag, bound) in [
        ("exclusiveMinimum", "minimum"),
        ("exclusiveMaximum", "maximum"),
    ] {
        if let Some(enabled) = node.get(flag).and_then(JsonValue::as_bool) {
            if enabled && node.get(bound).is_some_and(JsonValue::is_number) {
                let number = node.remove(bound).expect("bound exists");
                node.insert(flag.into(), number);
            } else {
                node.remove(flag);
            }
        }
    }
    for key in [
        "additionalItems",
        "additionalProperties",
        "contains",
        "else",
        "if",
        "not",
        "propertyNames",
        "then",
        "unevaluatedItems",
        "unevaluatedProperties",
    ] {
        if let Some(value) = node.remove(key) {
            node.insert(key.into(), prepare_schema(value, depth + 1)?);
        }
    }
    for key in ["items", "allOf", "anyOf", "oneOf", "prefixItems"] {
        if let Some(value) = node.remove(key) {
            let value = match value {
                JsonValue::Array(values) => JsonValue::Array(
                    values
                        .into_iter()
                        .map(|v| prepare_schema(v, depth + 1))
                        .collect::<Result<_, _>>()?,
                ),
                value if key == "items" => prepare_schema(value, depth + 1)?,
                _ => return Err(()),
            };
            node.insert(key.into(), value);
        }
    }
    for key in [
        "$defs",
        "definitions",
        "dependencies",
        "dependentSchemas",
        "patternProperties",
        "properties",
    ] {
        if let Some(value) = node.remove(key) {
            let properties = value.as_object().ok_or(())?;
            let mapped = properties
                .iter()
                .map(|(name, value)| {
                    Ok((
                        name.clone(),
                        if key == "dependencies" && value.is_array() {
                            value.clone()
                        } else {
                            prepare_schema(value.clone(), depth + 1)?
                        },
                    ))
                })
                .collect::<Result<JsonObject, ()>>()?;
            node.insert(key.into(), JsonValue::Object(mapped));
        }
    }
    Ok(schema)
}

fn schema_nodes<'a>(root: &'a JsonValue, schema: &'a JsonValue) -> Vec<&'a JsonValue> {
    let mut nodes = Vec::new();
    let mut seen = HashSet::new();
    let mut current = schema;
    while current.is_object()
        && nodes.len() < 1000
        && seen.insert(std::ptr::from_ref(current) as usize)
    {
        nodes.push(current);
        let Some(reference) = current["$ref"]
            .as_str()
            .filter(|reference| *reference == "#" || reference.starts_with("#/"))
        else {
            break;
        };
        let Some(target) = root.pointer(&reference[1..]) else {
            break;
        };
        current = target;
    }
    nodes
}
fn default_value(root: &JsonValue, schema: &JsonValue) -> Option<JsonValue> {
    schema_nodes(root, schema)
        .into_iter()
        .find_map(|node| node.get("default").cloned())
}
fn apply_defaults(
    root: &JsonValue,
    schema: &JsonValue,
    input: &JsonValue,
    depth: usize,
) -> JsonValue {
    if depth > 128 {
        return input.clone();
    }
    let mut result = input.clone();
    for node in schema_nodes(root, schema) {
        match (
            &result,
            node.get("properties").and_then(JsonValue::as_object),
            node.get("items").filter(|items| items.is_object()),
        ) {
            (JsonValue::Object(value), Some(properties), _) => {
                let mut next = value.clone();
                for (key, property) in properties {
                    let next_value = value
                        .get(key)
                        .map(|value| apply_defaults(root, property, value, depth + 1))
                        .or_else(|| default_value(root, property));
                    if let Some(value) = next_value {
                        next.insert(key.clone(), value);
                    }
                }
                result = JsonValue::Object(next);
            }
            (JsonValue::Array(values), _, Some(items)) => {
                result = JsonValue::Array(
                    values
                        .iter()
                        .map(|value| apply_defaults(root, items, value, depth + 1))
                        .collect(),
                )
            }
            _ => {}
        }
    }
    result
}
#[cfg(test)]
#[path = "connection_input_tests.rs"]
mod tests;
