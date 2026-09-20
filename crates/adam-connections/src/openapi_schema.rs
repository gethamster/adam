//! JSON Schema projection for OpenAPI operations (`runtime/connections/openapi-schema.ts`).

use adam_protocol::{JsonObject, JsonValue};

/// Max structural depth the schema dereferencer descends before truncating.
const MAX_DEREF_DEPTH: usize = 12;

/// Where a parameter is carried on the request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParameterLocation {
    Path,
    Query,
    Header,
    Cookie,
}

impl ParameterLocation {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "path" => Some(ParameterLocation::Path),
            "query" => Some(ParameterLocation::Query),
            "header" => Some(ParameterLocation::Header),
            "cookie" => Some(ParameterLocation::Cookie),
            _ => None,
        }
    }
}

/// A path, query, header, or cookie parameter resolved from an operation.
#[derive(Clone, Debug, PartialEq)]
pub struct OpenApiParameter {
    pub name: String,
    pub location: ParameterLocation,
    pub required: bool,
    pub schema: JsonObject,
    pub description: Option<String>,
}

/// A request body resolved from an operation.
#[derive(Clone, Debug, PartialEq)]
pub struct OpenApiRequestBody {
    pub required: bool,
    pub content_type: String,
    pub schema: JsonObject,
}

/// Builds the combined JSON Schema the model fills in: each path, query, and header parameter
/// becomes a top-level property; the request body (when present) is nested under `body`.
pub fn build_input_schema(
    parameters: &[OpenApiParameter],
    request_body: Option<&OpenApiRequestBody>,
) -> JsonObject {
    let mut properties = JsonObject::new();
    let mut required: Vec<JsonValue> = Vec::new();

    for parameter in parameters {
        let value = match &parameter.description {
            Some(description) => {
                let mut schema = parameter.schema.clone();
                schema.insert("description".into(), JsonValue::String(description.clone()));
                JsonValue::Object(schema)
            }
            None => JsonValue::Object(parameter.schema.clone()),
        };
        properties.insert(parameter.name.clone(), value);
        if parameter.required {
            required.push(JsonValue::String(parameter.name.clone()));
        }
    }

    if let Some(request_body) = request_body {
        properties.insert(
            "body".into(),
            JsonValue::Object(request_body.schema.clone()),
        );
        if request_body.required {
            required.push(JsonValue::String("body".into()));
        }
    }

    let mut schema = JsonObject::new();
    schema.insert("type".into(), JsonValue::String("object".into()));
    schema.insert("properties".into(), JsonValue::Object(properties));
    if !required.is_empty() {
        schema.insert("required".into(), JsonValue::Array(required));
    }
    schema
}

/// Resolves a single `$ref` node one hop; returns the node unchanged otherwise.
pub fn deref(document: &JsonValue, node: &JsonObject) -> JsonValue {
    let Some(JsonValue::String(reference)) = node.get("$ref") else {
        return JsonValue::Object(node.clone());
    };
    resolve_ref(document, reference).unwrap_or_else(|| JsonValue::Object(JsonObject::new()))
}

/// Deeply resolves local `$ref` pointers in a JSON Schema, truncating `$ref` cycles and
/// over-deep nesting so the result stays finite and serializable.
pub fn deref_schema(document: &JsonValue, node: &JsonValue) -> JsonValue {
    deref_schema_inner(document, node, 0, &Vec::new())
}

fn deref_schema_inner(
    document: &JsonValue,
    node: &JsonValue,
    depth: usize,
    seen: &Vec<String>,
) -> JsonValue {
    if let JsonValue::Array(items) = node {
        return JsonValue::Array(
            items
                .iter()
                .map(|item| deref_schema_inner(document, item, depth + 1, seen))
                .collect(),
        );
    }
    let JsonValue::Object(object) = node else {
        return node.clone();
    };
    if depth > MAX_DEREF_DEPTH {
        return JsonValue::Object(JsonObject::new());
    }
    if let Some(JsonValue::String(reference)) = object.get("$ref") {
        if seen.iter().any(|entry| entry == reference) {
            return JsonValue::Object(JsonObject::new());
        }
        let Some(target) = resolve_ref(document, reference) else {
            return JsonValue::Object(JsonObject::new());
        };
        let mut next = seen.clone();
        next.push(reference.clone());
        return deref_schema_inner(document, &target, depth + 1, &next);
    }

    let mut result = JsonObject::new();
    for (key, value) in object {
        if key == "default" || key == "example" {
            result.insert(key.clone(), value.clone());
        } else if matches!(
            key.as_str(),
            "properties" | "patternProperties" | "$defs" | "definitions"
        ) && value.is_object()
        {
            let entries = value.as_object().expect("object");
            let projected: JsonObject = entries
                .iter()
                .map(|(name, schema)| {
                    (
                        name.clone(),
                        deref_schema_inner(document, schema, depth + 2, seen),
                    )
                })
                .collect();
            result.insert(key.clone(), JsonValue::Object(projected));
        } else {
            result.insert(
                key.clone(),
                deref_schema_inner(document, value, depth + 1, seen),
            );
        }
    }
    normalize_schema_type(&mut result);
    normalize_nullable(&mut result);
    normalize_schema_annotations(&mut result);
    JsonValue::Object(result)
}

/// Valid JSON Schema `type` values (draft 2020-12).
const VALID_JSON_SCHEMA_TYPES: [&str; 7] = [
    "string", "number", "integer", "boolean", "object", "array", "null",
];

/// Drops `type` values that are not valid JSON Schema types so one malformed operation cannot
/// make the whole connection's tool list invalid for strict providers.
fn normalize_schema_type(schema: &mut JsonObject) {
    match schema.get("type") {
        Some(JsonValue::String(value)) => {
            if !VALID_JSON_SCHEMA_TYPES.contains(&value.as_str()) {
                schema.shift_remove("type");
            }
        }
        Some(JsonValue::Array(entries)) => {
            let valid: Vec<JsonValue> = entries
                .iter()
                .filter(|entry| {
                    entry
                        .as_str()
                        .is_some_and(|entry| VALID_JSON_SCHEMA_TYPES.contains(&entry))
                })
                .cloned()
                .collect();
            if valid.is_empty() {
                schema.shift_remove("type");
            } else {
                schema.insert("type".into(), JsonValue::Array(valid));
            }
        }
        _ => {}
    }
}

/// Down-converts OpenAPI 3.0's `nullable: true` to draft 2020-12.
fn normalize_nullable(schema: &mut JsonObject) {
    if !schema.contains_key("nullable") {
        return;
    }
    let nullable = schema.get("nullable") == Some(&JsonValue::Bool(true));
    schema.shift_remove("nullable");
    if !nullable {
        return;
    }
    match schema.get("type").cloned() {
        Some(JsonValue::String(value)) => {
            if value != "null" {
                schema.insert(
                    "type".into(),
                    JsonValue::Array(vec![
                        JsonValue::String(value),
                        JsonValue::String("null".into()),
                    ]),
                );
            }
        }
        Some(JsonValue::Array(mut entries)) => {
            if !entries.iter().any(|entry| entry.as_str() == Some("null")) {
                entries.push(JsonValue::String("null".into()));
                schema.insert("type".into(), JsonValue::Array(entries));
            }
        }
        _ => {
            if let Some(JsonValue::Array(entries)) = schema.get("enum").cloned()
                && !entries.iter().any(JsonValue::is_null)
            {
                let mut entries = entries;
                entries.push(JsonValue::Null);
                schema.insert("enum".into(), JsonValue::Array(entries));
            }
        }
    }
}

/// Drops model-facing annotations that contradict the node's effective type.
fn normalize_schema_annotations(schema: &mut JsonObject) {
    let Some(type_value) = schema.get("type").cloned() else {
        return;
    };
    if !matches!(type_value, JsonValue::String(_) | JsonValue::Array(_)) {
        return;
    }
    for keyword in ["default", "example"] {
        if let Some(value) = schema.get(keyword)
            && !matches_schema_type(value, &type_value)
        {
            schema.shift_remove(keyword);
        }
    }
}

fn matches_schema_type(value: &JsonValue, type_value: &JsonValue) -> bool {
    let types: Vec<&str> = match type_value {
        JsonValue::String(entry) => vec![entry.as_str()],
        JsonValue::Array(entries) => entries.iter().filter_map(JsonValue::as_str).collect(),
        _ => return false,
    };
    types.iter().any(|entry| match *entry {
        "string" => value.is_string(),
        "number" => value.as_f64().is_some_and(f64::is_finite),
        "integer" => value.is_i64() || value.is_u64(),
        "boolean" => value.is_boolean(),
        "object" => value.is_object(),
        "array" => value.is_array(),
        "null" => value.is_null(),
        _ => false,
    })
}

/// Resolves a local JSON pointer ref (`#/components/...`) against the document.
fn resolve_ref(document: &JsonValue, reference: &str) -> Option<JsonValue> {
    let rest = reference.strip_prefix("#/")?;
    let mut current = document;
    for segment in rest.split('/') {
        let segment = segment.replace("~1", "/").replace("~0", "~");
        current = current.as_object()?.get(&segment)?;
    }
    Some(current.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn object(value: JsonValue) -> JsonObject {
        value.as_object().expect("object").clone()
    }

    fn parameter(name: &str, required: bool, description: Option<&str>) -> OpenApiParameter {
        OpenApiParameter {
            name: name.into(),
            location: ParameterLocation::Query,
            required,
            schema: object(json!({ "type": "string" })),
            description: description.map(str::to_string),
        }
    }

    #[test]
    fn builds_a_flat_input_schema_with_the_body_nested() {
        let schema = build_input_schema(
            &[
                parameter("id", true, Some("The id")),
                parameter("q", false, None),
            ],
            Some(&OpenApiRequestBody {
                required: true,
                content_type: "application/json".into(),
                schema: object(json!({ "type": "object" })),
            }),
        );
        assert_eq!(
            JsonValue::Object(schema),
            json!({
                "type": "object",
                "properties": {
                    "id": { "type": "string", "description": "The id" },
                    "q": { "type": "string" },
                    "body": { "type": "object" },
                },
                "required": ["id", "body"],
            })
        );
    }

    #[test]
    fn omits_required_when_nothing_is_required() {
        let schema = build_input_schema(&[parameter("q", false, None)], None);
        assert!(!schema.contains_key("required"));
    }

    #[test]
    fn dereferences_one_hop() {
        let document =
            json!({ "components": { "parameters": { "Id": { "in": "path", "name": "id" } } } });
        let node = object(json!({ "$ref": "#/components/parameters/Id" }));
        assert_eq!(
            deref(&document, &node),
            json!({ "in": "path", "name": "id" })
        );
    }

    #[test]
    fn returns_an_empty_object_for_an_unresolvable_ref() {
        let document = json!({});
        let node = object(json!({ "$ref": "#/components/parameters/Missing" }));
        assert_eq!(deref(&document, &node), json!({}));
    }

    #[test]
    fn unescapes_json_pointer_segments() {
        let document = json!({ "paths": { "/a~b/c": { "get": { "operationId": "x" } } } });
        let node = object(json!({ "$ref": "#/paths/~1a~0b~1c/get" }));
        assert_eq!(deref(&document, &node), json!({ "operationId": "x" }));
    }

    #[test]
    fn truncates_a_ref_cycle() {
        let document = json!({
            "components": { "schemas": { "Node": {
                "type": "object",
                "properties": { "child": { "$ref": "#/components/schemas/Node" } },
            } } }
        });
        let resolved = deref_schema(&document, &json!({ "$ref": "#/components/schemas/Node" }));
        assert_eq!(
            resolved,
            json!({ "type": "object", "properties": { "child": {} } })
        );
    }

    #[test]
    fn keeps_arrays_as_arrays() {
        let resolved = deref_schema(
            &json!({}),
            &json!({ "oneOf": [{ "type": "string" }, { "type": "number" }] }),
        );
        assert_eq!(
            resolved,
            json!({ "oneOf": [{ "type": "string" }, { "type": "number" }] })
        );
    }

    #[test]
    fn drops_a_type_that_is_not_a_json_schema_type() {
        let resolved = deref_schema(
            &json!({}),
            &json!({ "type": "PartialStartDate", "description": "kept" }),
        );
        assert_eq!(resolved, json!({ "description": "kept" }));
    }

    #[test]
    fn keeps_only_valid_entries_of_a_type_array() {
        let resolved = deref_schema(&json!({}), &json!({ "type": ["string", "Weird"] }));
        assert_eq!(resolved, json!({ "type": ["string"] }));
    }

    #[test]
    fn widens_a_nullable_type_instead_of_keeping_the_keyword() {
        let resolved = deref_schema(&json!({}), &json!({ "type": "string", "nullable": true }));
        assert_eq!(resolved, json!({ "type": ["string", "null"] }));
    }

    #[test]
    fn drops_nullable_when_there_is_no_type_to_widen() {
        let resolved = deref_schema(&json!({}), &json!({ "nullable": true }));
        assert_eq!(resolved, json!({}));
    }

    #[test]
    fn widens_a_nullable_enum() {
        let resolved = deref_schema(&json!({}), &json!({ "enum": ["a"], "nullable": true }));
        assert_eq!(resolved, json!({ "enum": ["a", null] }));
    }

    #[test]
    fn drops_annotations_that_contradict_the_type() {
        let resolved = deref_schema(
            &json!({}),
            &json!({ "type": "string", "default": 5, "example": "ok" }),
        );
        assert_eq!(resolved, json!({ "type": "string", "example": "ok" }));
    }

    #[test]
    fn keeps_property_names_that_are_themselves_keywords() {
        let resolved = deref_schema(
            &json!({}),
            &json!({ "type": "object", "properties": { "default": { "type": "string" } } }),
        );
        assert_eq!(
            resolved,
            json!({ "type": "object", "properties": { "default": { "type": "string" } } })
        );
    }

    #[test]
    fn truncates_beyond_the_maximum_depth() {
        let mut node = json!({ "type": "string" });
        for _ in 0..(MAX_DEREF_DEPTH + 2) {
            node = json!({ "type": "object", "items": node });
        }
        let resolved = deref_schema(&json!({}), &node);
        let text = resolved.to_string();
        assert!(text.contains("{}"), "{text}");
    }
}
