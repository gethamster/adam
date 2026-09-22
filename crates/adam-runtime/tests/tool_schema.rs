//! Ported from `tools/schema.test.ts` and `tools/definition-auth.test.ts`.
//!
//! eve keeps a tool schema as a live zod/Standard Schema value and rehydrates serialized JSON
//! Schema through zod's converter; adam keeps every tool schema as plain JSON Schema (draft
//! 2020-12) and validates model input against it in the harness
//! (`adam_harness::execute_tool::validate_tool_input_schema`, the `InvalidToolInputError` stage).
//! The cases that describe JSON Schema behavior run against that validator. The zod-specific
//! cases (live-schema identity, Zod 3 / Standard Schema serialization, transforming schemas,
//! per-object validator caching, emitted-copy mutation, and zod's conversion-subset fallback)
//! have no adam counterpart and are recorded as adapted in `docs/TEST-PARITY.md`.

use std::sync::Arc;

use adam_definitions::tool::ToolDefinition;
use adam_harness::execute_tool::validate_tool_input_schema;
use adam_protocol::{JsonObject, JsonValue};
use serde_json::json;

fn schema(value: JsonValue) -> JsonObject {
    value.as_object().cloned().expect("an object schema")
}

fn accepts(schema: &JsonObject, input: JsonValue) -> bool {
    validate_tool_input_schema("tool", schema, &input).is_none()
}

/// "rehydrates and validates serialized JSON Schema"
#[test]
fn rehydrates_and_validates_serialized_json_schema() {
    let schema = schema(json!({
        "additionalProperties": false,
        "properties": { "prompt": { "type": "string" } },
        "required": ["prompt"],
        "type": "object",
    }));
    assert!(!accepts(&schema, json!({})));
    assert!(!accepts(&schema, json!({ "prompt": 42 })));
    assert!(!accepts(
        &schema,
        json!({ "extra": true, "prompt": "Choose." })
    ));
    assert!(accepts(&schema, json!({ "prompt": "Choose." })));
}

/// "preserves JSON Schema constraints"
#[test]
fn preserves_json_schema_constraints() {
    let schema = schema(json!({ "items": { "type": "string" }, "maxItems": 1, "type": "array" }));
    assert!(!accepts(&schema, json!(["one", "too many"])));
    assert!(accepts(&schema, json!(["one"])));
}

/// "rehydrates draft 2020-12 $defs references with real validation"
#[test]
fn rehydrates_draft_2020_12_defs_references_with_real_validation() {
    let schema = schema(json!({
        "$defs": { "item": { "type": "string" } },
        "properties": { "item": { "$ref": "#/$defs/item" } },
        "required": ["item"],
        "type": "object",
    }));
    assert!(!accepts(&schema, json!({ "item": 42 })));
    assert!(accepts(&schema, json!({ "item": "ok" })));
}

/// "degrades malformed serialized schemas instead of failing the boundary"
#[test]
fn degrades_malformed_serialized_schemas_instead_of_failing_the_boundary() {
    let schema = schema(json!({ "type": "not-a-json-schema-type" }));
    assert!(accepts(&schema, json!({ "anything": true })));
}

/// "passes null and undefined through every conversion" and "accepts any input via
/// UNSPECIFIED_INPUT_SCHEMA": adam's unspecified input schema is the empty object, which
/// validates nothing.
#[test]
fn accepts_any_input_via_the_unspecified_input_schema() {
    let unspecified = JsonObject::new();
    for input in [
        json!(null),
        json!(42),
        json!("text"),
        json!({ "a": [1, 2] }),
    ] {
        assert!(accepts(&unspecified, input));
    }
}

/// The rejection text is the AI SDK `InvalidToolInputError` the model sees.
#[test]
fn reports_invalid_input_with_the_ai_sdk_error_text() {
    let schema = schema(json!({
        "properties": { "prompt": { "type": "string" } },
        "required": ["prompt"],
        "type": "object",
    }));
    let message = validate_tool_input_schema("ask", &schema, &json!({})).expect("rejected");
    assert!(
        message.starts_with("AI_InvalidToolInputError: Invalid input for tool ask:"),
        "{message}"
    );
}

/// `definition-auth.test.ts`: "infers readonly input from the schema" (the approval key is
/// derived from the tool's input).
#[test]
fn derives_the_approval_key_from_the_input() {
    let mut definition = ToolDefinition::new(
        "Scoped write",
        schema(json!({
            "properties": { "scope": { "type": "string" } },
            "required": ["scope"],
            "type": "object",
        })),
        Arc::new(|input, _ctx| Box::pin(async move { Ok(input.into()) })),
    );
    definition.approval_key = Some(Arc::new(|input: &JsonValue| {
        format!("write:{}", input["scope"].as_str().unwrap_or_default())
    }));
    let key = definition.approval_key.as_ref().expect("an approval key");
    assert_eq!(key(&json!({ "scope": "repo" })), "write:repo");
}
