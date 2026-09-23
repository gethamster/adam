//! Port of eve's `test/runtime-subagent-registry.test.ts` ("createRuntimeSubagentRegistry").
//!
//! Prepared descriptors are compared through their JSON form, as eve's `toMatchObject` observes
//! them. eve's zod `SUBAGENT_TOOL_INPUT_SCHEMA.parse` is validation against the JSON Schema adam's
//! framework `agent` tool publishes.

use adam_definitions::source_ref::ModuleSourceRef;
use adam_runtime::subagent_registry::{
    CreateSubagentRegistryInput, create_prepared_runtime_subagent_tool,
    create_runtime_subagent_registry,
};
use adam_runtime::types::{ResolvedRuntimeDelegationNode, ResolvedRuntimeSubagentNode};
use adam_tools::tools::agent::subagent_tool_input_schema;
use serde_json::{Value, json};

/// eve's `createResolvedRuntimeSubagentNode`: a module-backed local subagent.
fn subagent(name: &str, description: &str) -> ResolvedRuntimeDelegationNode {
    let path = format!("subagents/{name}");
    ResolvedRuntimeDelegationNode::Subagent(ResolvedRuntimeSubagentNode {
        name: name.into(),
        node_id: path.clone(),
        description: Some(description.into()),
        dynamic: None,
        tool: None,
        source: ModuleSourceRef::new(path.clone(), path),
    })
}

/// eve's `SUBAGENT_TOOL_INPUT_SCHEMA` constant (the fields the test pins).
fn subagent_tool_input_schema_subset() -> Value {
    json!({
        "type": "object",
        "properties": {
            "agentId": {
                "type": ["string", "null"],
                "description": "The id of an existing agent from the <agents> list or a task receipt. A message to a busy agent steers it: its previous task is cancelled and the updated work runs in the same child session. Omit this field (or pass null or an empty string) to start a new agent.",
            },
            "message": {
                "type": "string",
                "description": "The message to send to the subagent. Provide all context the subagent needs to complete the task; the subagent does not see the parent's history.",
            },
        },
        "required": ["message"],
        "additionalProperties": false,
    })
}

/// eve's `toMatchObject`: every key of `expected` is present in `actual` with a matching value
/// (recursively for objects; arrays match element-wise).
fn assert_match_object(actual: &Value, expected: &Value) {
    match (actual, expected) {
        (Value::Object(actual), Value::Object(expected)) => {
            for (key, value) in expected {
                let Some(found) = actual.get(key) else {
                    panic!("missing key {key:?} in {actual:?}");
                };
                assert_match_object(found, value);
            }
        }
        (Value::Array(actual), Value::Array(expected)) => {
            assert_eq!(actual.len(), expected.len(), "{actual:?} vs {expected:?}");
            for (actual, expected) in actual.iter().zip(expected) {
                assert_match_object(actual, expected);
            }
        }
        _ => assert_eq!(actual, expected),
    }
}

#[test]
fn accepts_null_as_an_omitted_agent_id() {
    let schema = Value::Object(subagent_tool_input_schema());
    let input = json!({ "agentId": null, "message": "Investigate this" });
    assert!(jsonschema::is_valid(&schema, &input));
}

#[test]
fn lowers_local_subagent_inputs_into_serializable_model_visible_tools_with_a_uniform_messaging_schema()
 {
    let registry = create_runtime_subagent_registry(CreateSubagentRegistryInput {
        disabled_tool_names: &[],
        reserved_tool_names: &[],
        subagents: vec![
            subagent("researcher", "Investigate one task in depth."),
            subagent("reviewer", "Review one draft for clarity."),
        ],
    })
    .unwrap();

    let prepared = serde_json::to_value(&registry.prepared_tools).unwrap();
    assert_match_object(
        &prepared,
        &json!([
            {
                "description": "Investigate one task in depth.\n\nThis call starts a background task and returns a task receipt immediately.",
                "execution": "background",
                "inputSchema": subagent_tool_input_schema_subset(),
                "kind": "subagent",
                "logicalPath": "subagents/researcher",
                "name": "researcher",
                "nodeId": "subagents/researcher",
                "sourceId": "subagents/researcher",
            },
            {
                "description": "Review one draft for clarity.\n\nThis call starts a background task and returns a task receipt immediately.",
                "execution": "background",
                "inputSchema": subagent_tool_input_schema_subset(),
                "kind": "subagent",
                "logicalPath": "subagents/reviewer",
                "name": "reviewer",
                "nodeId": "subagents/reviewer",
                "sourceId": "subagents/reviewer",
            },
        ]),
    );
}

#[test]
fn rejects_subagent_names_that_collide_with_another_runtime_visible_tool() {
    let Err(error) = create_runtime_subagent_registry(CreateSubagentRegistryInput {
        disabled_tool_names: &[],
        reserved_tool_names: &["researcher".to_string()],
        subagents: vec![subagent("researcher", "Investigate one task in depth.")],
    }) else {
        panic!("the name collides with a reserved tool");
    };
    assert!(
        error
            .to_string()
            .contains("Subagent \"researcher\" collides with another runtime-visible tool name."),
        "{error}"
    );
}

#[test]
fn always_prepares_subagent_tools_for_background_execution() {
    let definition = subagent("researcher", "Investigate one task in depth.");
    let prepared =
        serde_json::to_value(create_prepared_runtime_subagent_tool(&definition, None).unwrap())
            .unwrap();
    assert_eq!(prepared["execution"], "background");
    assert_eq!(prepared["task"]["nodeId"], "subagents/researcher");
    assert!(
        prepared["task"]["workflowId"]
            .as_str()
            .unwrap()
            .contains("subagentToolExecuteWorkflow"),
        "{}",
        prepared["task"]
    );
    assert_eq!(prepared["task"].as_object().unwrap().len(), 2);
}
