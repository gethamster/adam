//! 1:1 port of eve's `public/tools/result.test.ts` ("toolResultFrom").
//!
//! eve registers the weather tool and Linear connection once in the `describe` body; the registry
//! is process-wide here too, so [`register_fixtures`] re-registers the same entries (a no-op after
//! the first call) at the top of every case. eve's `vi.spyOn(console, "warn")` becomes the warning
//! [`register_definition_source`] returns for its caller to log. The `MatchedToolResult<T>` /
//! `MatchedConnectionResult` type checks are the return types of [`tool_result_from`].

use std::sync::Arc;

use adam_protocol::RuntimeActionResult;
use serde_json::json;

use super::*;
use crate::connection::McpClientConnectionDefinition;
use crate::tool::{ToolExecuteFn, ToolOutcome};

fn tool_result(tool_name: &str, output: JsonValue, is_error: Option<bool>) -> RuntimeActionResult {
    let mut value = json!({
        "callId": "call_1",
        "kind": "tool-result",
        "output": output,
        "toolName": tool_name,
    });
    if let Some(is_error) = is_error {
        value["isError"] = json!(is_error);
    }
    serde_json::from_value(value).expect("a tool result")
}

fn subagent_result() -> RuntimeActionResult {
    serde_json::from_value(json!({
        "callId": "call_2",
        "kind": "subagent-result",
        "origin": "child",
        "outcome": {
            "kind": "terminal",
            "result": { "kind": "succeeded", "output": "done" },
            "usageDelta": {
                "cacheReadTokens": 0,
                "cacheWriteTokens": 0,
                "inputTokens": 0,
                "outputTokens": 0,
            },
        },
        "output": "done",
        "subagentName": "sub",
    }))
    .expect("a subagent result")
}

fn define_tool(description: &str, output: JsonValue) -> ToolDefinition {
    let execute: ToolExecuteFn = Arc::new(move |_input, _ctx| {
        let output = output.clone();
        Box::pin(async move { Ok(ToolOutcome::from(output)) })
    });
    ToolDefinition::new(description, Default::default(), execute)
}

fn define_mcp_client_connection(url: &str, description: &str) -> ConnectionDefinition {
    ConnectionDefinition::Mcp(McpClientConnectionDefinition {
        url: url.to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: description.to_string(),
        auth: None,
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}

fn weather_tool() -> ToolDefinition {
    define_tool(
        "Get the current weather for a city.",
        json!({ "city": "SF", "tempF": 72 }),
    )
}

fn linear_connection() -> ConnectionDefinition {
    define_mcp_client_connection("https://mcp.linear.app", "Linear")
}

fn register_fixtures() {
    assert_eq!(
        register_definition_source(
            "tool:Get the current weather for a city.",
            DefinitionSourceEntry::tool("get_weather", None),
        ),
        None
    );
    assert_eq!(
        register_definition_source(
            &linear_connection().definition_key().0,
            DefinitionSourceEntry::connection("linear", None),
        ),
        None
    );
}

/// eve: "matches an authored tool result and returns typed output".
#[test]
fn matches_an_authored_tool_result_and_returns_typed_output() {
    register_fixtures();
    let result: Option<MatchedToolResult> = tool_result_from(
        &tool_result("get_weather", json!({ "city": "SF", "tempF": 72 }), None),
        &weather_tool(),
    );
    assert_eq!(
        result,
        Some(MatchedToolResult {
            call_id: "call_1".into(),
            output: json!({ "city": "SF", "tempF": 72 }),
            tool_name: "get_weather".into(),
        })
    );
}

/// eve: "preserves structured output — not a JSON string".
#[test]
fn preserves_structured_output_not_a_json_string() {
    register_fixtures();
    let structured = json!({ "city": "SF", "tempF": 72, "nested": { "wind": "calm" } });
    let result = tool_result_from(
        &tool_result("get_weather", structured.clone(), None),
        &weather_tool(),
    )
    .expect("matched");
    assert!(result.output.is_object());
    assert_eq!(result.output, structured);
}

/// eve: "returns undefined when tool name does not match".
#[test]
fn returns_undefined_when_tool_name_does_not_match() {
    register_fixtures();
    assert_eq!(
        tool_result_from(&tool_result("other_tool", json!({}), None), &weather_tool()),
        None
    );
}

/// eve: "returns undefined when definition key was never registered".
#[test]
fn returns_undefined_when_definition_key_was_never_registered() {
    let unregistered = define_tool(
        "A tool whose key was never registered by resolution.",
        json!({}),
    );
    assert_eq!(
        tool_result_from(&tool_result("unregistered", json!({}), None), &unregistered),
        None
    );
}

/// eve: "returns undefined when result is not a tool-result".
#[test]
fn returns_undefined_when_result_is_not_a_tool_result() {
    register_fixtures();
    assert_eq!(tool_result_from(&subagent_result(), &weather_tool()), None);
}

/// eve: "returns undefined when isError is true".
#[test]
fn returns_undefined_when_is_error_is_true() {
    register_fixtures();
    assert_eq!(
        tool_result_from(
            &tool_result("get_weather", json!("something failed"), Some(true)),
            &weather_tool(),
        ),
        None
    );
}

/// eve: "works across module instances — key matches even without object identity".
#[test]
fn works_across_module_instances_key_matches_even_without_object_identity() {
    register_fixtures();
    let copy = define_tool(
        "Get the current weather for a city.",
        json!({ "city": "NY", "tempF": 65 }),
    );
    let result = tool_result_from(
        &tool_result("get_weather", json!({ "city": "NY", "tempF": 65 }), None),
        &copy,
    )
    .expect("matched");
    assert_eq!(result.output, json!({ "city": "NY", "tempF": 65 }));
}

/// eve: "uses source-derived keys to distinguish tools with the same description".
#[test]
fn uses_source_derived_keys_to_distinguish_tools_with_the_same_description() {
    let first = stamp_definition_key(
        define_tool("Run the shared action.", json!({ "source": "first" })),
        "tool-source:first-source",
    );
    let second = stamp_definition_key(
        define_tool("Run the shared action.", json!({ "source": "second" })),
        "tool-source:second-source",
    );
    let warnings: Vec<String> = [
        register_definition_source(
            "tool-source:first-source",
            DefinitionSourceEntry::tool("first_tool", Some("tools/first.ts".into())),
        ),
        register_definition_source(
            "tool-source:second-source",
            DefinitionSourceEntry::tool("second_tool", Some("tools/second.ts".into())),
        ),
        register_definition_source(
            "tool:Run the shared action.",
            DefinitionSourceEntry::tool("first_tool", Some("tools/first.ts".into())),
        ),
        register_definition_source(
            "tool:Run the shared action.",
            DefinitionSourceEntry::tool("second_tool", Some("tools/second.ts".into())),
        ),
    ]
    .into_iter()
    .flatten()
    .collect();

    assert_eq!(warnings.len(), 1);
    assert!(warnings[0].contains(
        "eve could not assign a unique toolResultFrom identity for \"tool:Run the shared action.\""
    ));
    assert!(warnings[0].contains(
        "Conflicting definitions: tool \"first_tool\" from \"tools/first.ts\" and tool \"second_tool\" from \"tools/second.ts\"."
    ));
    assert_eq!(
        tool_result_from(
            &tool_result("first_tool", json!({ "source": "first" }), None),
            &first,
        ),
        Some(MatchedToolResult {
            call_id: "call_1".into(),
            output: json!({ "source": "first" }),
            tool_name: "first_tool".into(),
        })
    );
    assert_eq!(
        tool_result_from(
            &tool_result("first_tool", json!({ "source": "first" }), None),
            &second,
        ),
        None
    );
}

/// eve: "does not use a colliding description fallback to narrow the wrong tool".
#[test]
fn does_not_use_a_colliding_description_fallback_to_narrow_the_wrong_tool() {
    let copy = define_tool("Run the fallback action.", json!({ "source": "copy" }));
    let warnings: Vec<String> = [
        register_definition_source(
            "tool:Run the fallback action.",
            DefinitionSourceEntry::tool("first_tool", Some("tools/first.ts".into())),
        ),
        register_definition_source(
            "tool:Run the fallback action.",
            DefinitionSourceEntry::tool("second_tool", Some("tools/second.ts".into())),
        ),
    ]
    .into_iter()
    .flatten()
    .collect();

    assert_eq!(warnings.len(), 1);
    assert_eq!(
        tool_result_from(
            &tool_result("first_tool", json!({ "source": "first" }), None),
            &copy,
        ),
        None
    );
}

/// eve: "matches a connection tool result with qualified name".
#[test]
fn matches_a_connection_tool_result_with_qualified_name() {
    register_fixtures();
    let result: Option<MatchedConnectionResult> = tool_result_from(
        &tool_result("linear__list_issues", json!([{ "id": 1 }]), None),
        &linear_connection(),
    );
    assert_eq!(
        result,
        Some(MatchedConnectionResult {
            call_id: "call_1".into(),
            connection_tool_name: "list_issues".into(),
            output: json!([{ "id": 1 }]),
            tool_name: "linear__list_issues".into(),
        })
    );
}

/// eve: "returns undefined when connection prefix does not match".
#[test]
fn returns_undefined_when_connection_prefix_does_not_match() {
    register_fixtures();
    assert_eq!(
        tool_result_from(
            &tool_result("github__list_repos", json!([]), None),
            &linear_connection(),
        ),
        None
    );
}

/// eve: "uses source-derived keys to distinguish connections with the same URL".
#[test]
fn uses_source_derived_keys_to_distinguish_connections_with_the_same_url() {
    let first = stamp_definition_key(
        define_mcp_client_connection("https://mcp.example.test", "First"),
        "connection-source:first-source",
    );
    let second = stamp_definition_key(
        define_mcp_client_connection("https://mcp.example.test", "Second"),
        "connection-source:second-source",
    );
    let warnings: Vec<String> = [
        register_definition_source(
            "connection-source:first-source",
            DefinitionSourceEntry::connection("first", Some("connections/first.ts".into())),
        ),
        register_definition_source(
            "connection-source:second-source",
            DefinitionSourceEntry::connection("second", Some("connections/second.ts".into())),
        ),
        register_definition_source(
            "connection:https://mcp.example.test",
            DefinitionSourceEntry::connection("first", Some("connections/first.ts".into())),
        ),
        register_definition_source(
            "connection:https://mcp.example.test",
            DefinitionSourceEntry::connection("second", Some("connections/second.ts".into())),
        ),
    ]
    .into_iter()
    .flatten()
    .collect();

    assert_eq!(warnings.len(), 1);
    assert!(warnings[0].contains(
        "eve could not assign a unique toolResultFrom identity for \"connection:https://mcp.example.test\""
    ));
    assert!(warnings[0].contains(
        "Conflicting definitions: connection \"first\" from \"connections/first.ts\" and connection \"second\" from \"connections/second.ts\"."
    ));
    assert_eq!(
        tool_result_from(&tool_result("first__search", json!([]), None), &first),
        Some(MatchedConnectionResult {
            call_id: "call_1".into(),
            connection_tool_name: "search".into(),
            output: json!([]),
            tool_name: "first__search".into(),
        })
    );
    assert_eq!(
        tool_result_from(&tool_result("first__search", json!([]), None), &second),
        None
    );
}
