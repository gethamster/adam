//! Stable model-facing schemas do not depend on connection names or listed tools.
use super::{execution::execute_connection_tool, search_connection_tools};
use adam_definitions::{
    BoxError, BoxFuture,
    durable_callbacks::{LiveDurableDynamicLabelCallbacks, StampedDurableDynamicCallback},
    tool::{ToolDefinition, ToolLabel, ToolModelOutput},
};
use adam_protocol::{JsonObject, JsonValue};
use serde_json::json;
use std::sync::Arc;
fn object(value: serde_json::Value) -> JsonObject {
    value.as_object().unwrap().clone()
}
pub(super) fn search_definition() -> ToolDefinition {
    let mut definition = ToolDefinition::new(
        concat!(
            "Find tools in your connected services (MCP servers and OpenAPI APIs). ",
            "Returns each matching tool's connection, name, description, and TypeScript signature. ",
            "Omit `query` to list a connection's tools. Call a found tool with connection_execute. ",
            "Prefer connected services over web search or general knowledge when a request relates to them."
        ),
        object(json!({"type":"object","properties":{
        "query":{"type":"string","description":"Words describing the capability. Omit to list every tool."},
        "connection":{"type":"string","description":"Only search this connection."},
        "signIn":{"type":"boolean","description":"Start sign-in for the one named connection if its tools require it."},
        "limit":{"type":"integer","minimum":1,"maximum":50,"description":"Maximum results. Defaults to 10."},
        "offset":{"type":"integer","minimum":0,"description":"Results to skip, for paging."}
    },"additionalProperties":false})),
        Arc::new(|input, _| Box::pin(search_connection_tools(input))),
    );
    label(&mut definition, search_label);
    definition
}
pub(super) fn execute_definition() -> ToolDefinition {
    let mut definition = ToolDefinition::new(
        concat!(
            "Call one tool from a connected service and return its result. ",
            "Use the exact `connection` and `tool` names returned by connection_search, ",
            "and pass `input` matching the tool's signature."
        ),
        object(json!({"type":"object","properties":{
        "connection":{"type":"string","description":"Connection name from connection_search."},
        "tool":{"type":"string","description":"Exact tool name from connection_search."},
        "input":{"type":"object","description":"Arguments matching the tool's signature. Defaults to {}."}
    },"required":["connection","tool"],"additionalProperties":false})),
        Arc::new(|input, ctx| Box::pin(execute_connection_tool(input, ctx))),
    );
    definition.approval_target = Some(adam_definitions::approval::ApprovalTarget::ConnectionTool);
    label(&mut definition, execute_label);
    definition.to_model_output = Some(Arc::new(|output| {
        Box::pin(async move {
            Ok(crate::connection_result::connection_tool_model_output(
                &output,
            ))
        })
    }));
    let callback: ModelCallback = Arc::new(|_, output| {
        Box::pin(async move {
            Ok(crate::connection_result::connection_tool_model_output(
                &output,
            ))
        })
    });
    definition
        .durable_callbacks
        .as_mut()
        .unwrap()
        .to_model_output = Some(StampedDurableDynamicCallback::new(
        callback,
        JsonObject::new(),
    ));
    definition
}
type ModelCallback = Arc<
    dyn Fn(JsonObject, JsonValue) -> BoxFuture<'static, Result<ToolModelOutput, BoxError>>
        + Send
        + Sync,
>;
type LabelCallback = Arc<dyn Fn(JsonObject, &JsonValue) -> String + Send + Sync>;
fn label(definition: &mut ToolDefinition, render: fn(&JsonValue) -> String) {
    definition.label = Some(ToolLabel {
        start: Some(Arc::new(render)),
        ..Default::default()
    });
    let callback: LabelCallback = Arc::new(move |_, input| render(input));
    definition.durable_callbacks.as_mut().unwrap().label = Some(LiveDurableDynamicLabelCallbacks {
        start: Some(StampedDurableDynamicCallback::new(
            callback,
            JsonObject::new(),
        )),
        ..Default::default()
    });
}
fn execute_label(input: &JsonValue) -> String {
    super::execution::read_target(input)
        .map_or_else(|| "connection_execute".into(), |t| t.qualified_name())
}
fn search_label(input: &JsonValue) -> String {
    let Some(connection) = input
        .get("connection")
        .and_then(JsonValue::as_str)
        .filter(|n| !n.is_empty())
    else {
        return "Search connected tools".into();
    };
    if input.get("signIn").and_then(JsonValue::as_bool) == Some(true) {
        format!("Connect {connection}")
    } else {
        format!("Search {connection} tools")
    }
}
