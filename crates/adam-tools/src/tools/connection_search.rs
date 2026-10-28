//! Dynamic connection tool discovery (`tools/framework/connection-search.ts`,
//! `execution/tools/connection-search.ts`).

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use adam_context::{context_key, get_context, load_context};
use adam_definitions::approval::{
    ApprovalContext, ApprovalResponseContext, ApprovalResponseDecision, ApprovalStatus,
};
use adam_definitions::authorization::{AuthorizationChallenge, AuthorizationSignal};
use adam_definitions::connection::{ConnectionAuthError, ConnectionToolMetadata};
use adam_definitions::durable_callbacks::{
    LiveDurableDynamicToolCallbacks, StampedDurableDynamicCallback,
};
use adam_definitions::dynamic::{DynamicDefinition, DynamicEvent, DynamicResolver};
use adam_definitions::tool::{
    DynamicToolResult, ToolContext, ToolDefinition, ToolError, ToolModelOutput, ToolOutcome,
};
use adam_definitions::{BoxError, BoxFuture};
use adam_protocol::{JsonObject, JsonValue};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::connections::{
    CONNECTION_REGISTRY_KEY, ConnectionRegistryAccess, ConnectionSummary, ConnectionToolCall,
    ConnectionToolError,
};
use crate::schema::{
    array, boolean, described, loose_object, number, optional, required, schema_object,
    strict_object, string,
};
use crate::{parse_input, to_output};

pub fn connection_search_input_schema() -> JsonObject {
    schema_object(strict_object(&[
        optional(
            "connection",
            described(
                string(),
                "Optional: limit search to a specific connection name.",
            ),
        ),
        required(
            "keywords",
            described(
                string(),
                "Search keywords and expanded aliases. Distill intent into keywords; avoid stop words like 'a', 'the', 'in'.",
            ),
        ),
        optional(
            "limit",
            described(number(), "Max results to return. Default 10."),
        ),
    ]))
}

pub fn connection_search_output_schema() -> JsonObject {
    schema_object(array(strict_object(&[
        required("connection", string()),
        required("description", string()),
        optional("error", string()),
        optional("inputSchema", loose_object(&[])),
        optional("needsAuthorization", boolean()),
        optional("outputSchema", loose_object(&[])),
        optional("qualifiedName", string()),
        optional("tool", string()),
    ])))
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ConnectionSearchInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection: Option<String>,
    pub keywords: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<f64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectionSearchResultItem {
    pub connection: String,
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_schema: Option<JsonObject>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub needs_authorization: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<JsonObject>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub qualified_name: Option<String>,
}

context_key!(
    /// Durable context key for connection search results, so the resolver can find discovered
    /// tools without relying on model-facing tool result history.
    pub static CONNECTION_SEARCH_RESULTS_KEY: Vec<ConnectionSearchResultItem> = "eve.connectionSearchResults"
);

/// Builds the qualified tool name for a connection tool.
pub fn qualified_connection_tool_name(connection_name: &str, tool_name: &str) -> String {
    format!("{connection_name}__{tool_name}")
}

fn tokenize(text: &str) -> Vec<String> {
    text.to_lowercase()
        .split(|c: char| c.is_whitespace() || matches!(c, '_' | '-' | '.' | '/'))
        .filter(|token| token.len() > 1)
        .map(str::to_string)
        .collect()
}

fn score_match(query_tokens: &[String], tool: &ConnectionToolMetadata) -> u32 {
    let name_tokens = tokenize(&tool.name);
    let desc_tokens = tokenize(&tool.description);
    let mut score = 0;
    for qt in query_tokens {
        for nt in &name_tokens {
            if nt.contains(qt.as_str()) || qt.contains(nt.as_str()) {
                score += 3;
            }
        }
        for dt in &desc_tokens {
            if dt.contains(qt.as_str()) || qt.contains(dt.as_str()) {
                score += 1;
            }
        }
    }
    score
}

fn registry() -> Result<Option<Arc<dyn ConnectionRegistryAccess>>, ToolError> {
    get_context(&CONNECTION_REGISTRY_KEY).map_err(|error| ToolError::message(error.to_string()))
}

fn failure(
    connection: &ConnectionSummary,
    error: Option<String>,
    needs_authorization: bool,
) -> ConnectionSearchResultItem {
    ConnectionSearchResultItem {
        connection: connection.connection_name.clone(),
        description: connection.description.clone(),
        error,
        input_schema: None,
        needs_authorization: needs_authorization.then_some(true),
        output_schema: None,
        tool: None,
        qualified_name: None,
    }
}

/// Searches connection tools by keywords; discovered tools become directly callable on the next
/// step. Returns an authorization signal when a connection needs sign-in first.
pub async fn execute_connection_search(
    input: &ConnectionSearchInput,
) -> Result<ToolOutcome, ToolError> {
    let Some(registry) = registry()? else {
        return Ok(ToolOutcome::Value(json!([])));
    };
    let limit = input.limit.unwrap_or(10.0).max(0.0) as usize;
    let query_tokens = tokenize(&input.keywords);
    let all_connections = registry.connections();
    let target_connections: Vec<ConnectionSummary> = match input.connection.as_deref() {
        Some(name) if !name.is_empty() => all_connections
            .iter()
            .filter(|connection| connection.connection_name == name)
            .cloned()
            .collect(),
        _ => all_connections.clone(),
    };
    if let Some(name) = input.connection.as_deref().filter(|name| !name.is_empty())
        && target_connections.is_empty()
    {
        return Err(ToolError::message(format!(
            "Connection \"{name}\" is not registered. Available connections: {}.",
            registry.connection_names().join(", ")
        )));
    }
    // Connections whose pending sign-in callback was completed (a fresh token minted) this call.
    // An immediate re-`Required` for one of these is the service rejecting that token, not a
    // fresh authorization need, so it fails terminally instead of issuing another challenge.
    let mut just_authorized: HashSet<String> = HashSet::new();
    for connection in &target_connections {
        let completed = registry
            .complete_pending_authorization(&connection.connection_name)
            .await
            .map_err(|error| ToolError::message(error.to_string()))?;
        if completed {
            just_authorized.insert(connection.connection_name.clone());
        }
    }
    let mut results: Vec<(ConnectionSearchResultItem, u32)> = Vec::new();
    let mut failed: Vec<ConnectionSearchResultItem> = Vec::new();
    let mut auth_challenges: Vec<AuthorizationChallenge> = Vec::new();
    for connection in &target_connections {
        let tools = match registry.tool_metadata(&connection.connection_name).await {
            Ok(tools) => tools,
            Err(ConnectionToolError::Authorization(ConnectionAuthError::Required(_))) => {
                if just_authorized.contains(&connection.connection_name) {
                    failed.push(failure(
                        connection,
                        Some(format!(
                            "Authorization for \"{}\" failed: the service rejected the token immediately after authorization.",
                            connection.connection_name
                        )),
                        false,
                    ));
                    continue;
                }
                match registry
                    .start_authorization(&connection.connection_name)
                    .await
                {
                    Some(Ok(started)) => {
                        auth_challenges.extend(started.challenges);
                        failed.push(failure(connection, None, true));
                    }
                    Some(Err(error)) => {
                        tracing::warn!(connection = %connection.connection_name, %error, "connection authorization failed");
                        let message = match &error {
                            ConnectionAuthError::Failed(failed_error) => {
                                failed_error.message.clone()
                            }
                            other => format!(
                                "Failed to start authorization for \"{}\": {other}",
                                connection.connection_name
                            ),
                        };
                        failed.push(failure(connection, Some(message), false));
                    }
                    None => failed.push(failure(connection, None, true)),
                }
                continue;
            }
            Err(ConnectionToolError::Authorization(ConnectionAuthError::Failed(error))) => {
                tracing::warn!(connection = %connection.connection_name, reason = ?error.reason, retryable = error.retryable, "connection authorization failed");
                failed.push(failure(
                    connection,
                    Some(format!(
                        "Authorization failed for {}: {}",
                        connection.connection_name, error.message
                    )),
                    false,
                ));
                continue;
            }
            Err(ConnectionToolError::Authorization(ConnectionAuthError::Other(message))) => {
                failed.push(failure(
                    connection,
                    Some(format!(
                        "Failed to load tools for \"{}\": {message}",
                        connection.connection_name
                    )),
                    false,
                ));
                continue;
            }
            Err(ConnectionToolError::Other(error)) => {
                tracing::warn!(connection = %connection.connection_name, %error, "failed to load connection tools");
                failed.push(failure(
                    connection,
                    Some(format!(
                        "Failed to load tools for \"{}\": {error}",
                        connection.connection_name
                    )),
                    false,
                ));
                continue;
            }
        };
        for tool in tools {
            let score = score_match(&query_tokens, &tool);
            if score > 0 {
                results.push((
                    ConnectionSearchResultItem {
                        connection: connection.connection_name.clone(),
                        description: tool.description.clone(),
                        error: None,
                        input_schema: Some(tool.input_schema.clone()),
                        needs_authorization: None,
                        output_schema: tool.output_schema.clone(),
                        qualified_name: Some(qualified_connection_tool_name(
                            &connection.connection_name,
                            &tool.name,
                        )),
                        tool: Some(tool.name.clone()),
                    },
                    score,
                ));
            }
        }
    }
    if !auth_challenges.is_empty() {
        return Ok(ToolOutcome::Authorization(AuthorizationSignal::new(
            auth_challenges,
        )));
    }
    let terminal_failures: Vec<&ConnectionSearchResultItem> =
        failed.iter().filter(|item| item.error.is_some()).collect();
    if !target_connections.is_empty() && terminal_failures.len() == target_connections.len() {
        return Err(ToolError::message(
            terminal_failures
                .iter()
                .filter_map(|item| item.error.clone())
                .collect::<Vec<_>>()
                .join("\n"),
        ));
    }
    results.sort_by_key(|(_, score)| std::cmp::Reverse(*score));
    let matched: Vec<ConnectionSearchResultItem> = results
        .into_iter()
        .take(limit)
        .map(|(item, _)| item)
        .collect();
    if !matched.is_empty() {
        let mut all_results = matched.clone();
        all_results.extend(failed);
        let ctx = load_context().map_err(|error| ToolError::message(error.to_string()))?;
        let mut guard = ctx.lock();
        guard.update(&CONNECTION_SEARCH_RESULTS_KEY, |existing| {
            let mut merged: indexmap::IndexMap<String, ConnectionSearchResultItem> = existing
                .into_iter()
                .flatten()
                .map(|item| {
                    (
                        item.qualified_name.clone().unwrap_or_default(),
                        item.clone(),
                    )
                })
                .collect();
            for item in &matched {
                if let Some(name) = &item.qualified_name {
                    merged.insert(name.clone(), item.clone());
                }
            }
            merged.into_values().collect()
        });
        return Ok(ToolOutcome::Value(to_output(&all_results)?));
    }
    let summaries: Vec<ConnectionSearchResultItem> = target_connections
        .iter()
        .map(|connection| {
            failed
                .iter()
                .find(|item| item.connection == connection.connection_name)
                .cloned()
                .unwrap_or_else(|| failure(connection, None, false))
        })
        .collect();
    Ok(ToolOutcome::Value(to_output(&summaries)?))
}

/// Closure persisted for a discovered connection tool.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscoveredToolClosure {
    pub connection_name: String,
    pub tool_name: String,
    /// The connection's resolved instance identity when this tool was discovered, so a replay
    /// can detect that the connection since resolved to a different instance.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_id: Option<String>,
}

fn read_discovered_tool_closure(closure: &JsonObject) -> Result<DiscoveredToolClosure, ToolError> {
    serde_json::from_value(JsonValue::Object(closure.clone()))
        .map_err(|_| ToolError::message("Discovered connection tool callback metadata is invalid."))
}

/// Executes a discovered connection tool, routing authorization failures into a signal.
pub async fn execute_discovered_connection_tool(
    closure: &JsonObject,
    input: JsonValue,
    ctx: Arc<dyn ToolContext>,
) -> Result<ToolOutcome, ToolError> {
    let closure = read_discovered_tool_closure(closure)?;
    let registry = registry()?.ok_or_else(|| {
        ToolError::message("Connection registry is unavailable while replaying a discovered tool.")
    })?;
    if let Some(instance_id) = &closure.instance_id {
        let current_instance_id = registry
            .connections()
            .into_iter()
            .find(|connection| connection.connection_name == closure.connection_name)
            .and_then(|connection| connection.instance_id);
        if current_instance_id.as_deref() != Some(instance_id.as_str()) {
            return Err(ToolError::message(
                "The connection for this tool call changed or is unavailable. Request a new tool call and approval.",
            ));
        }
    }
    registry
        .complete_pending_authorization(&closure.connection_name)
        .await
        .map_err(|error| ToolError::message(error.to_string()))?;
    match registry
        .execute_tool(
            &closure.connection_name,
            &closure.tool_name,
            input,
            ConnectionToolCall {
                abort: ctx.abort().clone(),
                call_id: ctx.call_id().to_string(),
            },
        )
        .await
    {
        Ok(value) => Ok(ToolOutcome::Value(value)),
        Err(ConnectionToolError::Authorization(ConnectionAuthError::Required(required))) => {
            match registry.start_authorization(&closure.connection_name).await {
                Some(Ok(started)) => Ok(ToolOutcome::Authorization(AuthorizationSignal::new(
                    started.challenges,
                ))),
                Some(Err(error)) => Err(ToolError::Authorization(error)),
                None => Err(ToolError::Authorization(ConnectionAuthError::Required(
                    required,
                ))),
            }
        }
        Err(ConnectionToolError::Authorization(error)) => Err(ToolError::Authorization(error)),
        Err(ConnectionToolError::Other(error)) => Err(ToolError::Other(error)),
    }
}

/// Projects a discovered MCP result without changing the action/channel payload. The stamped
/// callback retains content-only projection even if its connection disappears during replay.
pub async fn discovered_connection_tool_model_output(
    closure: &JsonObject,
    output: JsonValue,
) -> Result<ToolModelOutput, ToolError> {
    let closure = read_discovered_tool_closure(closure)?;
    let projected = registry()?.and_then(|registry| {
        registry.to_model_output(&closure.connection_name, &closure.tool_name, &output)
    });
    Ok(projected.unwrap_or_else(|| crate::connections::mcp_result_model_output(&output)))
}

/// Exact harness replay callback type, including its boxed error (not ToolError).
pub type DiscoveredToolModelOutputCallback = Arc<
    dyn Fn(
            JsonObject,
            JsonValue,
        ) -> adam_definitions::BoxFuture<'static, Result<ToolModelOutput, BoxError>>
        + Send
        + Sync,
>;

/// The durable execute callback type for connection search.
/// `(closure, input, ctx) -> outcome`: the same shape as the harness's `DurableExecuteCallback`,
/// which is what the replayed tool downcasts the registered callback to. A narrower closure type
/// registers fine but can never be looked up again ("cannot replay its execute callback").
pub type ConnectionSearchExecuteCallback = Arc<
    dyn Fn(
            JsonObject,
            JsonValue,
            Arc<dyn ToolContext>,
        ) -> adam_definitions::BoxFuture<'static, Result<ToolOutcome, ToolError>>
        + Send
        + Sync,
>;
/// The durable execute callback type for discovered tools.
pub type DiscoveredToolExecuteCallback = Arc<
    dyn Fn(
            JsonObject,
            JsonValue,
            Arc<dyn ToolContext>,
        ) -> adam_definitions::BoxFuture<'static, Result<ToolOutcome, ToolError>>
        + Send
        + Sync,
>;
// Match the harness replay ABI exactly before erasing callbacks into Any. The
// authored one-context policies are live definitions, not durable callback signatures.
type DiscoveredToolApprovalRequestCallback = Arc<
    dyn Fn(JsonObject, ApprovalContext) -> BoxFuture<'static, Result<ApprovalStatus, BoxError>>
        + Send
        + Sync,
>;
type DiscoveredToolApprovalResponseCallback = Arc<
    dyn Fn(
            JsonObject,
            ApprovalResponseContext,
        ) -> BoxFuture<'static, Result<ApprovalResponseDecision, BoxError>>
        + Send
        + Sync,
>;

/// The durable schema callback type.
pub type SchemaCallback = Arc<dyn Fn(JsonObject) -> JsonObject + Send + Sync>;

fn connection_search_tool(connection_names: &[String]) -> ToolDefinition {
    let description = format!(
        "Search for tools across your connections. Discovered tools become directly callable by their qualified name (e.g. `linear__list_issues`) in your next response. Available connections: {}.",
        connection_names.join(", ")
    );
    let mut definition = ToolDefinition::new(
        description,
        connection_search_input_schema(),
        Arc::new(|input, _ctx| {
            Box::pin(async move {
                let input: ConnectionSearchInput = parse_input(input)?;
                execute_connection_search(&input).await
            })
        }),
    );
    definition.output_schema = Some(connection_search_output_schema());
    let execute: ConnectionSearchExecuteCallback = Arc::new(|_closure, input, _ctx| {
        Box::pin(async move {
            let input: ConnectionSearchInput = parse_input(input)?;
            execute_connection_search(&input).await
        })
    });
    let input_schema: SchemaCallback = Arc::new(|_closure| connection_search_input_schema());
    let output_schema: SchemaCallback = Arc::new(|_closure| connection_search_output_schema());
    definition.durable_callbacks = Some(LiveDurableDynamicToolCallbacks {
        execute: Some(StampedDurableDynamicCallback::new(
            execute,
            JsonObject::new(),
        )),
        input_schema: Some(StampedDurableDynamicCallback::new(
            input_schema,
            JsonObject::new(),
        )),
        output_schema: Some(StampedDurableDynamicCallback::new(
            output_schema,
            JsonObject::new(),
        )),
        label: None,
        approval_key: None,
        approval_request: None,
        approval_response: None,
        to_model_output: None,
    });
    definition
}

fn discovered_tool(
    registry: &dyn ConnectionRegistryAccess,
    result: &ConnectionSearchResultItem,
) -> Option<ToolDefinition> {
    let tool_name = result.tool.clone()?;
    let instance_id = registry
        .connections()
        .into_iter()
        .find(|connection| connection.connection_name == result.connection)
        .and_then(|connection| connection.instance_id);
    let closure = DiscoveredToolClosure {
        connection_name: result.connection.clone(),
        tool_name,
        instance_id,
    };
    let closure_json: JsonObject = match serde_json::to_value(&closure) {
        Ok(JsonValue::Object(object)) => object,
        _ => return None,
    };
    let approval = registry.connection_approval(&closure.connection_name);
    let execute_closure = closure_json.clone();
    let mut definition = ToolDefinition::new(
        result.description.clone(),
        result
            .input_schema
            .clone()
            .unwrap_or_else(|| schema_object(json!({ "type": "object" }))),
        Arc::new(move |input, ctx| {
            let closure = execute_closure.clone();
            Box::pin(async move { execute_discovered_connection_tool(&closure, input, ctx).await })
        }),
    );
    definition.output_schema = result.output_schema.clone();
    definition.approval = approval.clone();
    let projects_output = registry.projects_model_output(&closure.connection_name);
    if projects_output {
        let projection_closure = closure_json.clone();
        definition.to_model_output = Some(Arc::new(move |output| {
            let closure = projection_closure.clone();
            Box::pin(async move { discovered_connection_tool_model_output(&closure, output).await })
        }));
    }
    let projection: Option<DiscoveredToolModelOutputCallback> = projects_output.then(|| {
        Arc::new(|closure: JsonObject, output| {
            Box::pin(async move {
                discovered_connection_tool_model_output(&closure, output)
                    .await
                    .map_err(|error| Box::new(error) as BoxError)
            })
                as adam_definitions::BoxFuture<'static, Result<ToolModelOutput, BoxError>>
        }) as DiscoveredToolModelOutputCallback
    });

    let execute: DiscoveredToolExecuteCallback = Arc::new(|closure, input, ctx| {
        Box::pin(async move { execute_discovered_connection_tool(&closure, input, ctx).await })
    });
    let approval_request = approval.as_ref().map(|approval| {
        let policy = approval.request_policy().clone();
        let callback: DiscoveredToolApprovalRequestCallback =
            Arc::new(move |_closure, context| policy(context));
        StampedDurableDynamicCallback::new(callback, closure_json.clone())
    });
    let approval_response = approval
        .as_ref()
        .and_then(|approval| approval.response_policy().cloned())
        .map(|policy| {
            let callback: DiscoveredToolApprovalResponseCallback =
                Arc::new(move |_closure, context| policy(context));
            StampedDurableDynamicCallback::new(callback, closure_json.clone())
        });
    definition.durable_callbacks = Some(LiveDurableDynamicToolCallbacks {
        execute: Some(StampedDurableDynamicCallback::new(
            execute,
            closure_json.clone(),
        )),
        input_schema: None,
        output_schema: None,
        label: None,
        approval_key: None,
        approval_request,
        approval_response,
        to_model_output: projection
            .map(|callback| StampedDurableDynamicCallback::new(callback, closure_json)),
    });
    Some(definition)
}

/// Resolves the `connection_search` tool plus every previously discovered connection tool.
pub async fn resolve_connection_search_dynamic_tools() -> Result<DynamicToolResult, BoxError> {
    let Some(registry) = get_context(&CONNECTION_REGISTRY_KEY)? else {
        return Ok(DynamicToolResult::None);
    };
    let connections = registry.connections();
    if connections.is_empty() {
        return Ok(DynamicToolResult::None);
    }
    let connection_names: Vec<String> = connections
        .iter()
        .map(|connection| connection.connection_name.clone())
        .collect();
    let discovered: Vec<ConnectionSearchResultItem> = get_context(&CONNECTION_SEARCH_RESULTS_KEY)?
        .unwrap_or_default()
        .into_iter()
        .filter(|result| connection_names.contains(&result.connection))
        .collect();
    let mut tools: BTreeMap<String, Arc<ToolDefinition>> = BTreeMap::new();
    tools.insert(
        "connection_search".to_string(),
        Arc::new(connection_search_tool(&connection_names)),
    );
    for result in &discovered {
        if let (Some(tool_name), Some(definition)) =
            (&result.tool, discovered_tool(registry.as_ref(), result))
        {
            tools.insert(
                qualified_connection_tool_name(&result.connection, tool_name),
                Arc::new(definition),
            );
        }
    }
    Ok(DynamicToolResult::Map(tools))
}

/// Canonical definition for dynamic connection tool discovery (`tools/connection_search`).
pub fn connection_search() -> DynamicDefinition<DynamicToolResult> {
    let resolver: DynamicResolver<DynamicToolResult> =
        Arc::new(|_event, _ctx| Box::pin(resolve_connection_search_dynamic_tools()));
    let mut events = BTreeMap::new();
    events.insert(DynamicEvent::StepStarted, resolver);
    DynamicDefinition::new(events)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scores_tools() {
        let tool = ConnectionToolMetadata {
            annotations: None,
            description: "List issues in a project".into(),
            input_schema: JsonObject::new(),
            name: "list_issues".into(),
            output_schema: None,
        };
        assert!(score_match(&tokenize("list issues"), &tool) > 0);
        assert_eq!(score_match(&tokenize("weather"), &tool), 0);
        assert_eq!(tokenize("a the_in-x.y/zz"), vec!["the", "in", "zz"]);
    }
}

#[cfg(test)]
#[path = "connection_search_tests.rs"]
mod connection_search_tests;
