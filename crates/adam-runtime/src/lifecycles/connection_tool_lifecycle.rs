//! Advertising `connection_search`'s discovered tools through the dynamic-tool lifecycle
//! (`tools/framework/connection-search.ts` / `execution/tools/connection-search.ts`'s "become
//! directly callable by their qualified name in your next response" contract).
//!
//! `adam_tools::tools::connection_search::execute_connection_search` records every matched tool
//! under the durable [`CONNECTION_SEARCH_RESULTS_KEY`] context key, keyed by qualified name
//! (`${connection}__${tool}`), but nothing previously turned that record back into a callable
//! tool: `execute_discovered_connection_tool` existed with no caller. This module is the missing
//! link — a `step.started` [`ResolvedDynamicToolResolver`] (finer-grained than memory's
//! `turn.started` one in [`crate::lifecycles::memory_tool_lifecycle`], matching the tool's own
//! "next response" — the very next model call, not necessarily a new turn) that reads the
//! recorded results and re-exposes each one as a durable dynamic tool wired to
//! [`execute_discovered_connection_tool`].
//!
//! Unlike the memory resolver (one per authored memory slot), exactly one instance of this
//! resolver is appended unconditionally in [`crate::lifecycles::session_lifecycles::SessionLifecycles::new`]:
//! which qualified tools exist is entirely a runtime fact (whatever `connection_search` has
//! discovered so far), never an authored-time one.

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_context::container::current_context;
use adam_definitions::BoxError;
use adam_definitions::durable_callbacks::{
    LiveDurableDynamicToolCallbacks, StampedDurableDynamicCallback,
};
use adam_definitions::dynamic::{DynamicDefinition, DynamicEvent, DynamicResolveContext};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_definitions::tool::{DynamicToolResult, ToolDefinition};
use adam_harness::dynamic_tools::DurableExecuteCallback;
use adam_protocol::JsonValue;
use adam_tools::tools::connection_search::{
    CONNECTION_SEARCH_RESULTS_KEY, ConnectionSearchResultItem, execute_discovered_connection_tool,
};

use crate::types::ResolvedDynamicToolResolver;

/// Builds the one process-wide `step.started` resolver every session installs.
pub fn create_connection_search_dynamic_tool_resolver() -> ResolvedDynamicToolResolver {
    let handler: adam_definitions::dynamic::DynamicResolver<DynamicToolResult> =
        Arc::new(move |_event: JsonValue, resolve: DynamicResolveContext| {
            Box::pin(async move { resolve_discovered_connection_tools(resolve).await })
        });

    let mut events = BTreeMap::new();
    events.insert(DynamicEvent::StepStarted, handler);

    ResolvedDynamicToolResolver {
        slug: "connection-search-tools".to_string(),
        event_names: vec![DynamicEvent::StepStarted.as_str().to_string()],
        definition: Arc::new(DynamicDefinition::new(events).with_callback_rebind()),
        rebind_missing_callbacks: true,
        // Qualified names are already `${connection}__${tool}`; no extra namespace prefix.
        extension_namespace: None,
        source: ModuleSourceRef::new(
            "adam:connection-search-tools",
            "tools/connection-search-tools.rs",
        ),
    }
}

async fn resolve_discovered_connection_tools(
    _resolve: DynamicResolveContext,
) -> Result<DynamicToolResult, BoxError> {
    let Some(ctx) = current_context() else {
        return Ok(DynamicToolResult::None);
    };
    let discovered: Vec<ConnectionSearchResultItem> = {
        let guard = ctx.lock();
        adam_context::ContextReaderExt::get(&*guard, &CONNECTION_SEARCH_RESULTS_KEY)
            .cloned()
            .unwrap_or_default()
    };
    if discovered.is_empty() {
        return Ok(DynamicToolResult::None);
    }
    let mut out = BTreeMap::new();
    for item in discovered {
        // Failed/needs-authorization entries carry no tool/schema to call.
        let (Some(qualified_name), Some(tool_name), Some(input_schema)) = (
            item.qualified_name.clone(),
            item.tool.clone(),
            item.input_schema.clone(),
        ) else {
            continue;
        };
        out.insert(
            qualified_name,
            Arc::new(build_discovered_tool_definition(
                &item.connection,
                &tool_name,
                item.description.clone(),
                input_schema,
                item.output_schema.clone(),
            )),
        );
    }
    if out.is_empty() {
        Ok(DynamicToolResult::None)
    } else {
        Ok(DynamicToolResult::Map(out))
    }
}

fn build_discovered_tool_definition(
    connection_name: &str,
    tool_name: &str,
    description: String,
    input_schema: adam_protocol::JsonObject,
    output_schema: Option<adam_protocol::JsonObject>,
) -> ToolDefinition {
    let closure = serde_json::json!({
        "connectionName": connection_name,
        "toolName": tool_name,
    })
    .as_object()
    .cloned()
    .unwrap_or_default();

    let execute_closure = closure.clone();
    let mut definition = ToolDefinition::new(
        description,
        input_schema,
        Arc::new(move |input, ctx| {
            let closure = execute_closure.clone();
            Box::pin(async move { execute_discovered_connection_tool(&closure, input, ctx).await })
        }),
    );
    definition.output_schema = output_schema;

    let execute: DurableExecuteCallback = Arc::new(|closure, input, ctx| {
        Box::pin(async move { execute_discovered_connection_tool(&closure, input, ctx).await })
    });
    definition.durable_callbacks = Some(LiveDurableDynamicToolCallbacks {
        execute: Some(StampedDurableDynamicCallback::new(execute, closure)),
        ..Default::default()
    });
    definition
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(connection: &str, tool: &str) -> ConnectionSearchResultItem {
        ConnectionSearchResultItem {
            connection: connection.to_string(),
            description: format!("{tool} description"),
            error: None,
            input_schema: Some(
                serde_json::json!({"type": "object", "properties": {}})
                    .as_object()
                    .cloned()
                    .unwrap(),
            ),
            needs_authorization: None,
            output_schema: None,
            tool: Some(tool.to_string()),
            qualified_name: Some(format!("{connection}__{tool}")),
        }
    }

    #[test]
    fn builds_a_step_started_only_resolver_with_no_namespace() {
        let resolver = create_connection_search_dynamic_tool_resolver();
        assert_eq!(resolver.extension_namespace, None);
        assert_eq!(resolver.event_names, vec!["step.started".to_string()]);
        assert!(
            resolver
                .definition
                .handler(DynamicEvent::StepStarted)
                .is_some()
        );
        assert!(
            resolver
                .definition
                .handler(DynamicEvent::TurnStarted)
                .is_none()
        );
    }

    #[tokio::test]
    async fn resolving_without_recorded_results_yields_no_tools() {
        let ctx = crate::lifecycles::test_support::test_context();
        let resolve =
            crate::lifecycles::resolve_context::build_lifecycle_resolve_context(&ctx, vec![], None)
                .unwrap();
        let result =
            adam_context::scoped(ctx.clone(), resolve_discovered_connection_tools(resolve))
                .await
                .unwrap();
        assert!(matches!(result, DynamicToolResult::None));
    }

    #[tokio::test]
    async fn resolving_with_recorded_results_exposes_the_qualified_tool() {
        let ctx = crate::lifecycles::test_support::test_context();
        {
            let mut guard = ctx.lock();
            guard.set(
                &CONNECTION_SEARCH_RESULTS_KEY,
                vec![item("helper", "greet")],
            );
        }
        let resolve = adam_context::scoped(ctx.clone(), async {
            crate::lifecycles::resolve_context::build_lifecycle_resolve_context(&ctx, vec![], None)
                .unwrap()
        })
        .await;
        let result =
            adam_context::scoped(ctx.clone(), resolve_discovered_connection_tools(resolve))
                .await
                .unwrap();
        let DynamicToolResult::Map(tools) = result else {
            panic!("expected a tool map, got {result:?}");
        };
        let tool = tools.get("helper__greet").expect("discovered tool present");
        assert!(tool.durable_callbacks.as_ref().unwrap().execute.is_some());
    }
}
