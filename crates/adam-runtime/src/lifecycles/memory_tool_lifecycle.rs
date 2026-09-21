//! Memory-provider tool advertisement through the dynamic-tool lifecycle
//! (`context/memory-tools.ts`'s `createMemoryToolDynamicDefinition`).
//!
//! eve compiles a synthetic `tools/<slot>.ts` module per memory definition
//! (`framework/sources/modules/memory-wrapper.ts`) whose namespace resolves to
//! `createMemoryToolDynamicDefinition(definition, slot)`: a `turn.started`-only dynamic tool
//! resolver that reads the slot's turn lock out of the ambient context, calls
//! `definition.provider.tools()`, and qualifies each returned tool as `${slot}__${key}`.
//!
//! adam has no dynamically loaded module graph to synthesize a compiled source into, so the
//! equivalent [`ResolvedDynamicToolResolver`] is built directly here from the runtime's resolved
//! memory definitions and appended to the agent's authored dynamic tool resolvers
//! ([`SessionLifecycles::new`](crate::lifecycles::session_lifecycles::SessionLifecycles::new)). The qualification itself (`${slot}__${key}`, collision/slug
//! validation) is handled by the existing dynamic-tool dispatch path via `extension_namespace`,
//! exactly as it is for any other namespaced dynamic tool resolver.

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_context::container::current_context;
use adam_context::keys::TURN_MEMORY_LOCKS_KEY;
use adam_definitions::durable_callbacks::{
    LiveDurableDynamicToolCallbacks, StampedDurableDynamicCallback,
};
use adam_definitions::dynamic::{DynamicDefinition, DynamicEvent, DynamicResolveContext};
use adam_definitions::memory::{MemoryToolDefinition, MemoryToolsContext};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_definitions::tool::{DynamicToolResult, ToolDefinition};
use adam_definitions::{BoxError, BoxFuture};
use adam_discover::grammar::TOOL_SLUG_PATTERN;
use adam_harness::dynamic_tools::{
    DurableApprovalRequestCallback, DurableApprovalResponseCallback, DurableExecuteCallback,
    DurableToModelOutputCallback,
};
use adam_protocol::JsonValue;

use crate::types::{ResolvedDynamicToolResolver, ResolvedMemoryDefinition};

/// Builds the synthetic `turn.started` dynamic tool resolver for one resolved memory definition
/// (`createMemoryToolDynamicDefinition(definition, slot)` plus the `memory-wrapper.ts` module
/// identity that names it in eve).
pub fn create_memory_tool_dynamic_resolver(
    memory: &ResolvedMemoryDefinition,
) -> ResolvedDynamicToolResolver {
    let slot = memory.slot.clone();
    let definition = memory.definition.clone();
    let handler_slot = slot.clone();
    let handler_definition = definition.clone();

    let handler: adam_definitions::dynamic::DynamicResolver<DynamicToolResult> =
        Arc::new(move |_event: JsonValue, resolve: DynamicResolveContext| {
            let slot = handler_slot.clone();
            let definition = handler_definition.clone();
            Box::pin(async move { resolve_memory_tools(&slot, &definition, resolve).await })
        });

    let mut events = BTreeMap::new();
    events.insert(DynamicEvent::TurnStarted, handler);

    ResolvedDynamicToolResolver {
        slug: format!("memory-tools:{slot}"),
        event_names: vec![DynamicEvent::TurnStarted.as_str().to_string()],
        definition: Arc::new(DynamicDefinition::new(events).with_callback_rebind()),
        rebind_missing_callbacks: true,
        extension_namespace: Some(slot.clone()),
        source: ModuleSourceRef::new(
            format!(
                "adam:memory-wrapper:tools/{slot}.rs:from:{}",
                memory.source.logical_path
            ),
            format!("tools/{slot}.rs"),
        ),
    }
}

/// `events["turn.started"]` from `createMemoryToolDynamicDefinition`: reads this slot's turn
/// lock (`loadContext().get(TurnMemoryLocksKey)?.[slot]`), asks the provider for its tools, and
/// qualifies/validates each one exactly as eve does.
async fn resolve_memory_tools(
    slot: &str,
    definition: &adam_definitions::memory::MemoryDefinition,
    resolve: DynamicResolveContext,
) -> Result<DynamicToolResult, BoxError> {
    let Some(ctx) = current_context() else {
        return Ok(DynamicToolResult::None);
    };
    let locked = {
        let guard = ctx.lock();
        adam_context::ContextReaderExt::get(&*guard, &TURN_MEMORY_LOCKS_KEY)
            .and_then(|locks| locks.get(slot).cloned())
    };
    let Some(locked) = locked else {
        return Ok(DynamicToolResult::None);
    };

    let tools_context = MemoryToolsContext {
        resolve,
        scope: locked.scope,
        slot: slot.to_string(),
        turn: locked.turn,
    };
    let Some(tool_set) = definition.provider.tools(tools_context).await? else {
        return Ok(DynamicToolResult::None);
    };

    let mut out = BTreeMap::new();
    for (key, tool) in tool_set {
        let name = format!("{slot}__{key}");
        if !TOOL_SLUG_PATTERN.is_match(&name) {
            return Err(format!(
                "Memory provider tool name \"{name}\" must start with an ASCII letter, contain only letters, digits, underscores, or dashes, and be at most 64 characters."
            )
            .into());
        }
        let description = match &definition.description {
            Some(prefix) => format!("{prefix}\n\n{}", tool.description),
            None => tool.description.clone(),
        };
        out.insert(
            key.clone(),
            Arc::new(build_memory_tool_definition(slot, &key, description, tool)),
        );
    }
    Ok(DynamicToolResult::Map(out))
}

/// Qualifies one provider `MemoryToolDefinition` into a dynamic-tool-lifecycle `ToolDefinition`,
/// stamping every callback the provider populated as a durable dynamic callback
/// (`stampDurableDynamicToolCallbacks`), so it replays exactly like any other dynamic tool.
fn build_memory_tool_definition(
    slot: &str,
    key: &str,
    description: String,
    tool: MemoryToolDefinition,
) -> ToolDefinition {
    let closure = serde_json::json!({ "slot": slot, "key": key })
        .as_object()
        .cloned()
        .unwrap_or_default();

    let mut definition =
        ToolDefinition::new(description, tool.input_schema.clone(), tool.execute.clone());
    definition.output_schema = tool.output_schema.clone();
    definition.approval = tool.approval.clone();
    definition.to_model_output = tool.to_model_output.clone();

    let execute_inner = tool.execute.clone();
    let execute: DurableExecuteCallback = Arc::new(move |_closure, input, ctx| {
        let execute_inner = execute_inner.clone();
        execute_inner(input, ctx)
    });
    let mut durable = LiveDurableDynamicToolCallbacks {
        execute: Some(StampedDurableDynamicCallback::new(execute, closure.clone())),
        ..Default::default()
    };

    if let Some(approval) = &tool.approval {
        let request_policy = approval.request_policy().clone();
        let request: DurableApprovalRequestCallback =
            Arc::new(move |_closure, context| request_policy(context));
        durable.approval_request =
            Some(StampedDurableDynamicCallback::new(request, closure.clone()));
        if let Some(response_policy) = approval.response_policy() {
            let response_policy = response_policy.clone();
            let response: DurableApprovalResponseCallback =
                Arc::new(move |_closure, context| response_policy(context));
            durable.approval_response = Some(StampedDurableDynamicCallback::new(
                response,
                closure.clone(),
            ));
        }
    }

    if let Some(to_model_output) = &tool.to_model_output {
        let to_model_output = to_model_output.clone();
        let callback: DurableToModelOutputCallback = Arc::new(move |_closure, output| {
            let to_model_output = to_model_output.clone();
            let fut: BoxFuture<'static, Result<adam_definitions::tool::ToolModelOutput, BoxError>> =
                Box::pin(async move {
                    to_model_output(output)
                        .await
                        .map_err(|error| Box::new(error) as BoxError)
                });
            fut
        });
        durable.to_model_output = Some(StampedDurableDynamicCallback::new(
            callback,
            closure.clone(),
        ));
    }

    definition.durable_callbacks = Some(durable);
    definition
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_definitions::memory::{
        MemoryDefinition, MemoryProvider, MemoryScope, MemoryScopeDefinition, MemoryScopeValue,
        MemoryToolsContext,
    };
    use adam_definitions::tool::ToolOutcome;
    use adam_definitions::{BoxError, BoxFuture};

    struct SavesOneTool;
    impl MemoryProvider for SavesOneTool {
        fn recall_turn_started(
            &self,
            _context: adam_definitions::memory::MemoryTurnStartedContext,
        ) -> BoxFuture<'_, Result<adam_definitions::memory::MemoryRecallResult, BoxError>> {
            Box::pin(async { Ok(None) })
        }
        fn tools(
            &self,
            _context: MemoryToolsContext,
        ) -> BoxFuture<'_, Result<Option<adam_definitions::memory::MemoryToolSet>, BoxError>>
        {
            Box::pin(async {
                let mut set = adam_definitions::memory::MemoryToolSet::new();
                set.insert(
                    "save".to_string(),
                    MemoryToolDefinition {
                        approval: None,
                        description: "Save a fact.".to_string(),
                        execute: Arc::new(|_input, _ctx| {
                            Box::pin(async { Ok(ToolOutcome::Value(JsonValue::Null)) })
                        }),
                        input_schema: serde_json::Map::new(),
                        output_schema: None,
                        to_model_output: None,
                    },
                );
                Ok(Some(set))
            })
        }
        fn has_tools(&self) -> bool {
            true
        }
    }

    fn resolved_memory() -> ResolvedMemoryDefinition {
        ResolvedMemoryDefinition {
            definition: Arc::new(MemoryDefinition {
                description: Some("Manage the profile.".to_string()),
                namespace: None,
                provider: Arc::new(SavesOneTool),
                scope: MemoryScopeDefinition::Static("shared".to_string()),
                visibility: None,
            }),
            description: None,
            slot: "profile".to_string(),
            visibility: adam_definitions::memory::MemoryVisibility::Scope,
            source: ModuleSourceRef::new("app:memory/profile.rs", "memory/profile.rs"),
        }
    }

    #[test]
    fn builds_a_turn_started_only_resolver_namespaced_by_slot() {
        let resolver = create_memory_tool_dynamic_resolver(&resolved_memory());
        assert_eq!(resolver.extension_namespace.as_deref(), Some("profile"));
        assert_eq!(resolver.event_names, vec!["turn.started".to_string()]);
        assert!(resolver.rebind_missing_callbacks);
        assert!(
            resolver
                .definition
                .handler(DynamicEvent::TurnStarted)
                .is_some()
        );
        assert!(
            resolver
                .definition
                .handler(DynamicEvent::SessionStarted)
                .is_none()
        );
    }

    #[tokio::test]
    async fn resolving_without_a_turn_lock_yields_no_tools() {
        let memory = resolved_memory();
        let ctx = crate::lifecycles::test_support::test_context();
        let resolve =
            crate::lifecycles::resolve_context::build_lifecycle_resolve_context(&ctx, vec![], None)
                .unwrap();
        // No `TURN_MEMORY_LOCKS_KEY` is set and no ambient context is installed, mirroring eve's
        // `loadContext().get(TurnMemoryLocksKey)?.[slot]` reading `undefined`.
        let result = resolve_memory_tools(&memory.slot, &memory.definition, resolve)
            .await
            .unwrap();
        assert!(matches!(result, DynamicToolResult::None));
    }

    #[tokio::test]
    async fn resolving_with_a_turn_lock_qualifies_and_stamps_the_provider_tool() {
        let memory = resolved_memory();
        let ctx = crate::lifecycles::test_support::test_context();
        let turn = adam_definitions::memory::MemoryTurnContext {
            id: "turn_0".to_string(),
            input: vec![],
            sequence: 0,
        };
        let scope = MemoryScope {
            key: "scope_key".into(),
            namespace: "ns".into(),
            value: MemoryScopeValue::One("user_1".into()),
        };
        {
            let mut guard = ctx.lock();
            let mut locks = indexmap::IndexMap::new();
            locks.insert(
                memory.slot.clone(),
                adam_context::keys::LockedMemorySlot {
                    scope,
                    slot: memory.slot.clone(),
                    turn,
                    visibility: memory.visibility,
                },
            );
            guard.set(&TURN_MEMORY_LOCKS_KEY, locks);
        }
        let resolve = adam_context::scoped(ctx.clone(), async {
            crate::lifecycles::resolve_context::build_lifecycle_resolve_context(&ctx, vec![], None)
                .unwrap()
        })
        .await;
        let result = adam_context::scoped(
            ctx.clone(),
            resolve_memory_tools(&memory.slot, &memory.definition, resolve),
        )
        .await
        .unwrap();
        let DynamicToolResult::Map(tools) = result else {
            panic!("expected a tool map, got {result:?}");
        };
        let tool = tools.get("save").expect("provider tool present");
        assert!(tool.description.starts_with("Manage the profile."));
        assert!(tool.durable_callbacks.as_ref().unwrap().execute.is_some());
    }
}
