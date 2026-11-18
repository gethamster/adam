//! Authored-module fixtures for test apps that need dynamic resolvers or memory providers (the
//! inline `dynamicToolResolvers`, `dynamicInstructionsResolvers`, `subagentRegistry.dynamicResolvers`
//! and `defineMemory(...)` entries eve's `turn-step.test.ts` puts on its mocked bundles).
//!
//! Tools, instructions and memory compile from memory like any authored module. Subagents have
//! no programmatic module slot, so a dynamic subagent resolver is grafted onto an already
//! loaded bundle instead ([`with_dynamic_subagent_resolver`]).

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_definitions::dynamic::{DynamicDefinition, DynamicEvent, DynamicResolver};
use adam_definitions::instructions::DynamicInstructionsResult;
use adam_definitions::memory::{
    MemoryDefinition, MemoryNamespaceDefinition, MemoryProvider, MemoryRecallResult,
    MemoryScopeDefinition, MemoryTurnStartedContext, MemoryVisibility,
};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_definitions::subagent::DynamicSubagentResult;
use adam_definitions::tool::DynamicToolResult;
use adam_definitions::{BoxError, BoxFuture, Export};
use adam_runtime::runtime_context_keys::CompiledBundle;

fn dynamic<R: 'static>(
    events: &[DynamicEvent],
    handler: DynamicResolver<R>,
) -> DynamicDefinition<R> {
    DynamicDefinition::new(
        events
            .iter()
            .map(|event| (*event, Arc::clone(&handler)))
            .collect::<BTreeMap<_, _>>(),
    )
}

/// A `tools/<slug>` dynamic tool resolver answering `events` with `handler`.
pub fn dynamic_tools_module(
    logical_path: &str,
    events: &[DynamicEvent],
    handler: DynamicResolver<DynamicToolResult>,
) -> ProgrammaticAgentModule {
    let definition = Arc::new(dynamic(events, handler));
    ProgrammaticAgentModule::default_export(logical_path, move || {
        Ok(Export::DynamicTools(Arc::clone(&definition)))
    })
}

/// An `instructions/<slug>` dynamic instructions resolver answering `events` with `handler`.
pub fn dynamic_instructions_module(
    logical_path: &str,
    events: &[DynamicEvent],
    handler: DynamicResolver<DynamicInstructionsResult>,
) -> ProgrammaticAgentModule {
    let definition = Arc::new(dynamic(events, handler));
    ProgrammaticAgentModule::default_export(logical_path, move || {
        Ok(Export::DynamicInstructions(Arc::clone(&definition)))
    })
}

/// A `turn.started` recall callback (eve's `provider: { recall: { "turn.started": recall } }`).
pub type TurnStartedRecall = Arc<
    dyn Fn(MemoryTurnStartedContext) -> BoxFuture<'static, Result<MemoryRecallResult, BoxError>>
        + Send
        + Sync,
>;

struct RecallProvider(TurnStartedRecall);

impl MemoryProvider for RecallProvider {
    fn recall_turn_started(
        &self,
        context: MemoryTurnStartedContext,
    ) -> BoxFuture<'_, Result<MemoryRecallResult, BoxError>> {
        (self.0)(context)
    }
}

/// A `memory/<slot>` module (eve's `defineMemory({ namespace, scope, provider })`) whose
/// provider only recalls on `turn.started`.
pub fn recall_memory_module(
    logical_path: &str,
    namespace: &str,
    scope: &str,
    recall: TurnStartedRecall,
) -> ProgrammaticAgentModule {
    let definition = Arc::new(MemoryDefinition {
        description: None,
        namespace: Some(MemoryNamespaceDefinition::Static(namespace.to_string())),
        provider: Arc::new(RecallProvider(recall)),
        scope: MemoryScopeDefinition::Static(scope.to_string()),
        visibility: Some(MemoryVisibility::Scope),
    });
    ProgrammaticAgentModule::default_export(logical_path, move || {
        Ok(Export::Memory(Arc::clone(&definition)))
    })
}

/// `bundle` with one more dynamic subagent resolver on its active node
/// (`subagentRegistry.dynamicResolvers`).
pub fn with_dynamic_subagent_resolver(
    bundle: &CompiledBundle,
    name: &str,
    events: &[DynamicEvent],
    handler: DynamicResolver<DynamicSubagentResult>,
) -> CompiledBundle {
    use adam_runtime::graph::ResolvedRuntimeAgentNode;
    let logical_path = format!("subagents/{name}/agent.rs");
    let root = &bundle.node;
    let mut subagent_registry = root.subagent_registry.clone();
    subagent_registry.dynamic_resolvers.push(
        adam_runtime::subagent_registry::ResolvedDynamicSubagentResolver {
            dynamic: adam_runtime::types::ResolvedDynamicSubagentDefinition {
                event_names: events
                    .iter()
                    .map(|event| event.as_str().to_string())
                    .collect(),
                definition: Arc::new(dynamic(events, handler)),
                source: ModuleSourceRef::new(format!("test:{name}"), logical_path.clone()),
            },
            name: name.to_string(),
            node_id: format!("subagents/{name}"),
            tool: None,
            logical_path,
            source_id: format!("test:{name}"),
        },
    );
    let node = Arc::new(ResolvedRuntimeAgentNode {
        approval: None,
        agent: root.agent.clone(),
        channels: root.channels.clone(),
        hook_registry: root.hook_registry.clone(),
        node_id: root.node_id.clone(),
        sandbox_registry: parking_lot::RwLock::new(root.sandbox_registry.read().clone()),
        source_id: root.source_id.clone(),
        subagent_registry,
        tool_registry: root.tool_registry.clone(),
        turn_agent: parking_lot::RwLock::new(root.turn_agent.read().clone()),
    });
    let mut graph = bundle.graph.clone();
    if graph.root.node_id == node.node_id {
        graph.root = Arc::clone(&node);
    }
    if let Some(entry) = graph.nodes_by_node_id.get_mut(&node.node_id) {
        *entry = Arc::clone(&node);
    }
    Arc::new(
        adam_runtime::compiled_agent_cache::CompiledRuntimeAgentBundle {
            adapter_registry: bundle.adapter_registry.clone(),
            compiled_artifacts_source: bundle.compiled_artifacts_source.clone(),
            graph,
            module_map: bundle.module_map.clone(),
            node_id: bundle.node_id.clone(),
            node,
        },
    )
}
