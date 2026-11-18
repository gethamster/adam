//! Compiled runtime agent bundles and their cache (`runtime/sessions/compiled-agent-cache.ts`).

use std::sync::{Arc, RwLock};

use adam_channel::adapter::ChannelAdapter;
use adam_channel::registry::{
    RuntimeAdapterRegistry, create_runtime_adapter_registry, default_framework_adapters,
};
use adam_compiler::module_map::CompiledModuleMap;

use crate::BoxError;
use crate::artifacts_source::RuntimeCompiledArtifactsSource;
use crate::bootstrap::RuntimeTurnAgent;
use crate::graph::{
    ResolvedAgentGraphBundle, ResolvedRuntimeAgentNode, get_resolved_runtime_agent_node,
};
use crate::hook_registry::RuntimeHookRegistry;
use crate::loaders::{
    load_compiled_manifest, load_compiled_module_map,
    resolve_runtime_compiled_artifacts_versioned_cache_key,
};
use crate::resolve_agent_graph::resolve_runtime_agent_graph;
use crate::runtime_session::{RuntimeSession, get_active_runtime_session};
use crate::subagent_registry::RuntimeSubagentRegistry;
use crate::tool_registry::RuntimeToolRegistry;
use crate::types::{ResolvedAgent, ResolvedChannelDefinition};

/// Everything a session step needs from the compiled artifacts, keyed on the active node.
pub struct CompiledRuntimeAgentBundle {
    pub adapter_registry: Arc<RuntimeAdapterRegistry>,
    pub compiled_artifacts_source: RuntimeCompiledArtifactsSource,
    pub graph: ResolvedAgentGraphBundle,
    pub module_map: Arc<CompiledModuleMap>,
    /// Id of the active node in the graph; `None` for root bundles.
    pub node_id: Option<String>,
    /// The active node (the root for root bundles).
    pub node: Arc<ResolvedRuntimeAgentNode>,
}

impl std::fmt::Debug for CompiledRuntimeAgentBundle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompiledRuntimeAgentBundle")
            .field("source", &self.compiled_artifacts_source)
            .field("node_id", &self.node_id)
            .finish()
    }
}

impl CompiledRuntimeAgentBundle {
    pub fn resolved_agent(&self) -> &ResolvedAgent {
        &self.node.agent
    }
    pub fn hook_registry(&self) -> &RuntimeHookRegistry {
        &self.node.hook_registry
    }
    pub fn subagent_registry(&self) -> &RuntimeSubagentRegistry {
        &self.node.subagent_registry
    }
    pub fn tool_registry(&self) -> &RuntimeToolRegistry {
        &self.node.tool_registry
    }
    pub fn turn_agent(&self) -> RuntimeTurnAgent {
        self.node.turn_agent()
    }
    /// Every channel across the graph, deduplicated by `sourceId:name`.
    pub fn all_channels(&self) -> Vec<ResolvedChannelDefinition> {
        collect_resolved_channels(&self.graph)
    }
}

static EXTRA_FRAMEWORK_ADAPTERS: RwLock<Vec<ChannelAdapter>> = RwLock::new(Vec::new());

/// Registers a framework adapter (the subagent adapter, installed by `adam-subagents`) so every
/// bundle's adapter registry can rehydrate it.
pub fn register_framework_adapter(adapter: ChannelAdapter) {
    let mut adapters = EXTRA_FRAMEWORK_ADAPTERS
        .write()
        .unwrap_or_else(|e| e.into_inner());
    adapters.retain(|existing| existing.kind != adapter.kind);
    adapters.push(adapter);
}

/// Framework adapters: `http`, `schedule`, plus registered extras.
pub fn framework_adapters() -> Vec<ChannelAdapter> {
    let mut adapters = default_framework_adapters();
    adapters.extend(
        EXTRA_FRAMEWORK_ADAPTERS
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .cloned(),
    );
    adapters
}

fn is_cache_disabled() -> bool {
    std::env::var("EVE_DISABLE_AGENT_CACHE").is_ok_and(|v| v == "1")
        || std::env::var("ADAM_DISABLE_AGENT_CACHE").is_ok_and(|v| v == "1")
}

async fn load_full_bundle(
    session: &RuntimeSession,
    source: &RuntimeCompiledArtifactsSource,
) -> Result<Arc<CompiledRuntimeAgentBundle>, BoxError> {
    let manifest = load_compiled_manifest(session, source)?;
    let module_map = load_compiled_module_map(session, source, &manifest)?;
    let graph = resolve_runtime_agent_graph(&manifest, &module_map).await?;
    let module_map = graph.module_map.clone();
    let adapter_registry =
        create_runtime_adapter_registry(&framework_adapters(), &collect_resolved_channels(&graph))?;
    Ok(Arc::new(CompiledRuntimeAgentBundle {
        adapter_registry: Arc::new(adapter_registry),
        compiled_artifacts_source: source.clone(),
        node: graph.root.clone(),
        graph,
        module_map,
        node_id: None,
    }))
}

async fn get_or_load_full_bundle(
    session: &RuntimeSession,
    source: &RuntimeCompiledArtifactsSource,
) -> Result<Arc<CompiledRuntimeAgentBundle>, BoxError> {
    if is_cache_disabled() {
        return load_full_bundle(session, source).await;
    }
    let source_key = source.cache_key();
    let cache_key = resolve_runtime_compiled_artifacts_versioned_cache_key(session, source);
    let slot = session.bundle_slot(&source_key, &cache_key);
    match slot
        .get_or_try_init(|| load_full_bundle(session, source))
        .await
    {
        Ok(bundle) => Ok(bundle.clone()),
        Err(error) => {
            session.evict_bundle(&source_key, &cache_key);
            Err(error)
        }
    }
}

/// Returns a compiled runtime agent bundle for the source and optional node id. The full graph
/// is loaded and cached once per source; a per-node bundle points the node-level fields at the
/// target node.
pub async fn get_compiled_runtime_agent_bundle(
    source: &RuntimeCompiledArtifactsSource,
    node_id: Option<&str>,
) -> Result<Arc<CompiledRuntimeAgentBundle>, BoxError> {
    let session = get_active_runtime_session();
    let full = get_or_load_full_bundle(&session, source).await?;
    let Some(node_id) = node_id else {
        return Ok(full);
    };
    let node = get_resolved_runtime_agent_node(&full.graph, Some(node_id))?;
    Ok(Arc::new(CompiledRuntimeAgentBundle {
        adapter_registry: full.adapter_registry.clone(),
        compiled_artifacts_source: full.compiled_artifacts_source.clone(),
        graph: ResolvedAgentGraphBundle {
            module_map: full.module_map.clone(),
            nodes_by_node_id: full.graph.nodes_by_node_id.clone(),
            root: node.clone(),
        },
        module_map: full.module_map.clone(),
        node_id: Some(node_id.to_string()),
        node,
    }))
}

/// Clears every cached bundle on the active runtime session.
pub fn clear_compiled_runtime_agent_bundle_cache() {
    get_active_runtime_session().clear_bundle_cache();
}

fn collect_resolved_channels(bundle: &ResolvedAgentGraphBundle) -> Vec<ResolvedChannelDefinition> {
    let mut channels: indexmap::IndexMap<String, ResolvedChannelDefinition> =
        indexmap::IndexMap::new();
    let mut nodes: Vec<&Arc<ResolvedRuntimeAgentNode>> = bundle.nodes_by_node_id.values().collect();
    nodes.sort_by(|a, b| a.node_id.cmp(&b.node_id));
    for node in nodes {
        for channel in &node.channels {
            // eve keys this map `sourceId:name`, because its host mounts routes from the
            // compiled manifest's route plan and only ever reads one entry per channel back out
            // of it. adam-host mounts straight off this list, so the key has to keep every
            // *route* of a channel (a `ResolvedChannelDefinition` is one method+path), not just
            // the last one — otherwise `channels/eve` contributes a single route and
            // `/eve/v1/health` and friends 404.
            channels.insert(
                format!(
                    "{}:{}:{} {}",
                    channel.source_id,
                    channel.name,
                    channel.method.as_str(),
                    channel.url_path
                ),
                channel.clone(),
            );
        }
    }
    channels.into_values().collect()
}
