//! Runtime module maps (`compiler/module-map.ts`).
//!
//! eve renders a `module-map.mjs` that imports every runtime binding; adam links modules at build
//! time, so the artifact is a JSON table of runtime bindings per node and the live map holds the
//! loaded namespaces.

use adam_discover::collate::locale_compare;
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use crate::error::CompileResult;
use crate::loader::{AuthoredModuleLoader, BindingNamespaceLoader};
use crate::manifest::{CompiledAgentManifest, CompiledAgentResources, ROOT_COMPILED_AGENT_NODE_ID};
use crate::namespace::ModuleNamespace;
use crate::source_graph::{AgentSourceBacking, AgentSourceRegistry, CompiledModuleBinding};

/// One node's loaded runtime namespaces keyed by source id.
#[derive(Clone, Debug, Default)]
pub struct CompiledModuleNodeScope {
    pub modules: IndexMap<String, ModuleNamespace>,
}

/// Live module map: node id → loaded runtime namespaces.
#[derive(Clone, Debug, Default)]
pub struct CompiledModuleMap {
    pub nodes: IndexMap<String, CompiledModuleNodeScope>,
}

/// Serializable module-map artifact (`compile/module-map.json`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompiledModuleMapArtifact {
    pub nodes: IndexMap<String, CompiledModuleMapArtifactNode>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompiledModuleMapArtifactNode {
    pub modules: IndexMap<String, CompiledModuleBinding>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct BoundModule {
    pub binding: CompiledModuleBinding,
    pub source_id: String,
}

pub struct BoundNodeScope {
    pub modules: Vec<BoundModule>,
    pub node_id: String,
}

/// Generates the authoritative module-map artifact from required bindings.
pub fn create_compiled_module_map_source(
    manifest: &CompiledAgentManifest,
) -> CompileResult<String> {
    let artifact = create_compiled_module_map_artifact(manifest)?;
    Ok(format!(
        "{}\n",
        serde_json::to_string_pretty(&artifact).expect("module map serializes")
    ))
}

pub fn create_compiled_module_map_artifact(
    manifest: &CompiledAgentManifest,
) -> CompileResult<CompiledModuleMapArtifact> {
    let mut nodes = IndexMap::new();
    for scope in collect_bound_node_scopes(manifest)? {
        nodes.insert(
            scope.node_id,
            CompiledModuleMapArtifactNode {
                modules: scope
                    .modules
                    .into_iter()
                    .map(|module| (module.source_id, module.binding))
                    .collect(),
            },
        );
    }
    Ok(CompiledModuleMapArtifact { nodes })
}

/// Loads the same binding set used by generated maps.
pub fn create_programmatic_compiled_module_map(
    manifest: &CompiledAgentManifest,
    registries: &[&AgentSourceRegistry],
    authored: &dyn AuthoredModuleLoader,
) -> CompileResult<CompiledModuleMap> {
    let mut nodes = IndexMap::new();
    for scope in collect_bound_node_scopes(manifest)? {
        let bindings = scope
            .modules
            .iter()
            .map(|module| (module.source_id.clone(), module.binding.binding()))
            .collect();
        let loader = BindingNamespaceLoader::from_bindings(bindings, registries.to_vec(), authored);
        let mut modules = IndexMap::new();
        for module in &scope.modules {
            modules.insert(module.source_id.clone(), loader.load(&module.source_id)?);
        }
        nodes.insert(scope.node_id, CompiledModuleNodeScope { modules });
    }
    Ok(CompiledModuleMap { nodes })
}

/// Returns one compiled node's finalized runtime entries, including remote config modules.
pub fn collect_runtime_module_bindings_for_manifest(
    manifest: &CompiledAgentResources,
) -> CompileResult<Vec<BoundModule>> {
    let mut modules: IndexMap<String, CompiledModuleBinding> = manifest
        .bindings
        .iter()
        .filter(|(_, binding)| binding.usage.runtime_entry)
        .map(|(id, binding)| (id.clone(), binding.clone()))
        .collect();
    for remote in &manifest.remote_agents {
        if !remote.binding.usage.runtime_entry {
            continue;
        }
        if modules.contains_key(&remote.source_id) {
            return Err(compile_err!(
                "Remote agent binding \"{}\" collides with a node binding.",
                remote.source_id
            ));
        }
        modules.insert(remote.source_id.clone(), remote.binding.clone());
    }
    let mut entries: Vec<BoundModule> = modules
        .into_iter()
        .map(|(source_id, binding)| BoundModule { binding, source_id })
        .collect();
    entries.sort_by(|left, right| locale_compare(&left.source_id, &right.source_id));
    order_bound_modules(&entries)
}

fn order_bound_modules(modules: &[BoundModule]) -> CompileResult<Vec<BoundModule>> {
    fn visit(
        module: &BoundModule,
        modules: &[BoundModule],
        ordered: &mut Vec<BoundModule>,
        visiting: &mut Vec<String>,
        visited: &mut Vec<String>,
    ) -> CompileResult<()> {
        if visited.contains(&module.source_id) {
            return Ok(());
        }
        if visiting.contains(&module.source_id) {
            return Err(compile_err!(
                "Compiled module dependency cycle includes \"{}\".",
                module.source_id
            ));
        }
        visiting.push(module.source_id.clone());
        if let AgentSourceBacking::Programmatic { dependencies, .. } = &module.binding.backing {
            for dependency_source_id in dependencies.iter().flatten().map(|(_, id)| id) {
                let Some(dependency) = modules
                    .iter()
                    .find(|m| m.source_id == *dependency_source_id)
                else {
                    return Err(compile_err!(
                        "Programmatic binding \"{}\" depends on missing binding \"{dependency_source_id}\".",
                        module.source_id
                    ));
                };
                visit(dependency, modules, ordered, visiting, visited)?;
            }
        }
        visiting.pop();
        visited.push(module.source_id.clone());
        ordered.push(module.clone());
        Ok(())
    }
    let mut ordered = Vec::new();
    let mut visited = Vec::new();
    for module in modules {
        visit(module, modules, &mut ordered, &mut Vec::new(), &mut visited)?;
    }
    Ok(ordered)
}

fn collect_bound_node_scopes(
    manifest: &CompiledAgentManifest,
) -> CompileResult<Vec<BoundNodeScope>> {
    let mut scopes = vec![BoundNodeScope {
        modules: collect_runtime_module_bindings_for_manifest(&manifest.node.resources)?,
        node_id: ROOT_COMPILED_AGENT_NODE_ID.to_string(),
    }];
    let mut subagents: Vec<_> = manifest.subagents.iter().collect();
    subagents.sort_by(|left, right| locale_compare(&left.node_id, &right.node_id));
    for subagent in subagents {
        scopes.push(BoundNodeScope {
            modules: collect_runtime_module_bindings_for_manifest(subagent.resources())?,
            node_id: subagent.node_id.clone(),
        });
    }
    Ok(scopes)
}
