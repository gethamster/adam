//! Namespace loading and lifecycle decisions for one node compilation
//! (`compiler/module-lifecycle.ts`).

use std::cell::RefCell;
use std::collections::HashSet;
use std::rc::Rc;

use indexmap::IndexMap;

use crate::error::CompileResult;
use crate::loader::{AuthoredModuleLoader, BindingNamespaceLoader};
use crate::manifest::CompiledAgentDefinition;
use crate::namespace::ModuleNamespace;
use crate::source_graph::{
    AgentModuleBinding, AgentSourceBacking, AgentSourceRegistry, CompiledModuleBinding,
    CompiledModuleUsage,
};

#[derive(Default)]
struct EvaluationState {
    bindings: IndexMap<String, AgentModuleBinding>,
    compile_loads: HashSet<String>,
    runtime_roots: HashSet<String>,
}

/// Owns namespace loading and lifecycle decisions for one node compilation.
pub struct NodeModuleEvaluationContext<'a> {
    state: Rc<RefCell<EvaluationState>>,
    loader: BindingNamespaceLoader<'a>,
}

impl<'a> NodeModuleEvaluationContext<'a> {
    pub fn new(
        registries: Vec<&'a AgentSourceRegistry>,
        authored: &'a dyn AuthoredModuleLoader,
    ) -> Self {
        let state = Rc::new(RefCell::new(EvaluationState::default()));
        let resolve_state = Rc::clone(&state);
        let record_state = Rc::clone(&state);
        let loader = BindingNamespaceLoader::new(
            registries,
            authored,
            Box::new(move |source_id| resolve_state.borrow().bindings.get(source_id).cloned()),
        )
        .with_on_load(Box::new(move |source_id| {
            record_state
                .borrow_mut()
                .compile_loads
                .insert(source_id.to_string());
        }));
        Self { state, loader }
    }

    pub fn set_bindings(&self, bindings: IndexMap<String, AgentModuleBinding>) {
        self.state.borrow_mut().bindings = bindings;
    }

    pub fn bindings(&self) -> IndexMap<String, AgentModuleBinding> {
        self.state.borrow().bindings.clone()
    }

    /// Drops one selected binding after its slot was disabled (eve deletes it from the shared
    /// bindings record; adam keeps a copy, so the evaluation context is updated explicitly).
    pub fn remove_binding(&self, source_id: &str) {
        self.state.borrow_mut().bindings.shift_remove(source_id);
    }

    pub fn load_namespace(&self, source_id: &str) -> CompileResult<ModuleNamespace> {
        self.loader.load(source_id)
    }

    pub fn loader(&self) -> &BindingNamespaceLoader<'a> {
        &self.loader
    }

    pub fn require_runtime_entry(&self, source_id: &str) {
        self.state
            .borrow_mut()
            .runtime_roots
            .insert(source_id.to_string());
    }

    pub fn finalize_bindings(&self) -> CompileResult<IndexMap<String, CompiledModuleBinding>> {
        let state = self.state.borrow();
        let runtime_entries = collect_runtime_entry_closure(&state.bindings, &state.runtime_roots)?;
        let mut compiled = IndexMap::new();
        for (source_id, binding) in &state.bindings {
            let usage = CompiledModuleUsage {
                compile: state.compile_loads.contains(source_id),
                runtime_entry: runtime_entries.contains(source_id),
            };
            if !usage.compile && !usage.runtime_entry {
                return Err(compile_err!(
                    "Selected module binding \"{source_id}\" has no compile or runtime usage."
                ));
            }
            compiled.insert(
                source_id.clone(),
                CompiledModuleBinding {
                    backing: binding.backing.clone(),
                    logical_path: binding.logical_path.clone(),
                    owner: binding.owner.clone(),
                    usage,
                },
            );
        }
        Ok(compiled)
    }
}

/// Marks authored config namespaces whose values must be resolved by the runtime.
pub fn mark_config_runtime_entries(
    config: &CompiledAgentDefinition,
    evaluation: &NodeModuleEvaluationContext<'_>,
) {
    if config.has_approval
        || config
            .limits
            .as_ref()
            .and_then(|limits| limits.session_usage)
            == Some(true)
    {
        evaluation.require_runtime_entry(&config.source.source_id);
    }
    if let Some(dynamic_model) = &config.dynamic_model {
        evaluation.require_runtime_entry(&dynamic_model.source_id);
    }
    if let Some(source) = config
        .model
        .as_ref()
        .and_then(|model| model.source.as_ref())
    {
        evaluation.require_runtime_entry(&source.source_id);
    }
    if let Some(source) = config
        .compaction
        .model
        .as_ref()
        .and_then(|model| model.source.as_ref())
    {
        evaluation.require_runtime_entry(&source.source_id);
    }
}

fn collect_runtime_entry_closure(
    bindings: &IndexMap<String, AgentModuleBinding>,
    roots: &HashSet<String>,
) -> CompileResult<HashSet<String>> {
    fn visit(
        source_id: &str,
        bindings: &IndexMap<String, AgentModuleBinding>,
        runtime_entries: &mut HashSet<String>,
        visiting: &mut Vec<String>,
    ) -> CompileResult<()> {
        if runtime_entries.contains(source_id) {
            return Ok(());
        }
        if visiting.iter().any(|id| id == source_id) {
            return Err(compile_err!(
                "Compiled module dependency cycle includes \"{source_id}\"."
            ));
        }
        let Some(binding) = bindings.get(source_id) else {
            return Err(compile_err!(
                "Runtime module entry \"{source_id}\" has no selected binding."
            ));
        };
        visiting.push(source_id.to_string());
        if let AgentSourceBacking::Programmatic { dependencies, .. } = &binding.backing {
            for dependency in dependencies.iter().flatten().map(|(_, id)| id) {
                visit(dependency, bindings, runtime_entries, visiting)?;
            }
        }
        visiting.pop();
        runtime_entries.insert(source_id.to_string());
        Ok(())
    }
    let mut runtime_entries = HashSet::new();
    let mut ordered_roots: Vec<&String> = roots.iter().collect();
    ordered_roots.sort();
    for root in ordered_roots {
        visit(root, bindings, &mut runtime_entries, &mut Vec::new())?;
    }
    Ok(runtime_entries)
}
