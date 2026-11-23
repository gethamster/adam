//! Loading module namespaces for selected bindings (`compiler/load-binding-namespace.ts`).

use std::cell::RefCell;
use std::collections::HashMap;

use indexmap::IndexMap;

use crate::error::CompileResult;
use crate::namespace::ModuleNamespace;
use crate::source_graph::{
    AgentModuleBinding, AgentSourceBacking, AgentSourceOwner, AgentSourceRegistry,
    load_programmatic_module_namespace,
};

/// Options a filesystem-backed module load receives.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthoredModuleLoadOptions<'a> {
    pub external_dependencies: &'a [String],
    /// Logical mount namespace when the module is owned by an extension.
    pub extension_scope_namespace: Option<String>,
}

/// Resolves the namespace of a filesystem-backed module. eve bundles and imports the file; adam
/// looks the module up in the linked manifest compiled into the binary.
pub trait AuthoredModuleLoader {
    fn load(
        &self,
        source_path: &str,
        options: AuthoredModuleLoadOptions<'_>,
    ) -> CompileResult<ModuleNamespace>;
}

/// A loader for tests and in-memory compiles: source path → namespace.
#[derive(Default)]
pub struct MapAuthoredModuleLoader {
    namespaces: HashMap<String, ModuleNamespace>,
    calls: RefCell<Vec<(String, Option<String>)>>,
}

impl MapAuthoredModuleLoader {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn insert(&mut self, source_path: impl Into<String>, namespace: ModuleNamespace) {
        self.namespaces.insert(source_path.into(), namespace);
    }
    pub fn with(mut self, source_path: impl Into<String>, namespace: ModuleNamespace) -> Self {
        self.insert(source_path, namespace);
        self
    }
    /// Every `(source_path, extension_scope_namespace)` load this loader served.
    pub fn calls(&self) -> Vec<(String, Option<String>)> {
        self.calls.borrow().clone()
    }
}

impl AuthoredModuleLoader for MapAuthoredModuleLoader {
    fn load(
        &self,
        source_path: &str,
        options: AuthoredModuleLoadOptions<'_>,
    ) -> CompileResult<ModuleNamespace> {
        self.calls.borrow_mut().push((
            source_path.to_string(),
            options.extension_scope_namespace.clone(),
        ));
        self.namespaces.get(source_path).cloned().ok_or_else(|| {
            compile_err!("Cannot find authored module \"{source_path}\" in the linked manifest.")
        })
    }
}

/// Derives the logical mount scope used while loading an extension module.
pub fn resolve_compiled_module_extension_scope_namespace(
    binding: &AgentModuleBinding,
) -> Option<String> {
    if let AgentSourceBacking::Filesystem {
        extension_scope: Some(scope),
        ..
    } = &binding.backing
    {
        return Some(scope.namespace.clone());
    }
    match &binding.owner {
        AgentSourceOwner::Extension { namespace, .. } => Some(namespace.clone()),
        _ => None,
    }
}

/// Resolves a selected binding by source id for [`BindingNamespaceLoader`].
pub type ResolveBindingFn<'a> = Box<dyn Fn(&str) -> Option<AgentModuleBinding> + 'a>;
/// Observes each namespace load by source id.
pub type OnLoadFn<'a> = Box<dyn Fn(&str) + 'a>;

/// Loads one node's selected bindings with dependency ordering and per-phase caching.
pub struct BindingNamespaceLoader<'a> {
    cache: RefCell<HashMap<String, ModuleNamespace>>,
    registries: Vec<&'a AgentSourceRegistry>,
    authored: &'a dyn AuthoredModuleLoader,
    resolve_binding: ResolveBindingFn<'a>,
    on_load: Option<OnLoadFn<'a>>,
}

impl<'a> BindingNamespaceLoader<'a> {
    pub fn new(
        registries: Vec<&'a AgentSourceRegistry>,
        authored: &'a dyn AuthoredModuleLoader,
        resolve_binding: ResolveBindingFn<'a>,
    ) -> Self {
        Self {
            cache: RefCell::new(HashMap::new()),
            registries,
            authored,
            resolve_binding,
            on_load: None,
        }
    }

    /// A loader over a fixed binding table.
    pub fn from_bindings(
        bindings: IndexMap<String, AgentModuleBinding>,
        registries: Vec<&'a AgentSourceRegistry>,
        authored: &'a dyn AuthoredModuleLoader,
    ) -> Self {
        Self::new(
            registries,
            authored,
            Box::new(move |source_id| bindings.get(source_id).cloned()),
        )
    }

    pub fn with_on_load(mut self, on_load: Box<dyn Fn(&str) + 'a>) -> Self {
        self.on_load = Some(on_load);
        self
    }

    /// Loads (and caches) the namespace for one selected binding.
    pub fn load(&self, source_id: &str) -> CompileResult<ModuleNamespace> {
        self.load_with_lineage(source_id, &[])
    }

    fn load_with_lineage(
        &self,
        source_id: &str,
        lineage: &[String],
    ) -> CompileResult<ModuleNamespace> {
        if lineage.iter().any(|id| id == source_id) {
            return Err(compile_err!(
                "Compiled binding dependency cycle includes \"{source_id}\"."
            ));
        }
        if let Some(cached) = self.cache.borrow().get(source_id) {
            return Ok(cached.clone());
        }
        let Some(binding) = (self.resolve_binding)(source_id) else {
            return Err(compile_err!(
                "Compiled binding dependency \"{source_id}\" is missing."
            ));
        };
        if let Some(on_load) = &self.on_load {
            on_load(source_id);
        }
        let mut next_lineage = lineage.to_vec();
        next_lineage.push(source_id.to_string());
        let namespace = self.load_binding_namespace(&binding, &next_lineage)?;
        self.cache
            .borrow_mut()
            .insert(source_id.to_string(), namespace.clone());
        Ok(namespace)
    }

    fn load_binding_namespace(
        &self,
        binding: &AgentModuleBinding,
        lineage: &[String],
    ) -> CompileResult<ModuleNamespace> {
        let loaded = match &binding.backing {
            AgentSourceBacking::Filesystem {
                external_dependencies,
                source_path,
                ..
            } => self.authored.load(
                source_path,
                AuthoredModuleLoadOptions {
                    external_dependencies,
                    extension_scope_namespace: resolve_compiled_module_extension_scope_namespace(
                        binding,
                    ),
                },
            ),
            AgentSourceBacking::Programmatic { dependencies, .. } => {
                let mut dependency_namespaces = IndexMap::new();
                for (alias, dependency_source_id) in dependencies.iter().flatten() {
                    dependency_namespaces.insert(
                        alias.clone(),
                        self.load_with_lineage(dependency_source_id, lineage)?,
                    );
                }
                load_programmatic_module_namespace(
                    &binding.backing,
                    &dependency_namespaces,
                    &self.registries,
                )
            }
            AgentSourceBacking::Resource { .. } => Err(compile_err!(
                "Resource-backed source \"{}\" has no module namespace.",
                binding.logical_path
            )),
        }?;
        Ok(
            match resolve_compiled_module_extension_scope_namespace(binding) {
                Some(namespace) => loaded.scoped(
                    adam_definitions::extension_scope::ExtensionConfigScope::state_only(format!(
                        "compile:{namespace}"
                    )),
                ),
                None => loaded,
            },
        )
    }
}
