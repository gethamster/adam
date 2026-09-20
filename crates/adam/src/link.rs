//! Resolving compiler module loads against the linked manifest compiled into the binary.

use std::collections::BTreeMap;

use adam_compiler::compile_err;
use adam_compiler::error::CompileResult;
use adam_compiler::loader::{AuthoredModuleLoadOptions, AuthoredModuleLoader};
use adam_compiler::namespace::ModuleNamespace;
use adam_definitions::Export;
use adam_definitions::link::{LinkedManifest, LinkedModule, LinkedNode};

/// The `AuthoredModuleLoader` for a linked manifest: absolute source path → the module's
/// `__adam_default()` constructor.
pub struct LinkedLoader {
    modules: BTreeMap<String, fn() -> Export>,
}

fn join(root: &str, logical_path: &str) -> String {
    if logical_path.is_empty() {
        root.to_string()
    } else if root.ends_with('/') {
        format!("{root}{logical_path}")
    } else {
        format!("{root}/{logical_path}")
    }
}

fn index_node(node: &LinkedNode, modules: &mut BTreeMap<String, fn() -> Export>) {
    for module in node.modules {
        modules.insert(join(node.root, module.logical_path), module.export);
    }
    for extension in node.extensions {
        for package_node in extension.package.nodes {
            index_node(package_node, modules);
        }
    }
}

impl LinkedLoader {
    pub fn new(manifest: &LinkedManifest) -> Self {
        let mut modules = BTreeMap::new();
        for node in manifest.nodes {
            index_node(node, &mut modules);
        }
        Self { modules }
    }

    /// Every linked source path.
    pub fn source_paths(&self) -> impl Iterator<Item = &str> {
        self.modules.keys().map(String::as_str)
    }

    /// The constructor for one absolute source path.
    pub fn constructor(&self, source_path: &str) -> Option<fn() -> Export> {
        self.modules.get(source_path).copied()
    }
}

impl AuthoredModuleLoader for LinkedLoader {
    fn load(
        &self,
        source_path: &str,
        _options: AuthoredModuleLoadOptions<'_>,
    ) -> CompileResult<ModuleNamespace> {
        let constructor = self.modules.get(source_path).ok_or_else(|| {
            compile_err!(
                "The authored module \"{source_path}\" is not linked into this binary. Rebuild the agent so build.rs links every slot under agent/."
            )
        })?;
        Ok(ModuleNamespace::default_export(constructor()))
    }
}

/// Every linked module of a manifest, flattened with its absolute path.
pub fn linked_modules(manifest: &LinkedManifest) -> Vec<(String, &'static LinkedModule)> {
    let mut out = Vec::new();
    for node in manifest.nodes {
        for module in node.modules {
            out.push((join(node.root, module.logical_path), module));
        }
    }
    out
}
