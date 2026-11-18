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

/// `path` with every symlink resolved, when it exists on this machine. Link roots come from
/// `CARGO_MANIFEST_DIR` while discovery walks whatever path the process was started with, and
/// the two disagree whenever the project sits behind a symlink (macOS's `/var` ->
/// `/private/var` temp dirs, a symlinked checkout), so both sides meet on the canonical path.
pub(crate) fn canonical_path(path: &str) -> Option<String> {
    let canonical = std::fs::canonicalize(path).ok()?;
    let canonical = canonical.to_str()?;
    (canonical != path).then(|| canonical.to_string())
}

fn index_node(node: &LinkedNode, modules: &mut BTreeMap<String, fn() -> Export>) {
    let canonical_root = canonical_path(node.root);
    for module in node.modules {
        modules.insert(join(node.root, module.logical_path), module.export);
        if let Some(root) = &canonical_root {
            modules.insert(join(root, module.logical_path), module.export);
        }
    }
    for extension in node.extensions {
        for package_node in extension.package.nodes {
            index_node(package_node, modules);
        }
    }
}

/// The other members of the `agents/` workspace this binary links, set once by
/// `adam::entry::run_workspace`. A member's workspace-peer subagent (`subagent_workspace!`) reads
/// the peer's own config module at compile time, so the loader resolves peers' modules too.
static WORKSPACE_PEERS: std::sync::OnceLock<Vec<&'static LinkedManifest>> =
    std::sync::OnceLock::new();

/// Registers the manifests of every workspace member, so [`LinkedLoader`] also resolves the
/// peers' modules. Only the first call takes effect.
pub fn register_workspace_peers(manifests: Vec<&'static LinkedManifest>) {
    let _ = WORKSPACE_PEERS.set(manifests);
}

impl LinkedLoader {
    pub fn new(manifest: &LinkedManifest) -> Self {
        let mut modules = BTreeMap::new();
        for node in manifest.nodes {
            index_node(node, &mut modules);
        }
        for peer in WORKSPACE_PEERS.get().into_iter().flatten() {
            let mut peer_modules = BTreeMap::new();
            for node in peer.nodes {
                index_node(node, &mut peer_modules);
            }
            for (path, export) in peer_modules {
                modules.entry(path).or_insert(export);
            }
        }
        Self { modules }
    }

    /// Every linked source path.
    pub fn source_paths(&self) -> impl Iterator<Item = &str> {
        self.modules.keys().map(String::as_str)
    }

    /// The constructor for one absolute source path, matched as given or with its symlinks
    /// resolved.
    pub fn constructor(&self, source_path: &str) -> Option<fn() -> Export> {
        self.modules.get(source_path).copied().or_else(|| {
            canonical_path(source_path).and_then(|path| self.modules.get(&path).copied())
        })
    }
}

impl AuthoredModuleLoader for LinkedLoader {
    fn load(
        &self,
        source_path: &str,
        _options: AuthoredModuleLoadOptions<'_>,
    ) -> CompileResult<ModuleNamespace> {
        let constructor = self.constructor(source_path).ok_or_else(|| {
            compile_err!(
                "The authored module \"{source_path}\" is not linked into this binary. Rebuild the agent so build.rs links every slot under agent/."
            )
        })?;
        Ok(ModuleNamespace::default_factory(std::sync::Arc::new(
            move || Ok(constructor()),
        )))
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

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    fn leak(value: String) -> &'static str {
        Box::leak(value.into_boxed_str())
    }

    fn manifest(root: &'static str) -> LinkedManifest {
        let modules: &'static [LinkedModule] = Box::leak(Box::new([LinkedModule {
            logical_path: "tools/get_weather.rs",
            export: || Export::DisabledTool,
        }]));
        let nodes: &'static [LinkedNode] = Box::leak(Box::new([LinkedNode {
            root,
            logical_path: "",
            modules,
            resources: &[],
            extensions: &[],
        }]));
        LinkedManifest {
            generator: ("adam-build", "0.0.0"),
            discovery_json: "{}",
            module_map_source: "",
            packages: &[],
            nodes,
        }
    }

    #[test]
    fn linked_constructors_rematerialize_in_the_runtime_mount_scope() {
        use adam_definitions::extension::BoundExtensionConfig;
        use adam_definitions::extension_scope::ExtensionConfigScope;
        use adam_definitions::instructions::InstructionsDefinition;
        use std::sync::Arc;
        fn constructor() -> Export {
            let value = ExtensionConfigScope::current()
                .and_then(|scope| scope.for_package("fixture"))
                .map(|config| config.config_json["value"].as_str().unwrap().to_string())
                .unwrap_or_else(|| "compiler".into());
            Export::Instructions(Arc::new(InstructionsDefinition::system(value)))
        }
        fn content(namespace: &ModuleNamespace) -> String {
            let Export::Instructions(definition) =
                namespace.get("default").unwrap().materialize().unwrap()
            else {
                panic!("instructions")
            };
            definition.content.clone()
        }
        let loader = LinkedLoader {
            modules: BTreeMap::from([(
                "/fixture/instructions.rs".into(),
                constructor as fn() -> Export,
            )]),
        };
        let namespace = loader
            .load(
                "/fixture/instructions.rs",
                AuthoredModuleLoadOptions {
                    external_dependencies: &[],
                    extension_scope_namespace: None,
                },
            )
            .unwrap();
        assert!(!namespace.get("default").unwrap().is_materialized());
        assert_eq!(content(&namespace), "compiler");
        for value in ["east", "west"] {
            let scope = ExtensionConfigScope::default().with_mount(
                value.into(),
                "fixture".into(),
                BoundExtensionConfig {
                    package_name: "fixture".into(),
                    config_json: serde_json::json!({"value":value}),
                    config: Arc::new(()),
                },
            );
            assert_eq!(content(&namespace.scoped(scope)), value);
        }
        assert_eq!(content(&namespace), "compiler");
        assert!(ExtensionConfigScope::current().is_none());
    }

    /// A symlinked project root and its real path, like macOS's `/var/folders` temp dirs.
    fn symlinked_root() -> (tempfile::TempDir, String, String) {
        let dir = tempfile::tempdir().expect("tempdir");
        let real = dir.path().join("real-agent");
        std::fs::create_dir_all(real.join("agent/tools")).expect("mkdir");
        std::fs::write(real.join("agent/tools/get_weather.rs"), "").expect("write");
        let link = dir.path().join("linked-agent");
        std::os::unix::fs::symlink(&real, &link).expect("symlink");
        let real = std::fs::canonicalize(real.join("agent")).expect("canonical");
        let real = real.to_str().expect("utf-8").to_string();
        let link = link.join("agent").to_str().expect("utf-8").to_string();
        (dir, real, link)
    }

    #[test]
    fn a_module_linked_under_the_real_root_loads_through_a_symlinked_path() {
        let (_dir, real, link) = symlinked_root();
        let loader = LinkedLoader::new(&manifest(leak(real.clone())));
        assert!(
            loader
                .constructor(&format!("{link}/tools/get_weather.rs"))
                .is_some()
        );
        assert!(
            loader
                .constructor(&format!("{real}/tools/get_weather.rs"))
                .is_some()
        );
        assert!(
            loader
                .constructor(&format!("{link}/tools/missing.rs"))
                .is_none()
        );
    }

    #[test]
    fn a_module_linked_under_a_symlinked_root_loads_through_the_real_path() {
        let (_dir, real, link) = symlinked_root();
        let loader = LinkedLoader::new(&manifest(leak(link)));
        assert!(
            loader
                .constructor(&format!("{real}/tools/get_weather.rs"))
                .is_some()
        );
    }
}
