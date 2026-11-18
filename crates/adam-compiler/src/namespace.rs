//! Module namespaces: the values a loaded slot module exports.
//!
//! eve loads a JS module namespace whose exports are definitions or zero-argument definition
//! factories, memoized per namespace (`memoizeModuleNamespaceFactories`). adam's slot modules
//! expand to `fn() -> Export`; a [`ModuleValue`] wraps such a factory and materializes it once.

use std::sync::{Arc, OnceLock};

use adam_definitions::Export;
use adam_definitions::source_ref::ModuleSourceRef;
use indexmap::IndexMap;

use crate::error::{CompileError, CompileResult};

/// A side-effect-free constructor of one export.
pub type ExportFactory = Arc<dyn Fn() -> CompileResult<Export> + Send + Sync>;

struct ModuleValueInner {
    factory: ExportFactory,
    source_factory: ExportFactory,
    cell: OnceLock<CompileResult<Export>>,
}

/// One export of a module namespace, materialized at most once per namespace instance.
#[derive(Clone)]
pub struct ModuleValue {
    inner: Arc<ModuleValueInner>,
}

impl ModuleValue {
    /// An already-materialized export.
    pub fn value(export: Export) -> Self {
        let value = Self::factory(Arc::new(move || Ok(export.clone())));
        let _ = value.materialize();
        value
    }

    /// A lazily-invoked definition factory.
    pub fn factory(factory: ExportFactory) -> Self {
        Self {
            inner: Arc::new(ModuleValueInner {
                source_factory: factory.clone(),
                factory,
                cell: OnceLock::new(),
            }),
        }
    }

    /// A constructor function pointer from a linked manifest.
    pub fn constructor(export: fn() -> Export) -> Self {
        Self::factory(Arc::new(move || Ok(export())))
    }

    /// Materializes the export, running the factory once for this value.
    pub fn materialize(&self) -> CompileResult<Export> {
        self.inner
            .cell
            .get_or_init(|| (self.inner.factory)())
            .clone()
    }

    /// Instantiates a fresh runtime value with its owning mount ancestry.
    pub fn scoped(&self, scope: adam_definitions::extension_scope::ExtensionConfigScope) -> Self {
        let source_factory = self.inner.source_factory.clone();
        let factory = source_factory.clone();
        Self {
            inner: Arc::new(ModuleValueInner {
                source_factory,
                factory: Arc::new(move || {
                    scope.run(|| factory()).map(|export| {
                        adam_definitions::extension_scoped_export::scope_export(export, &scope)
                    })
                }),
                cell: OnceLock::new(),
            }),
        }
    }

    /// Whether the factory already ran.
    pub fn is_materialized(&self) -> bool {
        self.inner.cell.get().is_some()
    }
}

impl std::fmt::Debug for ModuleValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.inner.cell.get() {
            Some(Ok(export)) => write!(f, "ModuleValue({export:?})"),
            Some(Err(error)) => write!(f, "ModuleValue(error: {error})"),
            None => f.write_str("ModuleValue(<pending>)"),
        }
    }
}

/// A loaded module's exports keyed by export name (`default` for the slot export).
#[derive(Clone, Debug, Default)]
pub struct ModuleNamespace {
    exports: Arc<IndexMap<String, ModuleValue>>,
}

impl ModuleNamespace {
    pub fn new(exports: IndexMap<String, ModuleValue>) -> Self {
        Self {
            exports: Arc::new(exports),
        }
    }

    /// A namespace whose `default` export is the given value.
    pub fn default_export(export: Export) -> Self {
        Self::new(IndexMap::from([(
            "default".to_string(),
            ModuleValue::value(export),
        )]))
    }

    /// A namespace whose `default` export is produced by a factory.
    pub fn default_factory(factory: ExportFactory) -> Self {
        Self::new(IndexMap::from([(
            "default".to_string(),
            ModuleValue::factory(factory),
        )]))
    }

    /// Creates independently memoized runtime factories for one node and extension mount.
    pub fn scoped(&self, scope: adam_definitions::extension_scope::ExtensionConfigScope) -> Self {
        Self::new(
            self.exports
                .iter()
                .map(|(name, value)| (name.clone(), value.scoped(scope.clone())))
                .collect(),
        )
    }

    pub fn get(&self, export_name: &str) -> Option<&ModuleValue> {
        self.exports.get(export_name)
    }

    pub fn export_names(&self) -> impl Iterator<Item = &str> {
        self.exports.keys().map(String::as_str)
    }

    /// `getAuthoredModuleExport` + `materializeAuthoredModuleExport`: the selected export's value,
    /// `None` when the namespace has no such export.
    pub fn selected(&self, source: &ModuleSourceRef) -> Option<CompileResult<Export>> {
        self.get(source.export_name.as_deref().unwrap_or("default"))
            .map(ModuleValue::materialize)
    }

    /// Identity comparison: two handles to the same loaded namespace.
    pub fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.exports, &other.exports)
    }
}

/// Wraps a namespace load failure with the authored-file identity.
pub fn describe_load_failure(
    kind: &str,
    export_name: Option<&str>,
    display_path: &str,
    error: &CompileError,
) -> CompileError {
    CompileError(format!(
        "Failed to execute the {kind} export \"{}\" from \"{display_path}\": {error}",
        export_name.unwrap_or("default")
    ))
}

#[cfg(test)]
mod mount_scope_tests {
    use super::*;
    use adam_definitions::extension::BoundExtensionConfig;
    use adam_definitions::extension_scope::ExtensionConfigScope;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn scope(value: &str) -> ExtensionConfigScope {
        ExtensionConfigScope::default().with_mount(
            value.into(),
            "pkg".into(),
            BoundExtensionConfig {
                package_name: "pkg".into(),
                config_json: serde_json::json!(value),
                config: Arc::new(()),
            },
        )
    }
    #[test]
    fn runtime_factory_is_independent_of_compiler_and_prior_runtime_memoization() {
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let namespace = ModuleNamespace::default_factory(Arc::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
            let description = ExtensionConfigScope::current()
                .and_then(|scope| scope.for_package("pkg"))
                .map(|config| config.config_json.as_str().unwrap().to_string())
                .unwrap_or_else(|| "compiler".into());
            Ok(Export::Tool(Arc::new(
                adam_definitions::ToolDefinition::new(
                    description,
                    Default::default(),
                    Arc::new(|_, _| {
                        Box::pin(async {
                            Ok(adam_definitions::ToolOutcome::Value(
                                serde_json::Value::Null,
                            ))
                        })
                    }),
                ),
            )))
        }));
        let source = ModuleSourceRef::new("tools/value", "tools/value.rs");
        let description = |namespace: &ModuleNamespace| {
            let Export::Tool(tool) = namespace.selected(&source).unwrap().unwrap() else {
                panic!("tool")
            };
            tool.description.clone()
        };
        assert_eq!(description(&namespace), "compiler");
        let first = namespace.scoped(scope("first"));
        assert_eq!(description(&first), "first");
        assert_eq!(description(&first), "first");
        let second = first.scoped(scope("second"));
        assert_eq!(description(&second), "second");
        assert_eq!(description(&first), "first");
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }
}
