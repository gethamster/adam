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
