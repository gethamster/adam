//! Process-scoped container for mutable runtime state (`runtime/sessions/runtime-session.ts`,
//! `runtime/loaders/bundled-artifacts.ts`).

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, LazyLock};

use adam_compiler::artifacts::CompileMetadata;
use adam_compiler::manifest::CompiledAgentManifest;
use adam_compiler::module_map::CompiledModuleMap;
use parking_lot::{Mutex, RwLock};

use crate::compiled_agent_cache::CompiledRuntimeAgentBundle;

/// Compiled artifacts installed in-process beside the linked constructors.
#[derive(Clone)]
pub struct BundledCompiledArtifacts {
    pub manifest: Arc<CompiledAgentManifest>,
    pub metadata: Option<Arc<CompileMetadata>>,
    pub module_map: Arc<CompiledModuleMap>,
}

/// Loads a live module map for a disk-backed manifest (the linked constructors live in the
/// binary, so the facade supplies this).
pub trait ModuleMapLoader: Send + Sync {
    fn load(
        &self,
        manifest: &CompiledAgentManifest,
        app_root: &str,
    ) -> Result<CompiledModuleMap, crate::BoxError>;
}

/// Cache slot for one compiled bundle: concurrent loaders share the in-flight initialization.
pub type BundleCacheSlot = Arc<tokio::sync::OnceCell<Arc<CompiledRuntimeAgentBundle>>>;

/// Holds installed compiled artifacts and compiled-agent bundle caches for one deployment.
pub struct RuntimeSession {
    /// Diagnostic identifier (`process-default` or a test label).
    pub id: String,
    compiled_artifacts: RwLock<Option<BundledCompiledArtifacts>>,
    module_map_loader: RwLock<Option<Arc<dyn ModuleMapLoader>>>,
    bundle_cache: Mutex<HashMap<String, BundleCacheSlot>>,
    bundle_cache_key_by_source_key: Mutex<HashMap<String, String>>,
}

impl std::fmt::Debug for RuntimeSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RuntimeSession")
            .field("id", &self.id)
            .finish()
    }
}

impl RuntimeSession {
    /// Creates a fresh, empty runtime session.
    pub fn new(id: impl Into<String>) -> Arc<Self> {
        Arc::new(Self {
            id: id.into(),
            compiled_artifacts: RwLock::new(None),
            module_map_loader: RwLock::new(None),
            bundle_cache: Mutex::new(HashMap::new()),
            bundle_cache_key_by_source_key: Mutex::new(HashMap::new()),
        })
    }

    pub fn compiled_artifacts(&self) -> Option<BundledCompiledArtifacts> {
        self.compiled_artifacts.read().clone()
    }

    pub fn module_map_loader(&self) -> Option<Arc<dyn ModuleMapLoader>> {
        self.module_map_loader.read().clone()
    }

    pub fn set_module_map_loader(&self, loader: Arc<dyn ModuleMapLoader>) {
        *self.module_map_loader.write() = Some(loader);
    }

    /// The cache slot for `cache_key`, evicting the previous key of the same source.
    pub fn bundle_slot(&self, source_key: &str, cache_key: &str) -> BundleCacheSlot {
        let mut by_source = self.bundle_cache_key_by_source_key.lock();
        let mut cache = self.bundle_cache.lock();
        if let Some(previous) = by_source.get(source_key)
            && previous != cache_key
        {
            cache.remove(previous);
        }
        by_source.insert(source_key.to_string(), cache_key.to_string());
        cache
            .entry(cache_key.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::OnceCell::new()))
            .clone()
    }

    /// Drops a slot whose initialization failed so the next caller retries.
    pub fn evict_bundle(&self, source_key: &str, cache_key: &str) {
        self.bundle_cache.lock().remove(cache_key);
        let mut by_source = self.bundle_cache_key_by_source_key.lock();
        if by_source.get(source_key).map(String::as_str) == Some(cache_key) {
            by_source.remove(source_key);
        }
    }

    /// Clears every cached bundle.
    pub fn clear_bundle_cache(&self) {
        self.bundle_cache.lock().clear();
        self.bundle_cache_key_by_source_key.lock().clear();
    }
}

/// Installs one bundled snapshot on a session, clearing caches when the snapshot changed.
pub fn set_runtime_session_compiled_artifacts(
    session: &RuntimeSession,
    input: BundledCompiledArtifacts,
) {
    let changed = {
        let installed = session.compiled_artifacts.read();
        match &*installed {
            None => true,
            Some(installed) => !is_same_compiled_artifact_snapshot(installed, &input),
        }
    };
    if changed {
        session.clear_bundle_cache();
    }
    *session.compiled_artifacts.write() = Some(input);
}

fn is_same_compiled_artifact_snapshot(
    installed: &BundledCompiledArtifacts,
    input: &BundledCompiledArtifacts,
) -> bool {
    let installed_hash = installed
        .metadata
        .as_ref()
        .map(|m| m.discovery.source_graph_hash.as_str());
    let input_hash = input
        .metadata
        .as_ref()
        .map(|m| m.discovery.source_graph_hash.as_str());
    match (installed_hash, input_hash) {
        (Some(a), Some(b)) if !a.is_empty() && !b.is_empty() => a == b,
        _ => {
            Arc::ptr_eq(&installed.manifest, &input.manifest)
                && Arc::ptr_eq(&installed.module_map, &input.module_map)
                && match (&installed.metadata, &input.metadata) {
                    (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                    (None, None) => true,
                    _ => false,
                }
        }
    }
}

static PROCESS_DEFAULT_SESSION: LazyLock<Arc<RuntimeSession>> =
    LazyLock::new(|| RuntimeSession::new("process-default"));

tokio::task_local! {
    static ACTIVE_RUNTIME_SESSION: Arc<RuntimeSession>;
}

/// The runtime session for the current call: the scoped session inside
/// [`with_runtime_session`], otherwise the process default.
pub fn get_active_runtime_session() -> Arc<RuntimeSession> {
    ACTIVE_RUNTIME_SESSION
        .try_with(|session| session.clone())
        .unwrap_or_else(|_| PROCESS_DEFAULT_SESSION.clone())
}

/// Runs `future` with `session` installed as the active runtime session.
pub async fn with_runtime_session<F: Future>(session: Arc<RuntimeSession>, future: F) -> F::Output {
    ACTIVE_RUNTIME_SESSION.scope(session, future).await
}

/// Installs one bundled snapshot on the active runtime session.
pub fn install_bundled_compiled_artifacts(input: BundledCompiledArtifacts) {
    set_runtime_session_compiled_artifacts(&get_active_runtime_session(), input);
}

/// Runs `future` with bundled artifacts installed on a fresh scoped session.
pub async fn with_bundled_compiled_artifacts<F: Future>(
    input: BundledCompiledArtifacts,
    session_id: Option<&str>,
    future: F,
) -> F::Output {
    let session = RuntimeSession::new(session_id.unwrap_or("bundled-compiled-artifacts"));
    set_runtime_session_compiled_artifacts(&session, input);
    with_runtime_session(session, future).await
}

/// The bundled snapshot of the active runtime session, if installed.
pub fn read_bundled_compiled_artifacts() -> Option<BundledCompiledArtifacts> {
    get_active_runtime_session().compiled_artifacts()
}
