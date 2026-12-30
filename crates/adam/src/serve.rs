//! Standing up one deployment from the linked manifest: `<bin> serve`, `<bin> adam-worker` and
//! `<bin> adam-invoke`.
//!
//! This is the assembly point the plan's `adam` facade row describes. Everything below already
//! exists in a lower crate; this module only decides *which* pieces one process runs and in what
//! order:
//!
//! | step | crate |
//! |---|---|
//! | compiled manifest + live module map | [`adam_compiler`] over [`crate::link::LinkedLoader`] |
//! | installed bundled artifacts | [`adam_runtime::runtime_session`] |
//! | durable store (`.adam/adam.db` / `ADAM_STORE=memory`) | [`adam_workflow`] |
//! | session workflows, framework workflow tools, model resolver | [`adam_session`] |
//! | sandbox backend selection | [`adam_sandbox`] + the linked backend crates |
//! | HTTP surface, worker, cron, drain | [`adam_host`] |

use std::path::{Path, PathBuf};
use std::sync::Arc;

use adam_compiler::artifacts::CompileMetadata;
use adam_compiler::manifest::CompiledAgentManifest;
use adam_compiler::module_map::{CompiledModuleMap, create_programmatic_compiled_module_map};
use adam_definitions::link::LinkedManifest;
use adam_host::config::{HostConfig, HostMode};
use adam_model::resolve::DefaultModelResolver;
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_session::{BundledCompiledArtifacts, install_bundled_compiled_artifacts};
use adam_session::workflow_registry::{
    register_framework_workflow_tools, register_session_workflows,
};
use adam_session::workflow_runtime::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::{
    Engine, EngineConfig, MemoryStore, SharedStore, SqliteStore, WorkflowRegistry,
};

#[path = "serve_deployments.rs"]
mod deployments;
pub use deployments::{COMPATIBLE_DEPLOYMENTS_ENV, FROZEN_ARTIFACTS_ENV};
#[path = "serve_state.rs"]
pub(crate) mod state;
pub use state::DEV_STATE_DIR_ENV;

use crate::channels::framework_channel_export;
use crate::compile::{compile_linked, compile_linked_in_workspace, linked_grammar};
use crate::link::LinkedLoader;

pub(crate) type BoxError = adam_definitions::BoxError;

/// Environment variable selecting the durable store: `memory` for a volatile engine, anything
/// else (or unset) opens `<app_root>/.adam/adam.db`.
pub const STORE_ENV: &str = "ADAM_STORE";
/// Overrides the application root the server compiles and stores under.
pub const APP_ROOT_ENV: &str = "ADAM_APP_ROOT";
/// Overrides the bind address (`host:port`); `PORT` alone is also honoured.
pub const BIND_ENV: &str = "ADAM_BIND";
/// Public origin used for absolute callback URLs.
pub const PUBLIC_URL_ENV: &str = "ADAM_PUBLIC_URL";
/// Dev-generation label folded into `dev:<generation>` deployment ids.
pub const GENERATION_ENV: &str = "ADAM_GENERATION";
/// Scripted mock-model catalog (see [`crate::models::mock()`]).
pub const MOCK_SCRIPT_ENV: &str = "ADAM_MOCK_SCRIPT";
/// Appends one JSON line per scripted mock-model request to this path, when set (see
/// [`crate::models::mock()`]). A test seam only: lets an e2e test spawning a real server process
/// assert on what the model actually saw (e.g. a recalled memory message) without a debug
/// endpoint.
pub const MOCK_CAPTURE_ENV: &str = "ADAM_MOCK_CAPTURE";
/// Overrides the SQLite database path (default `<app_root>/.adam/adam.db`).
pub const DB_ENV: &str = "ADAM_DB";
/// Overrides the authored `limits.sessionTimeoutMs`; `off` disables the deadline.
pub const SESSION_TIMEOUT_ENV: &str = "ADAM_SESSION_TIMEOUT_MS";

/// An execution journal supplied by an embedding host or test instead of [`open_store`].
#[derive(Clone)]
pub struct HostStore(pub SharedStore);

impl std::fmt::Debug for HostStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HostStore(..)")
    }
}

/// Parsed `serve` / `adam-worker` / `adam-invoke` options.
#[derive(Clone, Debug, Default)]
pub struct ServeOptions {
    /// The execution journal to use; [`open_store`] opens the default when unset.
    pub store: Option<HostStore>,
    /// Application root; defaults to `ADAM_APP_ROOT`, else the recorded build-time root when it
    /// still exists, else the current directory.
    pub app_root: Option<String>,
    /// `--bind HOST:PORT`: the full listen address; wins over `--host`/`--port`.
    pub bind: Option<String>,
    /// `--host HOST`: the interface to bind (default loopback).
    pub host: Option<String>,
    /// `--port PORT`: the port to listen on (default `$PORT`, then 3000).
    pub port: Option<String>,
    pub public_url: Option<String>,
    pub development: bool,
    /// Disable authored schedules on this production replica (Eve #5056).
    pub no_schedules: bool,
    /// `adam-invoke` only: the message to send.
    pub message: Option<String>,
}

impl ServeOptions {
    /// Parses the flags `serve`/`adam-worker`/`adam-invoke` share.
    pub fn parse(args: &[String]) -> Result<Self, String> {
        let mut options = ServeOptions::default();
        let mut index = 0;
        while index < args.len() {
            let arg = args[index].as_str();
            let mut take = |name: &str| -> Result<String, String> {
                index += 1;
                args.get(index)
                    .cloned()
                    .ok_or_else(|| format!("{name} needs a value"))
            };
            match arg {
                "--dev" | "--development" => options.development = true,
                "--no-schedules" => options.no_schedules = true,
                "--cwd" | "--app-root" => options.app_root = Some(take(arg)?),
                "--bind" => options.bind = Some(take(arg)?),
                "--host" => options.host = Some(take(arg)?),
                "--port" => options.port = Some(take(arg)?),
                "--public-url" => options.public_url = Some(take(arg)?),
                "--message" | "-m" => options.message = Some(take(arg)?),
                other if other.starts_with('-') => {
                    return Err(format!("unknown option `{other}`"));
                }
                other => {
                    if options.message.is_none() {
                        options.message = Some(other.to_string());
                    } else {
                        return Err(format!("unexpected argument `{other}`"));
                    }
                }
            }
            index += 1;
        }
        Ok(options)
    }
}

/// Resolves the application root this process serves.
pub fn resolve_app_root(manifest: &LinkedManifest, options: &ServeOptions) -> String {
    if let Some(root) = &options.app_root {
        return normalize(root);
    }
    if let Ok(root) = std::env::var(APP_ROOT_ENV)
        && !root.trim().is_empty()
    {
        return normalize(&root);
    }
    // The build-time agent root (`<app>/agent`); its parent is the application root.
    if let Some(node) = manifest.root() {
        let agent_root = Path::new(node.root);
        if let Some(app_root) = agent_root.parent()
            && app_root.join("Cargo.toml").exists()
        {
            return normalize(&app_root.to_string_lossy());
        }
    }
    std::env::current_dir()
        .map(|path| normalize(&path.to_string_lossy()))
        .unwrap_or_else(|_| ".".to_string())
}

fn normalize(path: &str) -> String {
    let trimmed = path.replace('\\', "/");
    let trimmed = trimmed.trim_end_matches('/');
    if trimmed.is_empty() {
        "/".to_string()
    } else {
        trimmed.to_string()
    }
}

/// The compiled artifacts one process serves, plus where they came from.
pub struct PreparedArtifacts {
    pub app_root: String,
    pub manifest: Arc<CompiledAgentManifest>,
    pub metadata: Option<Arc<CompileMetadata>>,
    pub module_map: Arc<CompiledModuleMap>,
}

/// Compiles the linked slots (writing `.adam/`) when the authored tree is present, otherwise
/// loads the already-frozen manifest beside the binary, and builds the live module map from the
/// linked constructors either way.
pub fn prepare_artifacts(
    manifest: &LinkedManifest,
    app_root: &str,
) -> Result<PreparedArtifacts, BoxError> {
    prepare_artifacts_with_mode(
        manifest,
        app_root,
        deployments::frozen_artifacts_from_environment()?,
    )
}

fn prepare_artifacts_with_mode(
    manifest: &LinkedManifest,
    app_root: &str,
    frozen: bool,
) -> Result<PreparedArtifacts, BoxError> {
    prepare_artifacts_in_state(manifest, app_root, frozen, None)
}

fn prepare_artifacts_in_state(
    manifest: &LinkedManifest,
    app_root: &str,
    frozen: bool,
    state_root: Option<&Path>,
) -> Result<PreparedArtifacts, BoxError> {
    let authored_tree_present = manifest
        .root()
        .map(|node| Path::new(node.root).is_dir())
        .unwrap_or(false);
    let (compiled, metadata) = if authored_tree_present && !frozen {
        let result = match state_root {
            Some(root) => {
                compile_linked_in_workspace(manifest, app_root, state::artifact_locations(root)?)
            }
            None => compile_linked(manifest, app_root),
        }
        .map_err(|error| -> BoxError { format!("{error}").into() })?;
        for line in adam_compiler::compile_agent::format_discover_warnings(&result.diagnostics) {
            eprintln!("{line}");
        }
        (Arc::new(result.manifest), Some(Arc::new(result.metadata)))
    } else {
        let session = adam_runtime::runtime_session::get_active_runtime_session();
        let source = RuntimeCompiledArtifactsSource::disk(app_root);
        let compiled = adam_runtime::loaders::load_compiled_manifest(&session, &source)
            .map_err(|error| -> BoxError {
                format!(
                    "{error}\nRun `<agent> adam-compile <app root>` (or `adam build`) before serving from a tree without authored sources."
                ).into()
            })?;
        let metadata = if frozen {
            let metadata = adam_runtime::loaders::load_compile_metadata(&session, &source)?
                .ok_or("Frozen artifacts require packaged compile metadata.")?;
            deployments::validate_frozen_snapshot(app_root, &compiled, &metadata)?;
            Some(metadata)
        } else {
            adam_runtime::loaders::load_compile_metadata(&session, &source)
                .ok()
                .flatten()
        };
        (compiled, metadata)
    };
    let module_map = Arc::new(build_module_map(manifest, &compiled)?);
    Ok(PreparedArtifacts {
        app_root: app_root.to_string(),
        manifest: compiled,
        metadata,
        module_map,
    })
}

/// Loads every runtime binding the compiled manifest requires out of the linked constructors.
pub fn build_module_map(
    manifest: &LinkedManifest,
    compiled: &CompiledAgentManifest,
) -> Result<CompiledModuleMap, BoxError> {
    let grammar = linked_grammar(manifest);
    let framework_registry =
        adam_tools::framework_registry(grammar.primary_extension, &framework_channel_export)
            .map_err(|error| -> BoxError { format!("{error}").into() })?;
    let loader = LinkedLoader::new(manifest);
    create_programmatic_compiled_module_map(compiled, &[&framework_registry], &loader)
        .map_err(|error| -> BoxError { format!("{error}").into() })
}

/// Installs the prepared artifacts as this process's bundled snapshot and returns the matching
/// runtime artifacts source.
pub fn install_artifacts(artifacts: &PreparedArtifacts) -> RuntimeCompiledArtifactsSource {
    install_bundled_compiled_artifacts(BundledCompiledArtifacts {
        manifest: artifacts.manifest.clone(),
        metadata: artifacts.metadata.clone(),
        module_map: artifacts.module_map.clone(),
    });
    RuntimeCompiledArtifactsSource::Bundled
}

/// The deployment id runs are pinned to (decision 5).
///
/// Production: `build:<sha256(compiled manifest hash + executable content digest)>`. Identical
/// immutable binaries retain the same id when moved. Changed binaries require explicit reviewed
/// compatibility admission before claiming prior runs. Development: `dev:<generation>`.
pub fn deployment_id(
    artifacts: &PreparedArtifacts,
    options: &ServeOptions,
) -> Result<String, BoxError> {
    if options.development {
        let generation = std::env::var(GENERATION_ENV)
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| "0".to_string());
        return Ok(format!("dev:{generation}"));
    }
    let manifest_hash = artifacts
        .metadata
        .as_ref()
        .map(|metadata| metadata.discovery.source_graph_hash.clone())
        .filter(|hash| !hash.is_empty())
        .unwrap_or_else(|| {
            adam_compiler::artifacts::create_content_hash(
                &adam_compiler::artifacts::serialize_artifact_json(&*artifacts.manifest),
            )
        });
    Ok(deployments::build_deployment_id(
        &manifest_hash,
        &deployments::binary_identity()?,
    ))
}

/// The run-level lease [`EngineConfig::lease_ms`] a worker claims a due run under. adam has no
/// separate cross-process backstop message the way eve's ownership lease
/// (`getInlineOwnershipLeaseSeconds`) does; this one lease is both the claim's expiry and the
/// window `Worker`'s in-process guard (`adam_workflow::Worker::spawn`) races against, so
/// `WORKFLOW_INLINE_OWNERSHIP_LEASE_SECONDS` overrides it the same way, clamped to `[1, 900]`
/// seconds, but an unset (or invalid) env var keeps [`EngineConfig::default`]'s tuned 30s rather
/// than jumping to eve's much longer 860s default, which would slow ordinary crash recovery.
fn inline_ownership_lease_ms() -> i64 {
    const ENV: &str = "WORKFLOW_INLINE_OWNERSHIP_LEASE_SECONDS";
    const MAX_SECONDS: i64 = 900;
    match std::env::var(ENV)
        .ok()
        .and_then(|value| value.parse::<i64>().ok())
        .filter(|seconds| *seconds >= 1)
    {
        Some(seconds) => seconds.min(MAX_SECONDS) * 1000,
        None => EngineConfig::default().lease_ms,
    }
}

/// Opens the execution journal: `<app_root>/.adam/adam.db` by default, or an in-memory engine
/// under `ADAM_STORE=memory`. The journal holds in-progress execution state (memoized steps,
/// paused sessions, stream chunks, run leases); a host that needs durable records copies them
/// out (ADR 0008). The harness has no server database.
pub async fn open_store(app_root: &str) -> Result<SharedStore, BoxError> {
    let kind = std::env::var(STORE_ENV).unwrap_or_default();
    if kind.eq_ignore_ascii_case("memory") {
        return Ok(Arc::new(MemoryStore::new()) as SharedStore);
    }
    let path = match std::env::var(DB_ENV).ok().filter(|v| !v.trim().is_empty()) {
        Some(path) => PathBuf::from(path),
        None => PathBuf::from(app_root).join(".adam").join("adam.db"),
    };
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    Ok(Arc::new(SqliteStore::open(&path).await?) as SharedStore)
}

/// Collects the values the compiled `instrumentation/<n>.*` slots exported.
///
/// `adam-discover`/`adam-compiler` discover and compile `instrumentation/` the same way they do
/// `hooks/`, but the compiled manifest does not model instrumentation as its own first-class
/// resource list (there is no `manifest.instrumentation` the way there is `manifest.hooks`) — a
/// selected candidate only ever contributes a runtime-entry binding (see
/// `ProjectedModuleKind::Instrumentation` in `adam-compiler`'s `normalize_manifest.rs`). So the
/// slots are read straight off the linked module map here: every binding whose logical path sits
/// under `instrumentation/` contributes its `default` export, in binding order.
pub fn instrumentation_exports(artifacts: &PreparedArtifacts) -> Vec<adam_definitions::Export> {
    let Some(node) = artifacts
        .module_map
        .nodes
        .get(adam_compiler::manifest::ROOT_COMPILED_AGENT_NODE_ID)
    else {
        return Vec::new();
    };
    let mut exports = Vec::new();
    for (source_id, binding) in &artifacts.manifest.bindings {
        if !binding.logical_path.starts_with("instrumentation/") {
            continue;
        }
        let Some(namespace) = node.modules.get(source_id) else {
            continue;
        };
        let Some(value) = namespace.get("default") else {
            continue;
        };
        match value.materialize() {
            Ok(export) => exports.push(export),
            Err(error) => {
                eprintln!(
                    "adam serve: instrumentation slot {} failed to load: {error}",
                    binding.logical_path
                );
            }
        }
    }
    exports
}

/// Installs the process instrumentation runtime and makes every durable turn step bind to it.
///
/// `--dev` with nothing declared falls back to the local `.adam/traces` store, which is what
/// `adam traces` reads.
pub fn install_instrumentation(
    artifacts: &PreparedArtifacts,
    app_root: &str,
    options: &ServeOptions,
) -> bool {
    adam_instrumentation_runtime::boot_instrumentation(
        adam_instrumentation_runtime::BootInstrumentationInput {
            exports: instrumentation_exports(artifacts),
            framework_version: crate::serve::FRAMEWORK_VERSION.to_string(),
            service_name: artifacts.manifest.config.name.clone(),
            app_root: PathBuf::from(app_root),
            development: options.development,
            env: std::env::vars().collect(),
        },
    )
    .is_some()
}

/// adam's own version, reported as `eve.version`/`agent.framework.version` on every span.
pub const FRAMEWORK_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Registers every workflow and process-wide hook a session needs, exactly once per process.
pub fn install_session_registrations(registry: &WorkflowRegistry) {
    register_session_workflows(registry);
    register_framework_workflow_tools();
    install_model_resolver();
}

/// Registers every authored `#[adam::workflow_tool]` body under its stable workflow id
/// (`adam_session::register_workflow_tools`), across the whole compiled graph (root node plus
/// every subagent node): a durable run resolves its body by workflow id, not by closure
/// identity, so the host must register every one it might ever need to replay before any session
/// runs. Without this, a step trying to execute one fails
/// `Tool "<name>" is not registered as a workflow in this deployment`.
pub async fn install_workflow_tool_registrations(
    source: &RuntimeCompiledArtifactsSource,
) -> Result<(), BoxError> {
    let bundle =
        adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(source, None).await?;
    let definitions = std::iter::once(&bundle.graph.root)
        .chain(bundle.graph.nodes_by_node_id.values())
        .flat_map(|node| node.tool_registry.tools_by_name.values())
        .filter_map(|registered| registered.definition.definition.as_ref());
    adam_session::register_workflow_tools(definitions);
    Ok(())
}

/// Installs the process-wide model resolver: direct provider keys and the AI gateway from the
/// environment (`adam_model::DefaultModelResolver`), plus any scripted mock catalog.
pub fn install_model_resolver() {
    crate::models::register_scripted_mock_models();
    adam_session::install_default_model_resolver(Arc::new(DefaultModelResolver::from_env()));
    // The dynamic-model lifecycle reads context-window metadata from the same AI Gateway catalog
    // the compiler uses; an unkeyed catalog still answers for public models.
    adam_session::install_default_model_catalog(Arc::new(
        adam_model::catalog::GatewayModelCatalog::new(
            std::env::var(adam_model::resolve::AI_GATEWAY_API_KEY_ENV)
                .ok()
                .filter(|value| !value.trim().is_empty()),
        ),
    ));
}

/// Prewarms every node's sandbox template in the background (eve's boot-time
/// `prewarmAppSandboxes` / `prewarmBuiltAppSandboxes`). Serving does not wait on it: a session
/// that reaches a node before its template is ready prewarms that template on first use under
/// the same cross-process lock, so the build is shared rather than repeated. A failure here
/// (no backend, daemon down) is logged and left to that first-use path to report.
pub fn spawn_sandbox_prewarm(source: RuntimeCompiledArtifactsSource, app_root: String) {
    use adam_definitions::sandbox::SandboxBackendSource;
    use adam_runtime::sandbox_prewarm::{PrewarmAppSandboxesInput, prewarm_app_sandboxes};
    let resolve_backend: adam_runtime::sandbox_prewarm::ResolveSandboxBackendFn =
        Arc::new(|source: Option<&SandboxBackendSource>| match source {
            Some(SandboxBackendSource::Value(backend)) => Some(backend.clone()),
            Some(SandboxBackendSource::Factory(factory)) => Some(factory()),
            None => adam_session::default_sandbox_backend(),
        });
    tokio::spawn(async move {
        let result = prewarm_app_sandboxes(PrewarmAppSandboxesInput {
            app_root,
            compiled_artifacts_source: source,
            resolve_backend,
            log: Some(Arc::new(|message: &str| tracing::info!("{message}"))),
            dispatch: None,
            clock: Arc::new(adam_sandbox::template_prewarm_lock::TokioPrewarmLockClock),
        })
        .await;
        if let Err(error) = result {
            tracing::warn!(
                %error,
                "sandbox template prewarm failed; templates will build on first use"
            );
        }
    });
}

/// Selects the sandbox backend for this process, installs it as the process-wide default
/// [`adam_session::install_default_sandbox_backend`] resolves through (mirroring how
/// [`install_model_resolver`] installs the model resolver), and reports its name for the startup
/// banner. Selection is `docker` by default and the host-subprocess `process` backend under
/// `ADAM_SANDBOX=process` or a dev server (decision 10). A missing backend is not fatal at boot:
/// only a turn that actually reaches for a sandbox needs one, and reporting the gap here is more
/// useful than refusing to serve; `adam_session::sandbox_provider::SandboxProvider` re-reports the
/// same "not available" condition per step for a turn that actually needs the sandbox.
pub fn install_sandbox_access(development: bool) -> Option<String> {
    // Backends register themselves with `inventory::submit!`, which only reaches the final
    // binary if the crate is actually linked; a dependency nothing names is dropped. Naming one
    // type from each backend crate is what pulls its registration in.
    let _linked: [&str; 2] = [
        std::any::type_name::<adam_sandbox_process::ProcessBackend>(),
        std::any::type_name::<adam_sandbox_docker::DockerBackend>(),
    ];
    struct Env(bool);
    impl adam_sandbox::env::SandboxEnv for Env {
        fn var(&self, name: &str) -> Option<String> {
            if self.0 && name == adam_sandbox::env::DEV_SERVER_ENV {
                return Some("1".to_string());
            }
            std::env::var(name).ok().filter(|v| !v.is_empty())
        }
    }
    let env = Env(development);
    // Decision 10's dev rule: `adam dev` / `serve --dev` runs the dependency-free host-subprocess
    // backend unless `ADAM_SANDBOX` names something else, so a developer never needs Docker
    // running to take a turn. Production falls through to the availability chain
    // (docker -> microvm -> shell).
    if development
        && adam_sandbox::env::forced_backend_name(&env).is_none()
        && let Some(process) = adam_sandbox::backend_registry::find_backend(
            adam_sandbox::backend_registry::PROCESS_BACKEND_NAME,
        )
    {
        let name = process.name().to_string();
        adam_session::install_default_sandbox_backend(process);
        tracing::info!(sandbox_backend = %name, "sandbox backend selected");
        return Some(name);
    }
    match adam_sandbox::backend_registry::default_backend(&env) {
        Ok(backend) => {
            let name = backend.name().to_string();
            adam_session::install_default_sandbox_backend(backend);
            tracing::info!(sandbox_backend = %name, "sandbox backend selected");
            Some(name)
        }
        Err(error) => {
            tracing::warn!(%error, "no sandbox backend is available");
            None
        }
    }
}

/// One fully assembled deployment: the engine, the session runtime and the host config.
pub struct Deployment {
    pub engine: Arc<Engine>,
    pub runtime: Arc<SessionRuntime>,
    pub host: HostConfig,
    pub deployment_id: String,
    pub sandbox_backend: Option<String>,
    pub app_root: String,
    /// Whether a process instrumentation runtime was installed at boot.
    pub instrumentation: bool,
}

/// Builds everything one `serve`/`adam-worker`/`adam-invoke` process needs.
pub async fn build_deployment(
    manifest: &'static LinkedManifest,
    options: &ServeOptions,
) -> Result<Deployment, BoxError> {
    let compatible_deployments = deployments::compatible_deployments_from_environment()?;
    let retire_unclaimed_after = deployments::retire_unclaimed_after_from_environment()?;
    crate::channels::set_development_mode(options.development);
    let app_root = resolve_app_root(manifest, options);
    // Generated channel modules read their stored credentials from this agent's vault.
    crate::channels::set_credential_root(&app_root);
    let state_root = state::from_environment(Path::new(&app_root), options.development)?;
    let storage_root = match &state_root {
        Some(root) => state::path_text(root)?,
        None => &app_root,
    };
    let artifacts = prepare_artifacts_in_state(
        manifest,
        &app_root,
        deployments::frozen_artifacts_from_environment()?,
        state_root.as_deref(),
    )?;
    let source = install_artifacts(&artifacts);
    let deployment_id = deployment_id(&artifacts, options)?;
    let sandbox_backend = install_sandbox_access(options.development);
    let instrumentation = install_instrumentation(&artifacts, storage_root, options);

    let store = match &options.store {
        Some(HostStore(store)) => store.clone(),
        None => open_store(storage_root).await?,
    };
    let registry = WorkflowRegistry::new();
    install_session_registrations(&registry);
    let engine = Engine::new(
        store,
        registry,
        EngineConfig {
            // A development binary is rebuilt constantly; adopting the previous generation's runs
            // is the whole point of `dev:<generation>` (decision 5).
            claim_any_deployment: options.development,
            compatible_deployments,
            retire_unclaimed_after,
            lease_ms: inline_ownership_lease_ms(),
            ..EngineConfig::for_deployment(deployment_id.clone())
        },
    );
    let runtime = SessionRuntime::new(
        engine.clone(),
        SessionRuntimeConfig {
            compiled_artifacts_source: source.clone(),
            node_id: None,
            session_timeout_ms: session_timeout_ms(&artifacts.manifest),
            model_calls_per_step: model_calls_per_step(&artifacts.manifest),
        },
    );

    let public_url = resolve_public_url(options);
    // `adam dev` hands each worker its control-plane origin; publishing the authored root beside
    // it makes the local-dev capability resolvable before the first request is served.
    let dev_env = |name: &str| std::env::var(name).ok().filter(|value| !value.is_empty());
    crate::self_modification::install_dev_capability(
        &app_root,
        options.development,
        dev_env(adam_runtime::LOCAL_DEV_CONTROL_URL_ENV).as_deref(),
    );
    let local_dev_transport_secret = options
        .development
        .then(|| dev_env(adam_runtime::DEVELOPMENT_WORKFLOW_SECRET_ENV))
        .flatten();
    let subagent_routing = crate::subagents::install_subagents(
        engine.clone(),
        source.clone(),
        public_url
            .as_deref()
            .map(with_public_route_prefix)
            .as_deref(),
    );
    // Only now load the compiled bundle: its adapter registry is a snapshot of the framework
    // adapters registered so far, and the subagent adapter `install_subagents` registers must be
    // in it for a parent to start a local child.
    install_workflow_tool_registrations(&source).await?;
    spawn_sandbox_prewarm(source.clone(), app_root.clone());
    let oauth = crate::connections::open_oauth_store(&app_root).await?;
    crate::connections::install_chatgpt_token_broker(&oauth);
    let connection_routing =
        crate::connections::connection_framework_routing(engine.clone(), oauth.pending.clone());
    let framework_route_handlers = adam_channel_eve::framework_routes::FrameworkRouteHandlers {
        session_callback: subagent_routing.session_callback,
        task_input: subagent_routing.task_input,
        connection_callback: connection_routing.connection_callback,
        oauth_callback: connection_routing.oauth_callback,
        workflow_webhook: Some(
            adam_session::workflow_webhook_route::workflow_webhook_route_handler(engine.clone()),
        ),
        activity: Some(adam_session::activity_route::activity_route_handler(
            engine.clone(),
        )),
    };

    let bind_addr = resolve_bind_addr(options)?;
    // The origin framework-owned callback URLs (interactive sign-in, workflow webhooks) are
    // minted against: the configured public URL, else this process's own loopback origin.
    let deployment_origin = public_url
        .clone()
        .unwrap_or_else(|| format!("http://{}", loopback_origin(bind_addr)));
    // `adam::connections::broker_authorization` connections build their brokers over these
    // stores, with the OAuth redirect registered against the same origin.
    crate::connections::install_oauth_runtime(&oauth, with_public_route_prefix(&deployment_origin));
    adam_session::workflow_callback_url::install_deployment_origin(deployment_origin);
    let clock: adam_workflow::SharedClock = Arc::new(adam_workflow::clock::SystemClock);
    let mut host = HostConfig::new(
        source,
        runtime.clone() as adam_channel::runtime::SharedRuntime,
        bind_addr,
        clock,
    )
    .with_engine(engine.clone())
    .with_framework_route_handlers(framework_route_handlers)
    .with_remote_agent_stream_headers_resolver(subagent_routing.stream_headers_resolver)
    .with_sweeper_interval(sweep_interval())
    .with_local_dev_transport_secret(local_dev_transport_secret)
    .with_mode(if options.development {
        HostMode::Development
    } else {
        HostMode::Production
    });
    if options.no_schedules {
        host = host.with_schedules_enabled(false);
    }
    if let Some(url) = public_url {
        host = host.with_public_url(url);
    }

    Ok(Deployment {
        engine,
        runtime,
        host,
        deployment_id,
        sandbox_backend,
        app_root,
        instrumentation,
    })
}

/// The public origin resolution `serve`/`adam-worker`/`adam-invoke` share: an explicit `--public-url`
/// flag, else [`PUBLIC_URL_ENV`], else none (a deployment with no public origin still serves, but
/// remote subagent dispatch and OAuth authorization fail closed on their absolute-URL steps).
fn resolve_public_url(options: &ServeOptions) -> Option<String> {
    options
        .public_url
        .clone()
        .or_else(|| std::env::var(PUBLIC_URL_ENV).ok())
        .filter(|value| !value.trim().is_empty())
}

/// `url` under this process's public mount (`EVE_PUBLIC_ROUTE_PREFIX`, set for each member of a
/// `serve --workspace` deployment): the base remote-child callbacks and OAuth redirects are
/// minted against, since the gateway only routes `/eve/<name>/v1/*` to this member. Workflow
/// callback URLs add the prefix themselves (`resolve_workflow_callback_base_url`).
fn with_public_route_prefix(url: &str) -> String {
    use adam_session::workflow_callback_url::{
        PUBLIC_ROUTE_PREFIX_ENV, normalize_public_route_prefix,
    };
    let base = url.trim_end_matches('/');
    match normalize_public_route_prefix(std::env::var(PUBLIC_ROUTE_PREFIX_ENV).ok().as_deref()) {
        Some(prefix) if !base.ends_with(&prefix) => format!("{base}{prefix}"),
        _ => url.to_string(),
    }
}

/// Overrides the retention-sweep interval (milliseconds); `off` disables the sweeper. Mainly a
/// test seam — e2e retention tests want a short interval rather than waiting out [`adam_host::config::DEFAULT_SWEEP_INTERVAL`].
pub const SWEEP_INTERVAL_ENV: &str = "ADAM_SWEEP_INTERVAL_MS";

fn sweep_interval() -> Option<std::time::Duration> {
    match std::env::var(SWEEP_INTERVAL_ENV) {
        Ok(raw) if raw.eq_ignore_ascii_case("off") => None,
        Ok(raw) => raw
            .trim()
            .parse::<u64>()
            .ok()
            .map(std::time::Duration::from_millis)
            .or(Some(adam_host::config::DEFAULT_SWEEP_INTERVAL)),
        Err(_) => Some(adam_host::config::DEFAULT_SWEEP_INTERVAL),
    }
}

/// The authored `limits.sessionTimeoutMs`, in [`SessionRuntimeConfig`]'s nested-option shape,
/// with an environment override for tests and short-lived deployments.
fn session_timeout_ms(manifest: &CompiledAgentManifest) -> Option<Option<i64>> {
    if let Ok(raw) = std::env::var(SESSION_TIMEOUT_ENV)
        && !raw.trim().is_empty()
    {
        return Some(if raw.eq_ignore_ascii_case("off") {
            None
        } else {
            raw.trim().parse::<i64>().ok()
        });
    }
    let limits = manifest.config.limits.as_ref()?;
    match limits.session_timeout_ms {
        Some(adam_protocol::Limit::Value(value)) => Some(Some(value as i64)),
        Some(adam_protocol::Limit::Off(_)) => Some(None),
        None => None,
    }
}

/// The authored `experimental.workflow.modelCallsPerStep`, defaulting to one.
fn model_calls_per_step(manifest: &CompiledAgentManifest) -> u32 {
    manifest
        .config
        .experimental
        .as_ref()
        .and_then(|experimental| experimental.workflow.as_ref())
        .and_then(|workflow| workflow.model_calls_per_step)
        .unwrap_or(1)
}

/// `HOST:PORT` from separate `--host`/`--port` flags, bracketing a bare IPv6 host.
fn join_host_port(host: &str, port: &str) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

/// The listen address `--bind`, or `--host`/`--port` (either alone keeps the other's default:
/// loopback, and `$PORT` then 3000), or `ADAM_BIND`, or `$PORT` on loopback.
fn requested_bind(options: &ServeOptions) -> Option<String> {
    if let Some(bind) = &options.bind {
        return Some(bind.clone());
    }
    if options.host.is_none() && options.port.is_none() {
        return None;
    }
    let port = options
        .port
        .clone()
        .or_else(|| std::env::var("PORT").ok().filter(|v| !v.trim().is_empty()))
        .unwrap_or_else(|| "3000".to_string());
    let host = options.host.as_deref().unwrap_or("127.0.0.1");
    Some(join_host_port(host, &port))
}

pub(crate) fn resolve_bind_addr(options: &ServeOptions) -> Result<std::net::SocketAddr, BoxError> {
    let raw = requested_bind(options)
        .or_else(|| {
            std::env::var(BIND_ENV)
                .ok()
                .filter(|v| !v.trim().is_empty())
        })
        .or_else(|| {
            std::env::var("PORT")
                .ok()
                .filter(|v| !v.trim().is_empty())
                .map(|port| format!("127.0.0.1:{port}"))
        })
        .unwrap_or_else(|| "127.0.0.1:3000".to_string());
    let raw = if raw.contains(':') {
        raw
    } else {
        format!("127.0.0.1:{raw}")
    };
    raw.parse()
        .map_err(|error| -> BoxError { format!("invalid bind address {raw:?}: {error}").into() })
}

/// `<bin> serve`: the full HTTP deployment.
pub async fn run_serve(
    manifest: &'static LinkedManifest,
    options: &ServeOptions,
) -> Result<(), BoxError> {
    let deployment = build_deployment(manifest, options).await?;
    let routes = adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &deployment.host.artifacts_source,
        None,
    )
    .await
    .map(|bundle| bundle.all_channels().len())
    .unwrap_or(0);
    eprintln!(
        "adam serve: deployment {} on {} (app root {}, sandbox {}, {routes} channel routes)",
        deployment.deployment_id,
        deployment.host.bind_addr,
        deployment.app_root,
        deployment.sandbox_backend.as_deref().unwrap_or("none")
    );
    let served = adam_host::serve(deployment.host).await;
    flush_instrumentation().await;
    shutdown_sandboxes().await;
    served
}

/// Sends the spans that are still queued. Bounded, so a silent backend cannot hold the process open.
async fn flush_instrumentation() {
    if let Some(runtime) = adam_instrumentation_runtime::get_instrumentation_runtime() {
        let flush = (runtime.force_flush)();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), flush).await;
    }
}

/// Shuts down every sandbox this process opened, once the host has drained
/// (`execution/sandbox/active-handles.ts`, `shutdownActiveSandboxHandles`). Each backend decides
/// what that means: a Docker session container is stopped (kept, so the durable session can
/// reattach) and parked off any egress network, and a process session's egress proxy stops.
/// Bounded, so a hung daemon cannot hold the process open.
async fn shutdown_sandboxes() {
    let log = |message: &str| tracing::warn!("{message}");
    let shutdown = adam_sandbox::shutdown_active_sandbox_handles(Some(&log));
    if tokio::time::timeout(std::time::Duration::from_secs(30), shutdown)
        .await
        .is_err()
    {
        tracing::warn!("timed out shutting down sandboxes after 30s");
    }
}

/// `<bin> adam-worker`: the durable worker and the sweeper, with no HTTP listener.
pub async fn run_worker(
    manifest: &'static LinkedManifest,
    options: &ServeOptions,
) -> Result<(), BoxError> {
    let deployment = build_deployment(manifest, options).await?;
    eprintln!(
        "adam worker: deployment {} (app root {})",
        deployment.deployment_id, deployment.app_root
    );
    let worker = deployment.engine.spawn_worker();
    adam_host::drain::shutdown_signal().await;
    worker.shutdown().await;
    flush_instrumentation().await;
    shutdown_sandboxes().await;
    Ok(())
}

/// `<bin> adam-invoke MESSAGE`: one session through the in-process runtime, printing the NDJSON
/// event stream the HTTP `/stream` route would have served.
pub async fn run_invoke(
    manifest: &'static LinkedManifest,
    options: &ServeOptions,
) -> Result<(), BoxError> {
    use adam_channel::adapter::ChannelAdapter;
    use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
    use adam_protocol::{RunMode, UserContent};
    use futures::StreamExt;

    let message = options
        .message
        .clone()
        .ok_or_else(|| -> BoxError { "adam-invoke needs a message".into() })?;
    let deployment = build_deployment(manifest, options).await?;
    let worker = deployment.engine.spawn_worker();
    let handle = deployment
        .runtime
        .create_session(RunInput::new(
            // The framework `http` adapter: a one-shot invocation is an ordinary stateless HTTP
            // -shaped session, and only registered adapter kinds survive the durable context
            // round-trip (`framework_adapters()`).
            ChannelAdapter::bare("http"),
            None,
            RunInputMessage {
                message: Some(UserContent::text(message)),
                ..Default::default()
            },
            RunMode::Conversation,
        ))
        .await?;
    eprintln!("session {}", handle.session_id);
    let mut events = handle.events;
    while let Some(event) = events.next().await {
        let event = event?;
        let terminal = matches!(
            event.event_type(),
            "session.waiting" | "session.completed" | "session.failed" | "session.ended"
        );
        println!("{}", serde_json::to_string(&event)?);
        if terminal {
            break;
        }
    }
    worker.shutdown().await;
    flush_instrumentation().await;
    shutdown_sandboxes().await;
    Ok(())
}

/// Installs the process log subscriber (`RUST_LOG`, defaulting to `info`). A second call is a
/// no-op, so embedding hosts that set up their own subscriber keep it.
pub fn install_tracing() {
    use tracing_subscriber::EnvFilter;
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,tower_http=warn,hyper=warn"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .try_init();
}

/// The stack of each runtime thread in an unoptimised build (plain `adam build`).
///
/// There every temporary of a function has its own place on the stack, and one turn runs through
/// several very long functions: it needs about 2 MiB before its first tool, which is all that a
/// thread gets by default. The size only reserves addresses; memory is used as the stack grows.
/// Optimised builds do not have this problem and keep the default.
const UNOPTIMISED_THREAD_STACK: usize = 16 * 1024 * 1024;

/// Runs an async entry point on a fresh multi-thread runtime.
pub fn block_on<F: std::future::Future<Output = Result<(), BoxError>>>(future: F) -> i32 {
    install_tracing();
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    if cfg!(debug_assertions) {
        builder.thread_stack_size(UNOPTIMISED_THREAD_STACK);
    }
    let runtime = match builder.enable_all().build() {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("cannot start the tokio runtime: {error}");
            return 1;
        }
    };
    match runtime.block_on(future) {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("{error}");
            1
        }
    }
}

/// The address a process can reach its own bound listener on: an unspecified bind address
/// (`0.0.0.0` / `::`) is reachable on the loopback interface of the same family.
pub(crate) fn loopback_origin(bind_addr: std::net::SocketAddr) -> String {
    match bind_addr.ip() {
        std::net::IpAddr::V4(ip) if ip.is_unspecified() => {
            format!("127.0.0.1:{}", bind_addr.port())
        }
        std::net::IpAddr::V6(ip) if ip.is_unspecified() => format!("[::1]:{}", bind_addr.port()),
        _ => bind_addr.to_string(),
    }
}

#[cfg(test)]
mod bind_tests {
    use super::*;

    fn parse(args: &[&str]) -> ServeOptions {
        ServeOptions::parse(&args.iter().map(|a| a.to_string()).collect::<Vec<_>>()).unwrap()
    }

    /// Eve #5056: one production replica may run without authored schedules.
    #[test]
    fn serves_can_disable_authored_schedules() {
        assert!(parse(&["--no-schedules"]).no_schedules);
        assert!(!parse(&[]).no_schedules);
    }

    #[test]
    fn host_and_port_combine_in_either_order() {
        for args in [
            ["--host", "0.0.0.0", "--port", "8080"],
            ["--port", "8080", "--host", "0.0.0.0"],
        ] {
            let options = parse(&args);
            assert_eq!(requested_bind(&options).as_deref(), Some("0.0.0.0:8080"));
            assert_eq!(
                resolve_bind_addr(&options).unwrap(),
                "0.0.0.0:8080".parse().unwrap()
            );
        }
    }

    #[test]
    fn port_alone_binds_loopback_and_bind_wins_over_host_and_port() {
        assert_eq!(
            requested_bind(&parse(&["--port", "4100"])).as_deref(),
            Some("127.0.0.1:4100")
        );
        assert_eq!(
            requested_bind(&parse(&[
                "--host",
                "0.0.0.0",
                "--bind",
                "10.0.0.1:9",
                "--port",
                "1"
            ]))
            .as_deref(),
            Some("10.0.0.1:9")
        );
    }

    #[test]
    fn a_bare_ipv6_host_is_bracketed() {
        let options = parse(&["--host", "::", "--port", "8080"]);
        assert_eq!(requested_bind(&options).as_deref(), Some("[::]:8080"));
        assert!(resolve_bind_addr(&options).is_ok());
    }
}
