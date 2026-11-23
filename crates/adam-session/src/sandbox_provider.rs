//! Installs sandbox access under [`SANDBOX_KEY`] for one harness step, and persists the
//! refreshed [`SandboxBackendSessionState`](adam_definitions::sandbox::SandboxBackendSessionState)
//! back onto the harness session at the step boundary
//! (`context/providers/sandbox.ts`).
//!
//! Mirrors [`adam_context::session_provider::SessionProvider`]: a zero-sized
//! [`FrameworkContextProvider`] whose `create` derives everything it needs from the active
//! context (the compiled bundle, the active channel adapter, the durable session id) and the
//! harness session's persisted `sandbox_state`, and whose `commit` captures the live sandbox's
//! reconnect record back onto the session so [`crate::durable_session_store`] carries it across
//! the next durable boundary.
//!
//! `adam-sandbox`'s [`ensure_sandbox_access`] takes an already-resolved backend, template key and
//! session key (see that module's doc comment): the resolution eve does inline in
//! `execution/sandbox/ensure.ts` by walking the compiled agent graph and the runtime sandbox
//! registry is this module's job, composing `adam-runtime`'s [`RuntimeSandboxRegistry`],
//! [`create_runtime_sandbox_template_plan`] and [`create_runtime_sandbox_keys`].
//!
//! Backend selection mirrors the model resolver: the facade installs a process-wide default via
//! [`install_default_sandbox_backend`] (an authored `sandbox.rs` backend override still wins per
//! session, matching eve's `defineSandbox({ backend })`).
//!
//! Scoping note: parent/child sandbox sharing (eve's `parentSandboxState` /
//! `sandboxSessionId` carried on the channel adapter state for a delegated subagent) is left to
//! `adam-subagents`, which owns that adapter state; this provider only ever computes an
//! independent sandbox for the active node's own session id, using
//! `registry.sandbox.inheritance.is_some()` (a sandbox that selects `parent.sandbox`) to decide
//! `owns_sandbox`.

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use adam_compiler::manifest::CompiledWorkspaceResourceRoot;
use adam_context::keys::{SANDBOX_KEY, SESSION_ID_KEY, SESSION_KEY};
use adam_context::provider::{FrameworkContextProvider, ProviderResult};
use adam_context::sandbox_access::SandboxAccess;
use adam_context::{ContextReaderExt, SharedContext, scoped};
use adam_definitions::context::SessionInfo;
use adam_definitions::sandbox::{
    SandboxBackend, SandboxBackendPrewarmInput, SandboxBackendRuntimeContext, SandboxBackendSource,
    SandboxBackendTags, SandboxBootstrapFn, SandboxSeedFile,
};
use adam_definitions::{BoxError, BoxFuture};
use adam_harness::types::{HarnessSession, StepResult};
use adam_runtime::compiled_agent_cache::CompiledRuntimeAgentBundle;
use adam_runtime::loaders::resolve_runtime_compiler_artifact_paths;
use adam_runtime::runtime_context_keys::{BUNDLE_KEY, CHANNEL_KEY};
use adam_runtime::runtime_session::get_active_runtime_session;
use adam_runtime::sandbox_keys::{
    CreateRuntimeSandboxKeysInput, create_runtime_sandbox_keys,
    create_runtime_sandbox_template_plan,
};
use adam_runtime::sandbox_registry::RuntimeSandboxRegistry;
use adam_runtime::types::ResolvedSandboxDefinition;
use adam_runtime::workspace::materialize_workspace_directory;
use adam_sandbox::ensure::{EnsureSandboxAccessInput, OnTemplateMissingFn, ensure_sandbox_access};
use adam_sandbox::prewarm::{PrewarmTarget, prewarm_sandboxes};
use adam_sandbox::state::SandboxState;
use adam_sandbox::template_prewarm_lock::{
    SandboxTemplatePrewarmLockInput, TokioPrewarmLockClock, wait_for_sandbox_template_prewarm_lock,
};
use bytes::Bytes;

mod credential_restore;
pub(crate) mod terminal_lookup;

/// Resolves the retained owning definition only. No lazy access, keys, setup or default selection.
pub(crate) fn terminal_cleanup_provider(
    context: &SharedContext,
    session: &crate::durable_session_store::DurableSessionState,
    reason: adam_definitions::sandbox::SandboxTerminalReason,
) -> Result<
    Option<(
        Arc<dyn SandboxBackend>,
        adam_definitions::sandbox::SandboxTerminalCleanupInput,
    )>,
    BoxError,
> {
    let Some(state) = session.session().sandbox_state.clone() else {
        return Ok(None);
    };
    let guard = context.lock();
    if guard
        .get(&SESSION_ID_KEY)
        .is_some_and(|id| id != &session.session_id)
    {
        return Err("Terminal sandbox context belongs to another session.".into());
    }
    let bundle = guard
        .get(&BUNDLE_KEY)
        .ok_or("Terminal sandbox cleanup has no retained compiled bundle.")?;
    let registry = bundle.node.sandbox_registry();
    if !resolve_owns_sandbox(&registry) {
        return Ok(None);
    }
    let backend=match registry.sandbox.definition.backend.as_ref() {
        Some(SandboxBackendSource::Value(backend))=>backend.clone(),
        Some(SandboxBackendSource::Factory(factory))=>factory(),
        None=>return Err("Terminal sandbox cleanup requires its retained explicit provider; default selection is not cleanup authority.".into()),
    };
    if backend.name() != state.backend_name {
        return Err("Terminal sandbox provider differs from persisted state.".into());
    }
    Ok(Some((
        backend,
        adam_definitions::sandbox::SandboxTerminalCleanupInput {
            state,
            session_id: session.session_id.clone(),
            reason,
        },
    )))
}

/// The framework sandbox provider (`sandboxProvider`).
#[derive(Clone, Copy, Debug, Default)]
pub struct SandboxProvider;

impl FrameworkContextProvider<HarnessSession, StepResult> for SandboxProvider {
    fn key_name(&self) -> &str {
        SANDBOX_KEY.name()
    }

    fn create<'a>(
        &'a self,
        ctx: &'a SharedContext,
        session: &'a HarnessSession,
    ) -> BoxFuture<'a, Result<Option<ProviderResult<HarnessSession>>, BoxError>> {
        Box::pin(async move {
            let (bundle, channel, channel_kind, session_id, session_info) = {
                let mut guard = ctx.lock();
                adam_context::credential_restore::clear_guarded_sandbox_access(&mut guard);
                let Some(bundle) = guard.get(&BUNDLE_KEY).cloned() else {
                    return Ok(None);
                };
                let channel = guard.get(&CHANNEL_KEY).cloned();
                let channel_kind = channel.as_ref().map(|adapter| adapter.kind.clone());
                let session_id = guard.require(&SESSION_ID_KEY)?.clone();
                // `SessionProvider` always runs first (`framework_providers` prepends it), so the
                // derived `Session` is already on the context by the time this provider runs.
                let session = guard.require(&SESSION_KEY)?;
                let session_info = SessionInfo {
                    id: session.session_id.clone(),
                    auth: session.auth.clone(),
                    turn: session.turn.clone(),
                    parent: session.parent.clone(),
                };
                (bundle, channel, channel_kind, session_id, session_info)
            };

            let source_id = channel
                .as_ref()
                .and_then(|adapter| credential_restore::github_source_id(&bundle, adapter));
            let mut input =
                match build_ensure_input(&bundle, &session_id, session_info, channel_kind, session)
                {
                    Ok(Some(input)) => input,
                    Ok(None) => return Ok(None),
                    Err(error) => {
                        // A missing backend is not fatal (matches `install_sandbox_access`'s boot
                        // behavior): a turn that never reaches for the sandbox keeps working, and a
                        // tool that does gets `SandboxAccess`'s own "unavailable" error.
                        tracing::warn!(%error, "sandbox backend is not available for this step");
                        return Ok(None);
                    }
                };
            if source_id.is_some() {
                input.backend = credential_restore::guard_backend(input.backend);
            }
            // Runs the authored `on_session` hook inside the same context scope the step is
            // running in (`contextStorage.run(ctx, callback)`), so it can call back into
            // `ctx.getSandbox()`/`ctx.getSkill()` like any other authored callback.
            let scope_ctx = ctx.clone();
            input.run_on_session_step = Some(Arc::new(move |fut| {
                let scope_ctx = scope_ctx.clone();
                Box::pin(async move { scoped(scope_ctx, fut).await })
            }));

            let access: Arc<dyn SandboxAccess> = ensure_sandbox_access(input);
            let mut guard = ctx.lock();
            guard.set_virtual_context(&SANDBOX_KEY, access.clone());
            if let Some(source_id) = source_id {
                let owner = bundle.clone();
                adam_context::credential_restore::bind_guarded_sandbox_access(
                    &mut guard,
                    session_id,
                    access,
                    Arc::new(move |context| {
                        context
                            .get(&BUNDLE_KEY)
                            .is_some_and(|current| Arc::ptr_eq(current, &owner))
                            && context.get(&CHANNEL_KEY).is_some_and(|current| {
                                credential_restore::github_source_id(&owner, current).as_ref()
                                    == Some(&source_id)
                            })
                    }),
                );
            }
            Ok(Some(ProviderResult::created()))
        })
    }

    fn commit<'a>(
        &'a self,
        ctx: &'a SharedContext,
        session: HarnessSession,
    ) -> BoxFuture<'a, Result<HarnessSession, BoxError>> {
        Box::pin(async move {
            let access: Option<Arc<dyn SandboxAccess>> = ctx.lock().get(&SANDBOX_KEY).cloned();
            let Some(access) = access else {
                return Ok(session);
            };
            match access.capture_state_for_commit().await {
                Ok(state) => Ok(HarnessSession {
                    sandbox_state: state,
                    ..session
                }),
                // No proven checkpoint update (untouched or uncertain capture): retain the prior
                // state. Only a successful explicit deletion may return Ok(None) to clear it.
                Err(_) => Ok(session),
            }
        })
    }
}

/// A direct call always has a fresh independent sandbox id, even when its template comes
/// from an inherited static definition. It owns that instance rather than a parent session.
pub(crate) fn standalone_sandbox_access(
    bundle: &Arc<CompiledRuntimeAgentBundle>,
    context: &SharedContext,
    session: &HarnessSession,
    info: SessionInfo,
) -> Result<Option<Arc<dyn SandboxAccess>>, BoxError> {
    let Some(mut input) = build_ensure_input(
        bundle,
        &session.session_id,
        info,
        Some("mcp".into()),
        session,
    )?
    else {
        return Ok(None);
    };
    input.owns_sandbox = true;
    let context = context.clone();
    input.run_on_session_step = Some(Arc::new(move |future| {
        let context = context.clone();
        Box::pin(async move { scoped(context, future).await })
    }));
    Ok(Some(ensure_sandbox_access(input)))
}

/// Resolves every piece `ensure_sandbox_access` needs from the compiled bundle's sandbox
/// registry, the durable session id and the harness session's persisted `sandbox_state`. `Ok(None)`
/// means this node has no compiled sandbox at all (never the case for a real compiled agent —
/// every node's registry carries a framework-default sandbox — but kept for symmetry with eve's
/// `registered === null` branch and for bundles built without a resolved graph).
fn build_ensure_input(
    bundle: &Arc<CompiledRuntimeAgentBundle>,
    session_id: &str,
    session_info: SessionInfo,
    channel_kind: Option<String>,
    session: &HarnessSession,
) -> Result<Option<EnsureSandboxAccessInput>, BoxError> {
    let registry: RuntimeSandboxRegistry = bundle.node.sandbox_registry();
    let (definition, template_node_id, workspace_resource_root) =
        match &registry.sandbox.inheritance {
            Some(inheritance) => (
                inheritance.definition.clone(),
                inheritance.node_id.clone(),
                inheritance.workspace_resource_root.clone(),
            ),
            None => (
                registry.sandbox.definition.clone(),
                bundle.node.node_id.clone(),
                registry.sandbox.workspace_resource_root.clone(),
            ),
        };
    let owns_sandbox = resolve_owns_sandbox(&registry);

    let backend = resolve_sandbox_backend(definition.backend.as_ref())?;
    let plan = create_runtime_sandbox_template_plan(&definition, &workspace_resource_root)?;
    let runtime_session = get_active_runtime_session();
    let keys = create_runtime_sandbox_keys(
        &runtime_session,
        CreateRuntimeSandboxKeysInput {
            backend_name: backend.name(),
            compiled_artifacts_source: &bundle.compiled_artifacts_source,
            node_id: &template_node_id,
            session_id,
            source_id: &definition.source.source_id,
            template_plan: &plan,
        },
    );

    let session_key = retained_owner_session_key(
        backend.name(),
        &keys.session_key,
        session_id,
        &session_info,
        session,
    )?;

    let app_root = bundle
        .compiled_artifacts_source
        .sandbox_app_root()
        .map(str::to_string)
        .unwrap_or_else(|| {
            std::env::current_dir()
                .map(|path| path.to_string_lossy().into_owned())
                .unwrap_or_else(|_| ".".to_string())
        });

    let tags: SandboxBackendTags = BTreeMap::from([
        ("agent".to_string(), tag_agent_name(bundle)),
        (
            "channel".to_string(),
            channel_kind.unwrap_or_else(|| "unknown".to_string()),
        ),
        ("sessionId".to_string(), session_id.to_string()),
    ]);

    let before_templated_create =
        build_before_templated_create(backend.name(), keys.template_key.as_deref(), &app_root);
    let on_template_missing = build_on_template_missing(
        backend.clone(),
        &definition,
        &keys.template_key,
        &workspace_resource_root,
        &app_root,
    );

    Ok(Some(EnsureSandboxAccessInput {
        backend,
        template_key: keys.template_key,
        session_key,
        app_root,
        owns_sandbox,
        tags: Some(tags),
        state: session.sandbox_state.clone().map(|inner| SandboxState {
            initialized: true,
            session: Some(inner),
        }),
        on_session: definition.on_session.clone(),
        session: session_info,
        on_template_missing,
        before_templated_create,
        run_on_session_step: None,
    }))
}

/// Preserve the existing physical resource identifier across a derivation upgrade.
/// A checkpoint from another owner is never authority to pin that resource.
fn retained_owner_session_key(
    backend_name: &str,
    derived: &str,
    owner: &str,
    info: &SessionInfo,
    session: &HarnessSession,
) -> Result<String, BoxError> {
    let Some(state) = session
        .sandbox_state
        .as_ref()
        .filter(|s| s.backend_name == backend_name)
    else {
        return Ok(derived.into());
    };
    if session.session_id != owner || info.id != owner || state.session_key.is_empty() {
        return Err("Sandbox checkpoint has no matching owning session identity.".into());
    }
    Ok(state.session_key.clone())
}

/// Whether the active node owns its sandbox, as opposed to sharing a parent's
/// (`context/providers/sandbox.ts`'s `ownsSandbox`, derived here from whether the compiled
/// registry resolved a `parent.sandbox` inheritance for this node).
fn resolve_owns_sandbox(registry: &RuntimeSandboxRegistry) -> bool {
    registry.sandbox.inheritance.is_none()
}

/// The agent name eve stamps on sandbox tags (`resolveTagAgentName`).
fn tag_agent_name(bundle: &Arc<CompiledRuntimeAgentBundle>) -> String {
    bundle
        .resolved_agent()
        .config
        .as_ref()
        .map(|config| config.name.clone())
        .unwrap_or_else(|| bundle.node.node_id.clone())
}

/// Resolves the backend an authored `sandbox.rs` selected, or the process-wide default installed
/// by [`install_default_sandbox_backend`] (mirrors `adam_session::model_resolver_from_context`'s
/// fallback to `default_model_resolver()`).
fn resolve_sandbox_backend(
    source: Option<&SandboxBackendSource>,
) -> Result<Arc<dyn SandboxBackend>, BoxError> {
    if let Some(source) = source {
        return Ok(match source {
            SandboxBackendSource::Value(backend) => backend.clone(),
            SandboxBackendSource::Factory(factory) => factory(),
        });
    }
    default_sandbox_backend().ok_or_else(|| {
        "no sandbox backend is installed for this runtime; call install_default_sandbox_backend() \
         before a session runs, or select one explicitly in the agent's sandbox.rs"
            .into()
    })
}

/// Waits out another process's in-flight prewarm of this node's template before opening a session
/// from it (`waitForSandboxTemplatePrewarmLock`).
fn build_before_templated_create(
    backend_name: &str,
    template_key: Option<&str>,
    app_root: &str,
) -> Option<OnTemplateMissingFn> {
    let template_key = template_key?.to_string();
    let backend_name = backend_name.to_string();
    let app_root = app_root.to_string();
    Some(Arc::new(move || {
        let template_key = template_key.clone();
        let backend_name = backend_name.clone();
        let app_root = app_root.clone();
        Box::pin(async move {
            wait_for_sandbox_template_prewarm_lock(
                SandboxTemplatePrewarmLockInput {
                    app_root: &app_root,
                    backend_name: &backend_name,
                    template_key: &template_key,
                    log: None,
                },
                &TokioPrewarmLockClock,
            )
            .await
        })
    }))
}

/// Builds the retry hook `ensure_sandbox_access` calls when the backend reports the requested
/// template was never provisioned. Scoped to the current node's own sandbox (unlike eve's
/// `prewarmAppSandboxes`, which walks the whole compiled graph at dev-server startup): a session
/// that reaches a node needing a template prewarms exactly that one, under the same cross-process
/// template lock every other prewarm path uses.
fn build_on_template_missing(
    backend: Arc<dyn SandboxBackend>,
    definition: &ResolvedSandboxDefinition,
    template_key: &Option<String>,
    workspace_resource_root: &CompiledWorkspaceResourceRoot,
    app_root: &str,
) -> Option<OnTemplateMissingFn> {
    let template_key = template_key.clone()?;
    let bootstrap: Option<SandboxBootstrapFn> = definition.bootstrap.clone();
    let label = workspace_resource_root.logical_path.clone();
    let workspace_resource_root = workspace_resource_root.clone();
    let app_root = app_root.to_string();
    let backend_for_target = backend;
    Some(Arc::new(move || {
        let backend = backend_for_target.clone();
        let bootstrap = bootstrap.clone();
        let template_key = template_key.clone();
        let label = label.clone();
        let workspace_resource_root = workspace_resource_root.clone();
        let app_root = app_root.clone();
        Box::pin(async move {
            let seed_files = collect_seed_files(&workspace_resource_root, &app_root)?;
            let target = PrewarmTarget {
                backend,
                label,
                input: SandboxBackendPrewarmInput {
                    template_key,
                    bootstrap,
                    log: None,
                    runtime_context: SandboxBackendRuntimeContext {
                        app_root: app_root.clone(),
                    },
                    seed_files,
                },
            };
            prewarm_sandboxes(&app_root, vec![target], None, &TokioPrewarmLockClock).await?;
            Ok(())
        })
    }))
}

/// Materializes the on-disk workspace resource tree for one node into prewarm seed files.
///
/// `app_root` is the already-resolved application root (`build_ensure_input`'s
/// `bundle.compiled_artifacts_source.sandbox_app_root()`, falling back to the process cwd for a
/// `Bundled` source — matching eve's `prewarmBuiltAppSandboxes`, which passes its own `appRoot`
/// into `collectPrewarmTargets` independently of the artifacts-source kind): the compiled
/// `.adam/compile/<node>/` resource tree lives on disk under it either way, so this walk never
/// needs to branch on the source kind itself.
fn collect_seed_files(
    workspace_resource_root: &CompiledWorkspaceResourceRoot,
    app_root: &str,
) -> Result<Vec<SandboxSeedFile>, BoxError> {
    let paths = resolve_runtime_compiler_artifact_paths(app_root);
    let directory = std::path::Path::new(&paths.compile_directory_path)
        .join(&workspace_resource_root.logical_path);
    if !directory.is_dir() {
        return Ok(Vec::new());
    }
    let files = materialize_workspace_directory(&directory)?;
    Ok(files
        .into_iter()
        .map(|file| SandboxSeedFile {
            path: file.path,
            content: Bytes::from(file.content),
        })
        .collect())
}

static DEFAULT_SANDBOX_BACKEND: RwLock<Option<Arc<dyn SandboxBackend>>> = RwLock::new(None);

/// Installs the process-wide default sandbox backend (the one `adam_sandbox::backend_registry`
/// selected at boot). Like the model resolver, a live backend cannot cross a durable boundary, so
/// the host installs one here and every step resolves through it unless an authored `sandbox.rs`
/// names its own.
pub fn install_default_sandbox_backend(backend: Arc<dyn SandboxBackend>) {
    *DEFAULT_SANDBOX_BACKEND
        .write()
        .unwrap_or_else(|error| error.into_inner()) = Some(backend);
}

/// The installed process-wide default sandbox backend, if any.
pub fn default_sandbox_backend() -> Option<Arc<dyn SandboxBackend>> {
    DEFAULT_SANDBOX_BACKEND
        .read()
        .unwrap_or_else(|error| error.into_inner())
        .clone()
}

/// Clears the process-wide default sandbox backend (tests only).
#[cfg(test)]
pub fn clear_default_sandbox_backend_for_test() {
    *DEFAULT_SANDBOX_BACKEND
        .write()
        .unwrap_or_else(|error| error.into_inner()) = None;
}

#[cfg(test)]
mod tests {
    use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
    use adam_runtime::sandbox_registry::{RuntimeRegisteredSandbox, RuntimeSandboxInheritance};

    use super::*;

    fn sandbox_definition(inherits_parent: bool) -> ResolvedSandboxDefinition {
        ResolvedSandboxDefinition {
            backend: None,
            bootstrap: None,
            on_session: None,
            description: None,
            inherits_parent,
            revalidation_key: None,
            source_hash: None,
            source: adam_definitions::source_ref::ModuleSourceRef::new("sandbox", "sandbox.ts"),
        }
    }

    fn workspace_resource_root() -> CompiledWorkspaceResourceRoot {
        CompiledWorkspaceResourceRoot {
            content_hash: None,
            logical_path: String::new(),
            root_entries: Vec::new(),
        }
    }

    /// `context/providers/sandbox.test.ts`: "passes the owning session identity to sandbox
    /// access" — eve's non-subagent channel path resolves `ownsSandbox: true`. The full
    /// `sandboxProvider.create` -> `ensureSandboxAccess` wiring for that flag is exercised end to
    /// end by `a_parked_and_resumed_session_reattaches_the_same_sandbox_session_key` below (both
    /// of its steps pass `owns_sandbox: true`); this isolates the registry-level computation
    /// `build_ensure_input` derives it from.
    #[test]
    fn owns_the_sandbox_when_the_registry_has_no_inheritance() {
        let registry = RuntimeSandboxRegistry {
            sandbox: RuntimeRegisteredSandbox {
                definition: sandbox_definition(false),
                workspace_resource_root: workspace_resource_root(),
                inheritance: None,
            },
        };
        assert!(resolve_owns_sandbox(&registry));
    }

    /// `context/providers/sandbox.test.ts`: the self-delegation sharing case's counterpart —
    /// a node that resolved a `parent.sandbox` inheritance does not own its sandbox.
    #[test]
    fn does_not_own_an_inherited_sandbox() {
        let registry = RuntimeSandboxRegistry {
            sandbox: RuntimeRegisteredSandbox {
                definition: sandbox_definition(false),
                workspace_resource_root: workspace_resource_root(),
                inheritance: Some(RuntimeSandboxInheritance {
                    definition: sandbox_definition(true),
                    node_id: "__root__".to_string(),
                    workspace_resource_root: workspace_resource_root(),
                }),
            },
        };
        assert!(!resolve_owns_sandbox(&registry));
    }

    #[tokio::test]
    async fn install_and_read_the_process_wide_default_backend() {
        struct StubBackend;
        impl SandboxBackend for StubBackend {
            fn name(&self) -> &str {
                "stub"
            }
            fn create(
                &self,
                _input: adam_definitions::sandbox::SandboxBackendCreateInput,
            ) -> BoxFuture<
                '_,
                Result<Box<dyn adam_definitions::sandbox::SandboxBackendHandle>, BoxError>,
            > {
                Box::pin(async { Err("unused".into()) })
            }
            fn prewarm(
                &self,
                _input: SandboxBackendPrewarmInput,
            ) -> BoxFuture<
                '_,
                Result<adam_definitions::sandbox::SandboxBackendPrewarmResult, BoxError>,
            > {
                Box::pin(async {
                    Ok(adam_definitions::sandbox::SandboxBackendPrewarmResult { reused: false })
                })
            }
        }
        assert!(default_sandbox_backend().is_none());
        install_default_sandbox_backend(Arc::new(StubBackend));
        assert_eq!(default_sandbox_backend().unwrap().name(), "stub");
        clear_default_sandbox_backend_for_test();
        assert!(default_sandbox_backend().is_none());
    }

    // --- park + resume reattaches the same sandbox session key -------------------------------
    //
    // Exercises the exact two functions `SandboxProvider::create` composes to rehydrate a
    // session's sandbox (`create_runtime_sandbox_keys` then `ensure_sandbox_access`), the same
    // way `build_ensure_input` does, without needing a full compiled agent bundle: one call
    // models the step that creates the sandbox and captures its state before the session parks;
    // a second call, fed that captured `sandbox_state` back in (exactly what
    // `crate::durable_session_store` round-trips through `HarnessSession.sandbox_state` across a
    // durable checkpoint), models the step that resumes after the park. Both calls derive their
    // session key from the same `RuntimeSandboxKeys::session_key` — `create_runtime_sandbox_keys`
    // is a pure function of its inputs (`adam-runtime`'s own `keys_are_stable_and_sanitized` test
    // covers that determinism directly) — so the two `ensure_sandbox_access` calls must open the
    // same backend session, and the second one's `create()` call must reattach to the first's
    // captured metadata rather than opening a fresh sandbox.

    use adam_definitions::BoxStream;
    use adam_definitions::context::{SessionAuth, SessionInfo as SandboxSessionInfo};
    use adam_definitions::sandbox::{
        SandboxBackendCreateInput, SandboxBackendHandle, SandboxBackendSessionState,
        SandboxCommandResult, SandboxDeleteOptions, SandboxNetworkPolicy, SandboxProcess,
        SandboxReadTextFileOptions, SandboxRemovePathOptions, SandboxRunOptions, SandboxSession,
        SandboxSpawnOptions,
    };
    use adam_protocol::SessionTurn;
    use bytes::Bytes;

    struct FakeSandboxSession;
    impl SandboxSession for FakeSandboxSession {
        fn id(&self) -> &str {
            "fake"
        }
        fn resolve_path(&self, path: &str) -> String {
            path.to_string()
        }
        fn run(
            &self,
            _options: SandboxRunOptions,
        ) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
            Box::pin(async {
                Ok(SandboxCommandResult {
                    exit_code: 0,
                    stdout: String::new(),
                    stderr: String::new(),
                })
            })
        }
        fn spawn(
            &self,
            _options: SandboxSpawnOptions,
        ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
            Box::pin(async { Err("unused".into()) })
        }
        fn read_file(
            &self,
            _path: &str,
        ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>>
        {
            Box::pin(async { Ok(None) })
        }
        fn read_binary_file(&self, _path: &str) -> BoxFuture<'_, Result<Option<Bytes>, BoxError>> {
            Box::pin(async { Ok(None) })
        }
        fn read_text_file(
            &self,
            _options: SandboxReadTextFileOptions,
        ) -> BoxFuture<'_, Result<Option<String>, BoxError>> {
            Box::pin(async { Ok(None) })
        }
        fn write_file(
            &self,
            _path: &str,
            _data: BoxStream<'static, Result<Bytes, BoxError>>,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn write_binary_file(
            &self,
            _path: &str,
            _data: Bytes,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn write_text_file(
            &self,
            _path: &str,
            _text: String,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn remove_path(
            &self,
            _options: SandboxRemovePathOptions,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn set_network_policy(
            &self,
            _policy: SandboxNetworkPolicy,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
    }

    struct FakeSandboxHandle {
        /// The exact `session_key` this handle was opened with (`create()`'s input), so
        /// `capture_state()` reports the real derived key rather than a value the test made up —
        /// otherwise `ensure_sandbox_access`'s reattach check (`persisted.session_key ==
        /// self.session_key`) could never see a match, defeating the point of this test.
        session_key: String,
    }
    impl SandboxBackendHandle for FakeSandboxHandle {
        fn session(&self) -> Arc<dyn SandboxSession> {
            Arc::new(FakeSandboxSession)
        }
        fn use_session(
            &self,
            _options: Option<adam_protocol::JsonValue>,
        ) -> BoxFuture<'_, Result<Arc<dyn SandboxSession>, BoxError>> {
            Box::pin(async { Ok(Arc::new(FakeSandboxSession) as Arc<dyn SandboxSession>) })
        }
        fn capture_state(&self) -> BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>> {
            let session_key = self.session_key.clone();
            Box::pin(async move {
                Ok(SandboxBackendSessionState {
                    backend_name: "fake-park-resume".into(),
                    metadata: serde_json::Map::from_iter([(
                        "container".to_string(),
                        serde_json::json!("c-123"),
                    )]),
                    session_key,
                })
            })
        }
        fn delete(&self, _options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn shutdown(&self) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
    }

    struct RecordingFakeBackend {
        /// The `existingMetadata` every `create()` call observed, in call order.
        seen_existing_metadata:
            Arc<parking_lot::Mutex<Vec<Option<serde_json::Map<String, adam_protocol::JsonValue>>>>>,
    }
    impl SandboxBackend for RecordingFakeBackend {
        fn name(&self) -> &str {
            "fake-park-resume"
        }
        fn create(
            &self,
            input: SandboxBackendCreateInput,
        ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
            self.seen_existing_metadata
                .lock()
                .push(input.existing_metadata.clone());
            let session_key = input.session_key.clone();
            Box::pin(async move {
                Ok(Box::new(FakeSandboxHandle { session_key }) as Box<dyn SandboxBackendHandle>)
            })
        }
        fn prewarm(
            &self,
            _input: SandboxBackendPrewarmInput,
        ) -> BoxFuture<'_, Result<adam_definitions::sandbox::SandboxBackendPrewarmResult, BoxError>>
        {
            Box::pin(async {
                Ok(adam_definitions::sandbox::SandboxBackendPrewarmResult { reused: false })
            })
        }
    }

    fn sandbox_session_info() -> SandboxSessionInfo {
        sandbox_session_info_for("sess-1")
    }

    fn sandbox_session_info_for(session_id: &str) -> SandboxSessionInfo {
        SandboxSessionInfo {
            id: session_id.into(),
            auth: SessionAuth::default(),
            turn: SessionTurn {
                id: "turn-1".into(),
                sequence: 0,
            },
            parent: None,
        }
    }

    #[tokio::test]
    async fn a_parked_and_resumed_session_reattaches_the_same_sandbox_session_key() {
        let runtime_session = adam_runtime::runtime_session::RuntimeSession::new("park-resume");
        let source = RuntimeCompiledArtifactsSource::Bundled;
        let plan = adam_runtime::sandbox_keys::RuntimeSandboxTemplatePlan::None;
        fn keys_input<'a>(
            source: &'a RuntimeCompiledArtifactsSource,
            plan: &'a adam_runtime::sandbox_keys::RuntimeSandboxTemplatePlan,
        ) -> CreateRuntimeSandboxKeysInput<'a> {
            CreateRuntimeSandboxKeysInput {
                backend_name: "fake-park-resume",
                compiled_artifacts_source: source,
                node_id: "__root__",
                session_id: "sess-1",
                source_id: "sandbox",
                template_plan: plan,
            }
        }

        // Step 1: a fresh session with no persisted `sandbox_state` (nothing to reattach to yet).
        let keys_step_1 = create_runtime_sandbox_keys(&runtime_session, keys_input(&source, &plan));
        let backend = Arc::new(RecordingFakeBackend {
            seen_existing_metadata: Arc::new(parking_lot::Mutex::new(Vec::new())),
        });
        let access_step_1 = ensure_sandbox_access(EnsureSandboxAccessInput {
            backend: backend.clone(),
            template_key: keys_step_1.template_key.clone(),
            session_key: keys_step_1.session_key.clone(),
            app_root: "/app".into(),
            owns_sandbox: true,
            tags: None,
            state: None,
            on_session: None,
            session: sandbox_session_info(),
            on_template_missing: None,
            before_templated_create: None,
            run_on_session_step: None,
        });
        access_step_1.get().await.expect("step 1 opens the sandbox");
        let captured = access_step_1
            .capture_state()
            .await
            .expect("step 1 captures the reconnect record");

        // The park: this is exactly the round trip `HarnessSession.sandbox_state` takes through
        // `DurableSessionState` at a durable checkpoint (serde JSON, ids only, never a live
        // handle) — proving the captured record survives it unchanged.
        let parked_json = serde_json::to_value(&captured).unwrap();
        let resumed_sandbox_state: SandboxBackendSessionState =
            serde_json::from_value(parked_json).unwrap();
        assert_eq!(resumed_sandbox_state, captured);

        // Step 2: the resumed session re-derives its sandbox keys from the same durable
        // session id — the same computation `SandboxProvider::create` performs on every step,
        // fresh, from context — and must land on the identical session key.
        let keys_step_2 = create_runtime_sandbox_keys(&runtime_session, keys_input(&source, &plan));
        assert_eq!(
            keys_step_2.session_key, keys_step_1.session_key,
            "a parked+resumed session must re-derive the same sandbox session key"
        );

        let access_step_2 = ensure_sandbox_access(EnsureSandboxAccessInput {
            backend: backend.clone(),
            template_key: keys_step_2.template_key,
            session_key: keys_step_2.session_key,
            app_root: "/app".into(),
            owns_sandbox: true,
            tags: None,
            state: Some(SandboxState {
                initialized: true,
                session: Some(resumed_sandbox_state),
            }),
            on_session: None,
            session: sandbox_session_info(),
            on_template_missing: None,
            before_templated_create: None,
            run_on_session_step: None,
        });
        access_step_2
            .get()
            .await
            .expect("step 2 reattaches to the sandbox");

        let calls = backend.seen_existing_metadata.lock();
        assert_eq!(calls.len(), 2, "one create() call per step");
        assert!(
            calls[0].is_none(),
            "step 1 had nothing to reattach to: {:?}",
            calls[0]
        );
        assert_eq!(
            calls[1]
                .as_ref()
                .and_then(|metadata| metadata.get("container")),
            Some(&serde_json::json!("c-123")),
            "step 2 must reattach using the metadata step 1 captured, not open a fresh sandbox"
        );
    }

    // --- reset releases the sandbox key, the next session's is genuinely distinct -------------
    //
    // Ports eve `execution/session-reset.integration.test.ts`'s "releases a parked continuation
    // token and initializes a fresh sandbox": the half `session_runtime.rs`'s
    // `reset_retires_the_session_and_its_address` does not cover — that the *next* session
    // created for the same continuation token gets a distinct sandbox instance, not the retired
    // session's. `session_runtime.rs`'s harness never reaches `SandboxProvider::create` (its
    // compiled bundle's mock-model turn never calls a sandbox-using tool, and `SandboxProvider`
    // is wired into the runtime only above this crate, in `adam/src/serve.rs`), so this drives
    // `create_runtime_sandbox_keys` + `ensure_sandbox_access` directly instead, the same seam
    // `a_parked_and_resumed_session_reattaches_the_same_sandbox_session_key` exercises above —
    // the exact computation `SandboxProvider::create` performs from a durable session id on every
    // step. A reset never carries the retired session's `sandbox_state` forward (there is no
    // captured state to hand to the next session), so both sessions here open with nothing to
    // reattach to; what this test proves is that they derive different keys and each opens its
    // own backend session rather than colliding.
    #[tokio::test]
    async fn a_session_created_after_reset_gets_a_fresh_distinct_sandbox_from_the_prior_one() {
        let runtime_session = get_active_runtime_session();
        let source = RuntimeCompiledArtifactsSource::Bundled;
        let plan = adam_runtime::sandbox_keys::RuntimeSandboxTemplatePlan::None;
        fn keys_input<'a>(
            source: &'a RuntimeCompiledArtifactsSource,
            plan: &'a adam_runtime::sandbox_keys::RuntimeSandboxTemplatePlan,
            session_id: &'a str,
        ) -> CreateRuntimeSandboxKeysInput<'a> {
            CreateRuntimeSandboxKeysInput {
                backend_name: "fake-reset",
                compiled_artifacts_source: source,
                node_id: "__root__",
                session_id,
                source_id: "sandbox",
                template_plan: plan,
            }
        }

        let backend = Arc::new(RecordingFakeBackend {
            seen_existing_metadata: Arc::new(parking_lot::Mutex::new(Vec::new())),
        });

        // The first session (eve's `first.runId`), released by a reset.
        let keys_first =
            create_runtime_sandbox_keys(&runtime_session, keys_input(&source, &plan, "first"));
        let access_first = ensure_sandbox_access(EnsureSandboxAccessInput {
            backend: backend.clone(),
            template_key: keys_first.template_key.clone(),
            session_key: keys_first.session_key.clone(),
            app_root: "/app".into(),
            owns_sandbox: true,
            tags: None,
            state: None,
            on_session: None,
            session: sandbox_session_info_for("first"),
            on_template_missing: None,
            before_templated_create: None,
            run_on_session_step: None,
        });
        access_first.get().await.expect("first session opens");

        // The session started for the same continuation token after the reset (eve's
        // `second.runId`): a durably distinct session id with no persisted `sandbox_state`.
        let keys_second =
            create_runtime_sandbox_keys(&runtime_session, keys_input(&source, &plan, "second"));
        assert_ne!(
            keys_second.session_key, keys_first.session_key,
            "the post-reset session must derive a distinct sandbox session key"
        );
        let access_second = ensure_sandbox_access(EnsureSandboxAccessInput {
            backend: backend.clone(),
            template_key: keys_second.template_key,
            session_key: keys_second.session_key,
            app_root: "/app".into(),
            owns_sandbox: true,
            tags: None,
            state: None,
            on_session: None,
            session: sandbox_session_info_for("second"),
            on_template_missing: None,
            before_templated_create: None,
            run_on_session_step: None,
        });
        access_second.get().await.expect("second session opens");

        let calls = backend.seen_existing_metadata.lock();
        assert_eq!(calls.len(), 2, "one create() call per session");
        assert!(
            calls[0].is_none(),
            "the first session opens with nothing to reattach to"
        );
        assert!(
            calls[1].is_none(),
            "the post-reset session must open a fresh sandbox, not reattach to the first's: {:?}",
            calls[1]
        );
    }

    // --- inherited sandbox resolves the parent's definition, not the child's own ---------------

    /// A minimal compiled bundle whose only meaningful content is `registry`: enough to drive
    /// [`build_ensure_input`] without compiling a real authored agent.
    fn minimal_bundle(registry: RuntimeSandboxRegistry) -> Arc<CompiledRuntimeAgentBundle> {
        let node = Arc::new(adam_runtime::graph::ResolvedRuntimeAgentNode {
            approval: None,
            session_usage_limit: None,
            agent: adam_runtime::types::ResolvedAgent {
                channels: Vec::new(),
                config: None,
                connections: Vec::new(),
                dynamic_connection_resolvers: Vec::new(),
                dynamic_instructions_resolvers: Vec::new(),
                dynamic_skill_resolvers: Vec::new(),
                dynamic_tool_resolvers: Vec::new(),
                metadata: adam_runtime::types::ResolvedAgentMetadata {
                    agent_root: String::new(),
                    app_root: String::new(),
                    diagnostics_summary: Default::default(),
                },
                instructions: Vec::new(),
                sandbox: sandbox_definition(false),
                workspace_resource_root: workspace_resource_root(),
                hooks: Vec::new(),
                memories: Vec::new(),
                skills: Vec::new(),
                tools: Vec::new(),
                workspace_spec: adam_runtime::workspace::WorkspaceRuntimeSpec {
                    root_entries: Vec::new(),
                },
            },
            channels: Vec::new(),
            hook_registry: Default::default(),
            node_id: "__root__".to_string(),
            sandbox_registry: parking_lot::RwLock::new(registry),
            source_id: None,
            subagent_registry: Default::default(),
            tool_registry: Default::default(),
            turn_agent: parking_lot::RwLock::new(adam_runtime::bootstrap::RuntimeTurnAgent {
                available_skills: Vec::new(),
                id: "root".to_string(),
                instructions: Vec::new(),
                initial_messages: Vec::new(),
                compaction_model: None,
                node_id: None,
                output_schema: None,
                reasoning: None,
                tools: Vec::new(),
                workspace_spec: adam_runtime::workspace::WorkspaceRuntimeSpec {
                    root_entries: Vec::new(),
                },
                model: adam_runtime::bootstrap::RuntimeTurnAgentModel::ConfigResolver,
            }),
        });
        Arc::new(CompiledRuntimeAgentBundle {
            adapter_registry: Arc::new(
                adam_channel::registry::create_runtime_adapter_registry(&[], &[])
                    .expect("empty adapter registry"),
            ),
            compiled_artifacts_source: RuntimeCompiledArtifactsSource::Bundled,
            graph: adam_runtime::graph::ResolvedAgentGraphBundle {
                module_map: Default::default(),
                nodes_by_node_id: std::collections::HashMap::new(),
                root: node.clone(),
            },
            module_map: Arc::new(adam_compiler::module_map::CompiledModuleMap {
                nodes: indexmap::IndexMap::new(),
            }),
            node_id: None,
            node,
        })
    }

    /// A backend that always fails: proves the child's own registered definition (as opposed to
    /// the inherited one) was never consulted.
    struct RefusingBackend;
    impl SandboxBackend for RefusingBackend {
        fn name(&self) -> &str {
            "child-must-not-be-used"
        }
        fn create(
            &self,
            _input: SandboxBackendCreateInput,
        ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
            Box::pin(async {
                Err("the child's own backend must never be used for an inherited sandbox".into())
            })
        }
        fn prewarm(
            &self,
            _input: SandboxBackendPrewarmInput,
        ) -> BoxFuture<'_, Result<adam_definitions::sandbox::SandboxBackendPrewarmResult, BoxError>>
        {
            Box::pin(async {
                Ok(adam_definitions::sandbox::SandboxBackendPrewarmResult { reused: false })
            })
        }
    }

    /// eve `execution/sandbox/ensure.test.ts`: "passes empty live options when a child inherits
    /// its parent sandbox". `build_ensure_input` must resolve the *inherited* definition (the
    /// parent's), not the registry's own top-level one, and open exactly one sandbox handle for
    /// it — mirroring eve's `open(provider, undefined, definition.environment, session)` call on
    /// the inherited path, which always passes empty/no per-call options.
    #[tokio::test]
    async fn passes_empty_live_options_when_a_child_inherits_its_parent_sandbox() {
        let parent_backend = Arc::new(RecordingFakeBackend {
            seen_existing_metadata: Arc::new(parking_lot::Mutex::new(Vec::new())),
        });

        let mut parent_definition = sandbox_definition(false);
        parent_definition.backend = Some(adam_definitions::sandbox::SandboxBackendSource::Value(
            parent_backend.clone(),
        ));
        let mut child_definition = sandbox_definition(true);
        child_definition.backend = Some(adam_definitions::sandbox::SandboxBackendSource::Value(
            Arc::new(RefusingBackend),
        ));

        let registry = RuntimeSandboxRegistry {
            sandbox: RuntimeRegisteredSandbox {
                definition: child_definition,
                workspace_resource_root: workspace_resource_root(),
                inheritance: Some(RuntimeSandboxInheritance {
                    definition: parent_definition,
                    node_id: "__root__".to_string(),
                    workspace_resource_root: workspace_resource_root(),
                }),
            },
        };
        let bundle = minimal_bundle(registry);

        let input = build_ensure_input(
            &bundle,
            "session-1",
            sandbox_session_info(),
            None,
            &HarnessSession::default(),
        )
        .expect("build_ensure_input succeeds")
        .expect("a sandbox is registered");

        let access = ensure_sandbox_access(input);
        access
            .get()
            .await
            .expect("the inherited (parent) backend opens the sandbox");

        assert_eq!(
            parent_backend.seen_existing_metadata.lock().len(),
            1,
            "the inherited (parent) backend must open exactly one sandbox"
        );
    }
    #[tokio::test]
    async fn derivation_upgrade_preserves_checkpointed_key_and_physical_metadata() {
        let backend = Arc::new(RecordingFakeBackend {
            seen_existing_metadata: Arc::new(parking_lot::Mutex::new(Vec::new())),
        });
        let mut definition = sandbox_definition(false);
        definition.backend = Some(SandboxBackendSource::Value(backend.clone()));
        let bundle = minimal_bundle(RuntimeSandboxRegistry {
            sandbox: RuntimeRegisteredSandbox {
                definition,
                workspace_resource_root: workspace_resource_root(),
                inheritance: None,
            },
        });
        let metadata = serde_json::json!({"container":"existing-before-derivation-upgrade"})
            .as_object()
            .unwrap()
            .clone();
        let session = HarnessSession {
            session_id: "sess-1".into(),
            sandbox_state: Some(SandboxBackendSessionState {
                backend_name: backend.name().into(),
                session_key: "previous-version-live-key".into(),
                metadata: metadata.clone(),
            }),
            ..Default::default()
        };
        let input = build_ensure_input(&bundle, "sess-1", sandbox_session_info(), None, &session)
            .unwrap()
            .unwrap();
        assert_eq!(input.session_key, "previous-version-live-key");
        let access = ensure_sandbox_access(input);
        access.get().await.unwrap();
        assert_eq!(*backend.seen_existing_metadata.lock(), vec![Some(metadata)]);
        assert_eq!(
            access
                .capture_state_for_commit()
                .await
                .unwrap()
                .unwrap()
                .session_key,
            "previous-version-live-key"
        );
    }

    #[test]
    fn checkpoint_key_pinning_requires_matching_owner_and_nonempty_identity() {
        let state = SandboxBackendSessionState {
            backend_name: "docker".into(),
            session_key: "retained".into(),
            metadata: Default::default(),
        };
        let session = HarnessSession {
            session_id: "sess-1".into(),
            sandbox_state: Some(state.clone()),
            ..Default::default()
        };
        assert_eq!(
            retained_owner_session_key(
                "docker",
                "new",
                "sess-1",
                &sandbox_session_info(),
                &session
            )
            .unwrap(),
            "retained"
        );
        assert!(
            retained_owner_session_key(
                "docker",
                "new",
                "another-owner",
                &sandbox_session_info(),
                &session
            )
            .is_err()
        );
        let wrong_info = sandbox_session_info_for("another-owner");
        assert!(
            retained_owner_session_key("docker", "new", "sess-1", &wrong_info, &session).is_err()
        );
        let empty = HarnessSession {
            sandbox_state: Some(SandboxBackendSessionState {
                session_key: String::new(),
                ..state
            }),
            ..session.clone()
        };
        assert!(
            retained_owner_session_key("docker", "new", "sess-1", &sandbox_session_info(), &empty)
                .is_err()
        );
        assert_eq!(
            retained_owner_session_key(
                "process",
                "new",
                "sess-1",
                &sandbox_session_info(),
                &session
            )
            .unwrap(),
            "new"
        );
    }
}
