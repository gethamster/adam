//! The app-wide sandbox prewarm pass over the compiled agent graph
//! (`execution/sandbox/prewarm.ts`'s `prewarmSandboxes` / `prewarmAppSandboxes` /
//! `collectPrewarmTargets`).
//!
//! eve prewarms every node's sandbox template before serving (`eve start`, `eve dev` startup,
//! the Vercel build hook). adam's host runs this pass at boot (`adam::serve`), in the
//! background, and a session that reaches a node whose template is still missing prewarms it on
//! first use through the same cross-process template lock — so the two paths never build one
//! template twice.
//!
//! The backend-agnostic mechanics (the per-template lock, progress logs, reused/built counts)
//! live in `adam_sandbox::prewarm`; this module is the graph walk that produces its targets:
//! one per node that owns its sandbox (nodes inheriting their parent's sandbox are skipped) and
//! needs a template at all (the framework-default sandbox with no bootstrap and no seeds does not).

use std::sync::Arc;

use adam_compiler::manifest::CompiledWorkspaceResourceRoot;
use adam_definitions::sandbox::{
    SandboxBackend, SandboxBackendCreateInput, SandboxBackendHandle, SandboxBackendPrewarmInput,
    SandboxBackendPrewarmResult, SandboxBackendRuntimeContext, SandboxBackendSource, SandboxLogFn,
    SandboxSeedFile,
};
use adam_definitions::{BoxError, BoxFuture};
use adam_sandbox::prewarm::{PrewarmSummary, PrewarmTarget, prewarm_sandboxes};
use adam_sandbox::template_prewarm_lock::PrewarmLockClock;
use bytes::Bytes;

use crate::artifacts_source::RuntimeCompiledArtifactsSource;
use crate::graph::{ROOT_RUNTIME_AGENT_NODE_ID, ResolvedAgentGraphBundle};
use crate::loaders::resolve_runtime_compiler_artifact_paths;
use crate::runtime_session::get_active_runtime_session;
use crate::sandbox_keys::{
    create_runtime_sandbox_template_key, create_runtime_sandbox_template_plan,
};
use crate::sandbox_registry::RuntimeRegisteredSandbox;
use crate::workspace::materialize_workspace_directory;

/// Resolves the backend a node's sandbox runs on: the authored `sandbox.rs` backend, else the
/// process-wide default the host installed. `None` means no backend is available.
pub type ResolveSandboxBackendFn =
    Arc<dyn Fn(Option<&SandboxBackendSource>) -> Option<Arc<dyn SandboxBackend>> + Send + Sync>;

/// Optional override that intercepts every `backend.prewarm` call
/// (`SandboxBackendPrewarmDispatch`). Production never supplies one; tests record what the
/// orchestrator emits.
pub type SandboxBackendPrewarmDispatch = Arc<
    dyn Fn(
            Arc<dyn SandboxBackend>,
            SandboxBackendPrewarmInput,
        ) -> BoxFuture<'static, Result<SandboxBackendPrewarmResult, BoxError>>
        + Send
        + Sync,
>;

/// One node's own (non-inherited) sandbox.
#[derive(Clone, Debug)]
pub struct NodeSandbox {
    pub node_id: String,
    pub sandbox: RuntimeRegisteredSandbox,
}

/// Every node that owns its sandbox, sorted by node id (`collectNodeSandboxes`).
pub fn collect_node_sandboxes(graph: &ResolvedAgentGraphBundle) -> Vec<NodeSandbox> {
    let mut nodes: Vec<NodeSandbox> = std::iter::once(&graph.root)
        .chain(graph.nodes_by_node_id.values())
        .map(|node| NodeSandbox {
            node_id: node.node_id.clone(),
            sandbox: node.sandbox_registry().sandbox,
        })
        .filter(|node| owns_sandbox(&node.sandbox))
        .collect();
    nodes.sort_by(|left, right| left.node_id.cmp(&right.node_id));
    nodes.dedup_by(|left, right| left.node_id == right.node_id);
    nodes
}

/// Whether a node's registered sandbox is its own (not its parent's, selected through
/// `parent.sandbox`) and so needs its own template.
pub fn owns_sandbox(sandbox: &RuntimeRegisteredSandbox) -> bool {
    !sandbox.definition.inherits_parent && sandbox.inheritance.is_none()
}

/// Input for [`prewarm_node_sandboxes`] (`PrewarmSandboxesInput`).
pub struct PrewarmSandboxesInput {
    /// The stable application root templates are keyed and locked under.
    pub app_root: String,
    /// Where the compiled per-node workspace resource trees live (`.adam/compile`).
    pub compile_directory_path: String,
    pub compiled_artifacts_source: RuntimeCompiledArtifactsSource,
    pub nodes: Vec<NodeSandbox>,
    pub resolve_backend: ResolveSandboxBackendFn,
    pub log: Option<SandboxLogFn>,
    pub dispatch: Option<SandboxBackendPrewarmDispatch>,
    /// Consulted with the target signature before any backend call; `false` skips the pass
    /// because that exact set of templates is already warm.
    pub should_prewarm_signature: Option<Arc<dyn Fn(&str) -> bool + Send + Sync>>,
    /// Told the signature once every target is warm.
    pub on_prewarm_signature: Option<Arc<dyn Fn(&str) + Send + Sync>>,
    pub clock: Arc<dyn PrewarmLockClock + Send + Sync>,
}

struct CollectedTarget {
    target: PrewarmTarget,
    signature: String,
}

/// Prewarms every backend sandbox template the given nodes require (`prewarmSandboxes`).
pub async fn prewarm_node_sandboxes(
    input: PrewarmSandboxesInput,
) -> Result<PrewarmSummary, BoxError> {
    let collected = collect_prewarm_targets(&input)?;
    if collected.is_empty() {
        return Ok(PrewarmSummary::default());
    }
    let signature = create_prewarm_signature(&collected);
    if let Some(should) = &input.should_prewarm_signature
        && !should(&signature)
    {
        return Ok(PrewarmSummary::default());
    }

    let targets = collected
        .into_iter()
        .map(|collected| {
            let mut target = collected.target;
            if let Some(dispatch) = &input.dispatch {
                target.backend = Arc::new(DispatchedBackend {
                    inner: target.backend,
                    dispatch: dispatch.clone(),
                });
            }
            target
        })
        .collect();
    let summary = prewarm_sandboxes(
        &input.app_root,
        targets,
        input.log.clone(),
        input.clock.as_ref(),
    )
    .await?;
    if let Some(on_signature) = &input.on_prewarm_signature {
        on_signature(&signature);
    }
    Ok(summary)
}

/// Input for [`prewarm_app_sandboxes`].
pub struct PrewarmAppSandboxesInput {
    /// The authored application root; a disk artifacts source's own sandbox app root (a dev
    /// snapshot's stable root) wins over it.
    pub app_root: String,
    pub compiled_artifacts_source: RuntimeCompiledArtifactsSource,
    pub resolve_backend: ResolveSandboxBackendFn,
    pub log: Option<SandboxLogFn>,
    /// Intercepts every `backend.prewarm` call (tests only; see [`SandboxBackendPrewarmDispatch`]).
    pub dispatch: Option<SandboxBackendPrewarmDispatch>,
    pub clock: Arc<dyn PrewarmLockClock + Send + Sync>,
}

/// Loads the compiled graph for `compiled_artifacts_source` and prewarms every node's sandbox
/// template (`prewarmAppSandboxes` / `prewarmBuiltAppSandboxes`).
pub async fn prewarm_app_sandboxes(
    input: PrewarmAppSandboxesInput,
) -> Result<PrewarmSummary, BoxError> {
    let bundle = crate::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &input.compiled_artifacts_source,
        None,
    )
    .await?;
    // Seeds come from the source's own compile tree (a dev snapshot's), templates are keyed and
    // locked under the stable app root.
    let compile_directory_path = resolve_runtime_compiler_artifact_paths(
        input
            .compiled_artifacts_source
            .app_root()
            .unwrap_or(&input.app_root),
    )
    .compile_directory_path;
    let app_root = resolve_prewarm_app_root(&input.compiled_artifacts_source, input.app_root);
    prewarm_node_sandboxes(PrewarmSandboxesInput {
        compile_directory_path,
        app_root,
        compiled_artifacts_source: input.compiled_artifacts_source,
        nodes: collect_node_sandboxes(&bundle.graph),
        resolve_backend: input.resolve_backend,
        log: input.log,
        dispatch: input.dispatch,
        should_prewarm_signature: None,
        on_prewarm_signature: None,
        clock: input.clock,
    })
    .await
}

/// The stable application root templates are keyed under: a disk source's sandbox app root (a
/// dev snapshot points back at the authored root), else `app_root`.
pub fn resolve_prewarm_app_root(
    source: &RuntimeCompiledArtifactsSource,
    app_root: String,
) -> String {
    source
        .sandbox_app_root()
        .map(str::to_string)
        .unwrap_or(app_root)
}

fn collect_prewarm_targets(
    input: &PrewarmSandboxesInput,
) -> Result<Vec<CollectedTarget>, BoxError> {
    let session = get_active_runtime_session();
    let runtime_context = SandboxBackendRuntimeContext {
        app_root: input.app_root.clone(),
    };
    let mut targets = Vec::new();
    for node in &input.nodes {
        let definition = &node.sandbox.definition;
        let Some(backend) = (input.resolve_backend)(definition.backend.as_ref()) else {
            return Err(format!(
                "no sandbox backend is available to prewarm the sandbox of \"{}\"",
                format_label(&node.node_id)
            )
            .into());
        };
        let plan = create_runtime_sandbox_template_plan(
            definition,
            &node.sandbox.workspace_resource_root,
        )?;
        let Some(template_key) = create_runtime_sandbox_template_key(
            &session,
            backend.name(),
            &input.compiled_artifacts_source,
            &node.node_id,
            &definition.source.source_id,
            &plan,
        ) else {
            continue;
        };
        let signature = format!("{}:{}:{template_key}", backend.name(), node.node_id);
        targets.push(CollectedTarget {
            target: PrewarmTarget {
                label: format_label(&node.node_id),
                input: SandboxBackendPrewarmInput {
                    template_key,
                    bootstrap: definition.bootstrap.clone(),
                    log: None,
                    runtime_context: runtime_context.clone(),
                    seed_files: load_resource_root_seed_files(
                        &input.compile_directory_path,
                        &node.sandbox.workspace_resource_root,
                    )?,
                },
                backend,
            },
            signature,
        });
    }
    targets.sort_by(|left, right| left.target.label.cmp(&right.target.label));
    Ok(targets)
}

/// Materializes one node's compiled workspace resource tree into seed files; empty when the
/// resource root advertises nothing (`loadResourceRootSeedFiles`).
pub fn load_resource_root_seed_files(
    compile_directory_path: &str,
    workspace_resource_root: &CompiledWorkspaceResourceRoot,
) -> Result<Vec<SandboxSeedFile>, BoxError> {
    if workspace_resource_root.content_hash.is_none()
        && workspace_resource_root.root_entries.is_empty()
    {
        return Ok(Vec::new());
    }
    let directory =
        std::path::Path::new(compile_directory_path).join(&workspace_resource_root.logical_path);
    if !directory.is_dir() {
        return Ok(Vec::new());
    }
    Ok(materialize_workspace_directory(&directory)?
        .into_iter()
        .map(|file| SandboxSeedFile {
            path: file.path,
            content: Bytes::from(file.content),
        })
        .collect())
}

fn format_label(node_id: &str) -> String {
    if node_id == ROOT_RUNTIME_AGENT_NODE_ID {
        "root".to_string()
    } else {
        node_id.to_string()
    }
}

fn create_prewarm_signature(targets: &[CollectedTarget]) -> String {
    let mut signatures: Vec<&str> = targets
        .iter()
        .map(|target| target.signature.as_str())
        .collect();
    signatures.sort_unstable();
    signatures.join("\n")
}

/// Routes `prewarm` through a [`SandboxBackendPrewarmDispatch`] while keeping the inner
/// backend's name (which participates in the lock path and logs).
struct DispatchedBackend {
    inner: Arc<dyn SandboxBackend>,
    dispatch: SandboxBackendPrewarmDispatch,
}

impl SandboxBackend for DispatchedBackend {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn create(
        &self,
        input: SandboxBackendCreateInput,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
        self.inner.create(input)
    }

    fn prewarm(
        &self,
        input: SandboxBackendPrewarmInput,
    ) -> BoxFuture<'_, Result<SandboxBackendPrewarmResult, BoxError>> {
        (self.dispatch)(self.inner.clone(), input)
    }
}

#[cfg(test)]
#[path = "sandbox_prewarm_tests.rs"]
mod tests;
