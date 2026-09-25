//! `execution/sandbox/prewarm.test.ts` and the graph-level cases of
//! `execution/sandbox/prewarm.scenario.test.ts`. eve compiles a scenario app and walks its
//! graph; these build the per-node registered sandboxes directly (what `collect_node_sandboxes`
//! reads off a resolved graph), so the orchestration itself is what is under test.

use std::sync::Arc;

use adam_compiler::manifest::CompiledWorkspaceResourceRoot;
use adam_definitions::sandbox::{
    SandboxBackend, SandboxBackendCreateInput, SandboxBackendHandle, SandboxBackendPrewarmInput,
    SandboxBackendPrewarmResult, SandboxBackendSource, SandboxBootstrapFn,
};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_definitions::{BoxError, BoxFuture};
use adam_sandbox::template_prewarm_lock::TokioPrewarmLockClock;
use parking_lot::Mutex;

use super::*;
use crate::sandbox_registry::{RuntimeRegisteredSandbox, RuntimeSandboxInheritance};
use crate::types::ResolvedSandboxDefinition;

struct TestBackend(&'static str);

impl SandboxBackend for TestBackend {
    fn name(&self) -> &str {
        self.0
    }
    fn create(
        &self,
        _input: SandboxBackendCreateInput,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
        Box::pin(async { Err("Unexpected create call.".into()) })
    }
    fn prewarm(
        &self,
        _input: SandboxBackendPrewarmInput,
    ) -> BoxFuture<'_, Result<SandboxBackendPrewarmResult, BoxError>> {
        Box::pin(async { Ok(SandboxBackendPrewarmResult { reused: true }) })
    }
}

#[derive(Clone, Debug)]
struct Recorded {
    template_key: String,
    app_root: String,
    seed_paths: Vec<String>,
    has_bootstrap: bool,
}

fn noop_bootstrap() -> SandboxBootstrapFn {
    Arc::new(|_context| Box::pin(async { Ok(()) }))
}

fn definition(bootstrap: bool, source_id: &str) -> ResolvedSandboxDefinition {
    ResolvedSandboxDefinition {
        backend: Some(SandboxBackendSource::Value(Arc::new(TestBackend("test")))),
        bootstrap: bootstrap.then(noop_bootstrap),
        on_session: None,
        description: None,
        inherits_parent: false,
        revalidation_key: bootstrap.then(|| "stable-bootstrap".to_string()),
        source_hash: Some(format!("{source_id}-source-hash")),
        source: ModuleSourceRef::new(source_id, format!("{source_id}.rs")),
    }
}

fn empty_root() -> CompiledWorkspaceResourceRoot {
    CompiledWorkspaceResourceRoot {
        content_hash: None,
        logical_path: String::new(),
        root_entries: Vec::new(),
    }
}

fn node(node_id: &str, bootstrap: bool) -> NodeSandbox {
    node_with_root(node_id, bootstrap, empty_root())
}

fn node_with_root(
    node_id: &str,
    bootstrap: bool,
    workspace_resource_root: CompiledWorkspaceResourceRoot,
) -> NodeSandbox {
    NodeSandbox {
        node_id: node_id.to_string(),
        sandbox: RuntimeRegisteredSandbox {
            definition: definition(bootstrap, &format!("agent/{node_id}/sandbox")),
            workspace_resource_root,
            inheritance: None,
        },
    }
}

fn resolve_backend() -> ResolveSandboxBackendFn {
    Arc::new(|source: Option<&SandboxBackendSource>| {
        Some(match source {
            Some(SandboxBackendSource::Value(backend)) => backend.clone(),
            Some(SandboxBackendSource::Factory(factory)) => factory(),
            None => Arc::new(TestBackend("default")) as Arc<dyn SandboxBackend>,
        })
    })
}

/// A dispatch that records every prewarm input and reports `reused`.
fn recording_dispatch(
    records: Arc<Mutex<Vec<Recorded>>>,
    reused: bool,
) -> SandboxBackendPrewarmDispatch {
    Arc::new(move |_backend, input: SandboxBackendPrewarmInput| {
        let records = records.clone();
        Box::pin(async move {
            if let Some(log) = &input.log {
                log("checking cached template image");
                log("reusing cached template image");
            }
            records.lock().push(Recorded {
                template_key: input.template_key.clone(),
                app_root: input.runtime_context.app_root.clone(),
                seed_paths: input
                    .seed_files
                    .iter()
                    .map(|file| file.path.clone())
                    .collect(),
                has_bootstrap: input.bootstrap.is_some(),
            });
            Ok(SandboxBackendPrewarmResult { reused })
        })
    })
}

fn input(
    app_root: &tempfile::TempDir,
    nodes: Vec<NodeSandbox>,
    records: Arc<Mutex<Vec<Recorded>>>,
) -> PrewarmSandboxesInput {
    let root = app_root.path().display().to_string();
    PrewarmSandboxesInput {
        compile_directory_path: resolve_runtime_compiler_artifact_paths(&root)
            .compile_directory_path,
        compiled_artifacts_source: RuntimeCompiledArtifactsSource::disk(root.clone()),
        app_root: root,
        nodes,
        resolve_backend: resolve_backend(),
        log: None,
        dispatch: Some(recording_dispatch(records, false)),
        should_prewarm_signature: None,
        on_prewarm_signature: None,
        clock: Arc::new(TokioPrewarmLockClock),
    }
}

fn records() -> Arc<Mutex<Vec<Recorded>>> {
    Arc::new(Mutex::new(Vec::new()))
}

fn snapshot_source(snapshot_root: String, app_root: &str) -> RuntimeCompiledArtifactsSource {
    RuntimeCompiledArtifactsSource::Disk {
        app_root: snapshot_root,
        module_map_loader_path: None,
        sandbox_app_root: Some(app_root.to_string()),
        durable_reference: None,
    }
}

// --- prewarm.test.ts --------------------------------------------------------------------------

/// "uses the stable sandbox app root for dev snapshot artifact sources"
#[tokio::test]
async fn uses_the_stable_sandbox_app_root_for_dev_snapshot_artifact_sources() {
    let app_root = tempfile::tempdir().unwrap();
    let root = app_root.path().display().to_string();
    let workspace_resource_root = CompiledWorkspaceResourceRoot {
        content_hash: Some("workspace-content-hash".to_string()),
        logical_path: "empty-resource-root".to_string(),
        root_entries: Vec::new(),
    };
    let mut keys = Vec::new();
    for snapshot in ["one", "two"] {
        let source = snapshot_source(
            format!("{root}/.adam/dev-runtime/snapshots/{snapshot}/app"),
            &root,
        );
        let recorded = records();
        let mut prewarm = input(
            &app_root,
            vec![node_with_root(
                ROOT_RUNTIME_AGENT_NODE_ID,
                true,
                workspace_resource_root.clone(),
            )],
            recorded.clone(),
        );
        prewarm.app_root = resolve_prewarm_app_root(&source, "/elsewhere".to_string());
        prewarm.compiled_artifacts_source = source;
        prewarm_node_sandboxes(prewarm).await.unwrap();

        let recorded = recorded.lock().clone();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].app_root, root);
        keys.push(recorded[0].template_key.clone());
    }
    assert_eq!(keys[0], keys[1]);
}

/// "skips backend prewarm when the sandbox signature is already warm"
#[tokio::test]
async fn skips_backend_prewarm_when_the_sandbox_signature_is_already_warm() {
    let app_root = tempfile::tempdir().unwrap();
    let recorded = records();
    let signatures = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen = signatures.clone();
    let mut prewarm = input(
        &app_root,
        vec![node(ROOT_RUNTIME_AGENT_NODE_ID, true)],
        recorded.clone(),
    );
    prewarm.should_prewarm_signature = Some(Arc::new(move |signature: &str| {
        seen.lock().push(signature.to_string());
        false
    }));
    let summary = prewarm_node_sandboxes(prewarm).await.unwrap();
    assert_eq!(summary, PrewarmSummary::default());
    assert!(recorded.lock().is_empty());
    assert_eq!(signatures.lock().len(), 1);
}

#[tokio::test]
async fn reports_the_signature_once_every_target_is_warm() {
    let app_root = tempfile::tempdir().unwrap();
    let reported = Arc::new(Mutex::new(Vec::<String>::new()));
    let sink = reported.clone();
    let mut prewarm = input(
        &app_root,
        vec![node(ROOT_RUNTIME_AGENT_NODE_ID, true), node("alpha", true)],
        records(),
    );
    prewarm.on_prewarm_signature = Some(Arc::new(move |signature: &str| {
        sink.lock().push(signature.to_string());
    }));
    prewarm_node_sandboxes(prewarm).await.unwrap();
    let reported = reported.lock().clone();
    assert_eq!(reported.len(), 1);
    assert_eq!(reported[0].lines().count(), 2);
    assert!(reported[0].contains("test:__root__:"), "{}", reported[0]);
}

// --- prewarm.scenario.test.ts (graph level) ----------------------------------------------------

/// "skips framework default sandbox templates when nodes have no seeds or bootstrap"
#[tokio::test]
async fn skips_framework_default_sandbox_templates_when_nodes_have_no_seeds_or_bootstrap() {
    let app_root = tempfile::tempdir().unwrap();
    let recorded = records();
    prewarm_node_sandboxes(input(
        &app_root,
        vec![
            node(ROOT_RUNTIME_AGENT_NODE_ID, false),
            node("alpha", false),
            node("bravo", false),
        ],
        recorded.clone(),
    ))
    .await
    .unwrap();
    assert!(recorded.lock().is_empty());
}

/// "skips empty default subagent templates when only the root authors a sandbox"
#[tokio::test]
async fn skips_empty_default_subagent_templates_when_only_the_root_authors_a_sandbox() {
    let app_root = tempfile::tempdir().unwrap();
    let recorded = records();
    prewarm_node_sandboxes(input(
        &app_root,
        vec![
            node(ROOT_RUNTIME_AGENT_NODE_ID, true),
            node("alpha", false),
            node("bravo", false),
        ],
        recorded.clone(),
    ))
    .await
    .unwrap();
    let recorded = recorded.lock().clone();
    assert_eq!(recorded.len(), 1);
    assert!(recorded[0].has_bootstrap);
}

/// "prewarms one template per node when every node authors a sandbox"
#[tokio::test]
async fn prewarms_one_template_per_node_when_every_node_authors_a_sandbox() {
    let app_root = tempfile::tempdir().unwrap();
    let recorded = records();
    prewarm_node_sandboxes(input(
        &app_root,
        vec![
            node(ROOT_RUNTIME_AGENT_NODE_ID, true),
            node("alpha", true),
            node("bravo", true),
            node("charlie", true),
        ],
        recorded.clone(),
    ))
    .await
    .unwrap();
    let keys: std::collections::BTreeSet<String> = recorded
        .lock()
        .iter()
        .map(|record| record.template_key.clone())
        .collect();
    assert_eq!(recorded.lock().len(), 4);
    assert_eq!(keys.len(), 4, "template keys factor in the node id");
}

/// "skips the single empty root framework default sandbox template"
#[tokio::test]
async fn skips_the_single_empty_root_framework_default_sandbox_template() {
    let app_root = tempfile::tempdir().unwrap();
    let recorded = records();
    let summary = prewarm_node_sandboxes(input(
        &app_root,
        vec![node(ROOT_RUNTIME_AGENT_NODE_ID, false)],
        recorded.clone(),
    ))
    .await
    .unwrap();
    assert_eq!(summary.total, 0);
    assert!(recorded.lock().is_empty());
}

/// "prewarms the root and subagent sandbox templates with per-agent skill seeds": each node's
/// target carries only the files of its own compiled resource tree.
#[tokio::test]
async fn prewarms_the_root_and_subagent_templates_with_per_agent_seeds() {
    let app_root = tempfile::tempdir().unwrap();
    let compile = resolve_runtime_compiler_artifact_paths(&app_root.path().display().to_string())
        .compile_directory_path;
    for (logical, skill) in [
        ("root-resources", "route-weather"),
        ("researcher-resources", "research"),
    ] {
        let dir = std::path::Path::new(&compile)
            .join(logical)
            .join("skills")
            .join(skill);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("SKILL.md"), format!("# {skill}\n")).unwrap();
    }
    let resource_root = |logical: &str| CompiledWorkspaceResourceRoot {
        content_hash: Some(format!("{logical}-hash")),
        logical_path: logical.to_string(),
        root_entries: vec!["skills".to_string()],
    };
    let recorded = records();
    prewarm_node_sandboxes(input(
        &app_root,
        vec![
            node_with_root(
                ROOT_RUNTIME_AGENT_NODE_ID,
                true,
                resource_root("root-resources"),
            ),
            node_with_root("researcher", true, resource_root("researcher-resources")),
        ],
        recorded.clone(),
    ))
    .await
    .unwrap();

    let mut seeds: Vec<Vec<String>> = recorded
        .lock()
        .iter()
        .map(|record| record.seed_paths.clone())
        .collect();
    seeds.sort();
    assert_eq!(
        seeds,
        vec![
            vec!["$HOME/.agents/skills/research/SKILL.md".to_string()],
            vec!["$HOME/.agents/skills/route-weather/SKILL.md".to_string()],
        ]
    );
}

/// "authored default override produces a single prewarm target, not two"
#[tokio::test]
async fn an_authored_root_sandbox_produces_a_single_prewarm_target_and_log() {
    let app_root = tempfile::tempdir().unwrap();
    let recorded = records();
    let messages = Arc::new(Mutex::new(Vec::<String>::new()));
    let sink = messages.clone();
    let mut prewarm = input(
        &app_root,
        vec![node(ROOT_RUNTIME_AGENT_NODE_ID, true)],
        recorded.clone(),
    );
    prewarm.log = Some(Arc::new(move |message: &str| {
        sink.lock().push(message.to_string())
    }));
    prewarm_node_sandboxes(prewarm).await.unwrap();

    assert_eq!(recorded.lock().len(), 1);
    assert_eq!(
        messages.lock().clone(),
        [
            "adam: initializing 1 sandbox template...",
            "adam: initialized 1 sandbox template (0 reused, 1 built).",
        ]
    );
}

/// "does not report reused templates in the build log"
#[tokio::test]
async fn does_not_report_reused_templates_in_the_build_log() {
    let app_root = tempfile::tempdir().unwrap();
    let recorded = records();
    let messages = Arc::new(Mutex::new(Vec::<String>::new()));
    let sink = messages.clone();
    let mut prewarm = input(
        &app_root,
        vec![node(ROOT_RUNTIME_AGENT_NODE_ID, true)],
        recorded.clone(),
    );
    prewarm.dispatch = Some(recording_dispatch(recorded.clone(), true));
    prewarm.log = Some(Arc::new(move |message: &str| {
        sink.lock().push(message.to_string())
    }));
    prewarm_node_sandboxes(prewarm).await.unwrap();

    assert_eq!(recorded.lock().len(), 1);
    let messages = messages.lock().clone();
    assert!(
        messages
            .iter()
            .all(|message| !message.contains("reusing cached") && !message.contains("checking ")),
        "{messages:?}"
    );
}

#[test]
fn a_node_selecting_its_parents_sandbox_owns_no_template() {
    let own = node("alpha", true).sandbox;
    assert!(owns_sandbox(&own));
    let mut inherited = own.clone();
    inherited.inheritance = Some(RuntimeSandboxInheritance {
        definition: own.definition.clone(),
        node_id: ROOT_RUNTIME_AGENT_NODE_ID.to_string(),
        workspace_resource_root: empty_root(),
    });
    assert!(!owns_sandbox(&inherited));
    let mut flagged = own;
    flagged.definition.inherits_parent = true;
    assert!(!owns_sandbox(&flagged));
}

#[tokio::test]
async fn a_node_without_any_backend_fails_the_pass() {
    let app_root = tempfile::tempdir().unwrap();
    let mut prewarm = input(
        &app_root,
        vec![node(ROOT_RUNTIME_AGENT_NODE_ID, true)],
        records(),
    );
    prewarm.resolve_backend = Arc::new(|_| None);
    let Err(error) = prewarm_node_sandboxes(prewarm).await else {
        panic!("a missing backend must fail");
    };
    assert!(error.to_string().contains("\"root\""), "{error}");
}
