//! The compiled-app cases of eve's `execution/sandbox/prewarm.scenario.test.ts` (the graph-level
//! cases live in `adam-runtime/src/sandbox_prewarm_tests.rs`).
//!
//! eve writes a scenario app per case, compiles it, and runs `prewarmAppSandboxes` with a
//! recording dispatch. Here each case copies part of this crate's linked `agent/` into a
//! temporary app root, compiles it against [`ADAM_MANIFEST`], and runs
//! `adam::runtime::sandbox_prewarm::prewarm_app_sandboxes` with the same recording dispatch.
//!
//! eve's cross-deploy-root cases stub `VERCEL_PROJECT_ID`, so its keys are scoped to the project,
//! not the app root. adam has no Vercel backend. The deployed equivalent is `adam serve`, which
//! prewarms the bundled artifacts compiled into the binary, and a bundled source is scoped
//! independently of the app root. Those cases run on the bundled source.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use adam::runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam::runtime::runtime_session::{
    BundledCompiledArtifacts, ModuleMapLoader, RuntimeSession, with_bundled_compiled_artifacts,
    with_runtime_session,
};
use adam::runtime::sandbox_prewarm::{
    PrewarmAppSandboxesInput, ResolveSandboxBackendFn, SandboxBackendPrewarmDispatch,
    prewarm_app_sandboxes,
};
use adam_compiler::artifacts::CompilerArtifactLocations;
use adam_compiler::compile_agent::CompileAgentResult;
use adam_compiler::manifest::CompiledAgentManifest;
use adam_compiler::module_map::CompiledModuleMap;
use adam_definitions::link::{LinkedManifest, LinkedNode};
use adam_definitions::sandbox::{
    InternalSandboxSession, SandboxBackend, SandboxBackendCreateInput, SandboxBackendHandle,
    SandboxBackendPrewarmInput, SandboxBackendPrewarmResult, SandboxBootstrapContext, SandboxLogFn,
    SandboxNetworkPolicy, SandboxProcess, SandboxRemovePathOptions, SandboxSpawnOptions,
};
use adam_definitions::{BoxError, BoxFuture, BoxStream};
use adam_sandbox::template_prewarm_lock::TokioPrewarmLockClock;
use adam_sandbox_prewarm_scenario::ADAM_MANIFEST;
use adam_sandbox_prewarm_scenario::control::{self, Control, RevalidationKey};
use bytes::Bytes;
use futures::StreamExt;
use parking_lot::Mutex;

/// The control seam and the linked sandbox are process-wide, so cases run one at a time.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const LINKED_AGENT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/agent");

const ROUTE_WEATHER_SEED: &str = "$HOME/.agents/skills/route-weather/SKILL.md";
const RESEARCH_SEED: &str = "$HOME/.agents/skills/research/SKILL.md";

// --- scenario apps ------------------------------------------------------------------------------

fn linked(path: &str) -> String {
    std::fs::read_to_string(Path::new(LINKED_AGENT).join(path)).unwrap()
}

fn skill(description: &str, body: &str) -> String {
    format!("---\ndescription: {description}\n---\n{body}\n")
}

/// One scenario app root, and the linked manifest relocated onto it.
struct App {
    _dir: tempfile::TempDir,
    root: PathBuf,
    manifest: &'static LinkedManifest,
}

impl App {
    fn path(&self) -> &Path {
        &self.root
    }
}

/// [`ADAM_MANIFEST`] with every node root moved from the linked `agent/` to `agent_root`: the
/// linked loader resolves modules by absolute source path, and a scenario app is a copy of the
/// linked tree at another path. Leaked, as a linked manifest is `'static`.
fn relocate(agent_root: &Path) -> &'static LinkedManifest {
    let linked_root = std::fs::canonicalize(LINKED_AGENT).unwrap();
    let linked_root = linked_root.to_str().unwrap();
    let to = agent_root.to_str().unwrap();
    let nodes: Vec<LinkedNode> = ADAM_MANIFEST
        .nodes
        .iter()
        .map(|node| LinkedNode {
            root: Box::leak(node.root.replacen(linked_root, to, 1).into_boxed_str()),
            logical_path: node.logical_path,
            modules: node.modules,
            resources: node.resources,
            extensions: node.extensions,
        })
        .collect();
    Box::leak(Box::new(LinkedManifest {
        generator: ADAM_MANIFEST.generator,
        discovery_json: ADAM_MANIFEST.discovery_json,
        module_map_source: ADAM_MANIFEST.module_map_source,
        packages: ADAM_MANIFEST.packages,
        nodes: Box::leak(nodes.into_boxed_slice()),
    }))
}

/// Writes an app root holding `files` (paths relative to `agent/`).
fn app_root(prefix: &str, files: Vec<(&str, String)>) -> App {
    let dir = tempfile::Builder::new().prefix(prefix).tempdir().unwrap();
    let root = std::fs::canonicalize(dir.path()).unwrap();
    std::fs::write(
        root.join("Cargo.toml"),
        "[package]\nname = \"adam-sandbox-prewarm-scenario\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[package.metadata.adam]\n",
    )
    .unwrap();
    for (path, content) in files {
        let target = root.join("agent").join(path);
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::write(target, content).unwrap();
    }
    let manifest = relocate(&root.join("agent"));
    App {
        _dir: dir,
        root,
        manifest,
    }
}

fn base_files() -> Vec<(&'static str, String)> {
    vec![
        ("agent.rs", linked("agent.rs")),
        ("instructions.md", linked("instructions.md")),
    ]
}

/// `createScenarioAppRoot`: the root and a researcher subagent, each with a skill and a
/// bootstrap sandbox.
fn scenario_app_root() -> App {
    let mut files = base_files();
    for path in [
        "skills/route-weather.md",
        "sandbox/sandbox.rs",
        "subagents/researcher/agent.rs",
        "subagents/researcher/instructions.md",
        "subagents/researcher/skills/research.md",
        "subagents/researcher/sandbox.rs",
    ] {
        files.push((path, linked(path)));
    }
    control::set(Control::default());
    app_root("eve-prewarm-", files)
}

/// `createSkillOnlyAppRoot`.
fn skill_only_app_root(skill_body: &str) -> App {
    let mut files = base_files();
    files.push((
        "skills/route-weather.md",
        skill("Route weather requests.", skill_body),
    ));
    app_root("eve-prewarm-skill-only-", files)
}

/// `createBootstrapRevalidationKeyAppRoot`. A changed bootstrap command also changes the
/// sandbox source text, which is what the compiled source hash covers.
fn bootstrap_app_root(
    bootstrap_command: Option<&str>,
    revalidation_key: RevalidationKey,
    skill_body: Option<&str>,
) -> App {
    let command = bootstrap_command.unwrap_or("echo bootstrap-revalidation-key");
    control::set(Control {
        root_bootstrap_command: command.to_string(),
        root_revalidation_key: revalidation_key,
    });
    let mut sandbox = linked("sandbox/sandbox.rs");
    if bootstrap_command.is_some() {
        sandbox.push_str(&format!("// bootstrap command: {command}\n"));
    }
    let mut files = base_files();
    files.push(("sandbox/sandbox.rs", sandbox));
    if let Some(body) = skill_body {
        files.push((
            "skills/route-weather.md",
            skill("Route weather requests.", body),
        ));
    }
    app_root("eve-prewarm-bootstrap-revalidation-key-", files)
}

/// `createAuthoredOverrideAppRoot({ withSkills: true })`: a root-only app whose authored
/// sandbox replaces the framework default, with a skill package carrying a reference file.
fn authored_override_app_root_with_skills() -> App {
    control::set(Control {
        root_bootstrap_command: "echo default-bootstrap".to_string(),
        root_revalidation_key: RevalidationKey::Value("default-bootstrap-v1".to_string()),
    });
    let mut files = base_files();
    files.push(("sandbox/sandbox.rs", linked("sandbox/sandbox.rs")));
    files.push((
        "skills/route-weather/SKILL.md",
        skill("Route weather requests.", "Route weather content."),
    ));
    files.push((
        "skills/route-weather/references/checklist.md",
        "Check the forecast source.\n".to_string(),
    ));
    app_root("eve-prewarm-override-", files)
}

// --- recording dispatch -------------------------------------------------------------------------

/// `createPrewarmEvents`.
#[derive(Clone, Debug, Default)]
struct Events {
    bootstrap_commands: Vec<String>,
    runtime_context_app_roots: Vec<String>,
    seeded_file_paths: Vec<String>,
    seeded_template_count: usize,
    template_keys: Vec<String>,
}

type SharedEvents = Arc<Mutex<Events>>;

/// The session a recorded bootstrap runs against: every command is recorded and succeeds.
struct RecordingSession {
    events: SharedEvents,
}

struct FinishedProcess;

impl SandboxProcess for FinishedProcess {
    fn stdout(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
        futures::stream::empty().boxed()
    }
    fn stderr(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
        futures::stream::empty().boxed()
    }
    fn write_stdin(&self, _bytes: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn close_stdin(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn wait(&self) -> BoxFuture<'_, Result<i32, BoxError>> {
        Box::pin(async { Ok(0) })
    }
    fn kill(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
}

impl InternalSandboxSession for RecordingSession {
    fn id(&self) -> &str {
        "test-prewarm-session"
    }
    fn resolve_path(&self, path: &str) -> String {
        path.to_string()
    }
    fn spawn(
        &self,
        options: SandboxSpawnOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        let command = options
            .shell_command()
            .map(str::to_string)
            .unwrap_or_else(|| options.cmd.clone());
        self.events.lock().bootstrap_commands.push(command);
        Box::pin(async { Ok(Box::new(FinishedProcess) as Box<dyn SandboxProcess>) })
    }
    fn read_file(
        &self,
        _path: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>> {
        Box::pin(async { Ok(None) })
    }
    fn write_file(
        &self,
        _path: &str,
        _data: BoxStream<'static, Result<Bytes, BoxError>>,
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

/// `createRecordingDispatch`.
fn recording_dispatch(events: SharedEvents, reused: bool) -> SandboxBackendPrewarmDispatch {
    Arc::new(move |_backend, input: SandboxBackendPrewarmInput| {
        let events = events.clone();
        Box::pin(async move {
            {
                let mut recorded = events.lock();
                recorded.template_keys.push(input.template_key.clone());
                recorded
                    .runtime_context_app_roots
                    .push(input.runtime_context.app_root.clone());
                if !input.seed_files.is_empty() {
                    recorded.seeded_template_count += 1;
                    recorded
                        .seeded_file_paths
                        .extend(input.seed_files.iter().map(|file| file.path.clone()));
                }
            }
            if let Some(bootstrap) = input.bootstrap {
                let session = adam_sandbox::build_sandbox_session(Arc::new(RecordingSession {
                    events: events.clone(),
                }));
                bootstrap(SandboxBootstrapContext {
                    use_template: Arc::new(move |_options| {
                        let session = session.clone();
                        Box::pin(async move { Ok(session) })
                    }),
                })
                .await?;
            }
            Ok(SandboxBackendPrewarmResult { reused })
        })
    })
}

/// The backend every node resolves to. Only `prewarm` is reached, through the dispatch.
struct ScenarioBackend;

impl SandboxBackend for ScenarioBackend {
    fn name(&self) -> &str {
        "docker"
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
        Box::pin(async { Err("Unexpected undispatched prewarm call.".into()) })
    }
}

fn resolve_backend() -> ResolveSandboxBackendFn {
    Arc::new(|_source| Some(Arc::new(ScenarioBackend) as Arc<dyn SandboxBackend>))
}

// --- compile and prewarm ------------------------------------------------------------------------

fn root_string(root: &Path) -> String {
    root.display().to_string()
}

fn compile(app: &App) -> CompileAgentResult {
    adam::compile::compile_linked(app.manifest, &root_string(app.path()))
        .unwrap_or_else(|error| panic!("compile failed: {error}"))
}

fn prewarm_input(
    app_root: String,
    source: RuntimeCompiledArtifactsSource,
    events: &SharedEvents,
    log: Option<SandboxLogFn>,
) -> PrewarmAppSandboxesInput {
    PrewarmAppSandboxesInput {
        app_root,
        compiled_artifacts_source: source,
        resolve_backend: resolve_backend(),
        log,
        dispatch: Some(recording_dispatch(events.clone(), false)),
        clock: Arc::new(TokioPrewarmLockClock),
    }
}

/// Prewarms `compiled` as bundled artifacts (what `adam serve` prewarms at boot).
async fn prewarm_bundled(app: &App, compiled: CompileAgentResult) -> Events {
    let events = SharedEvents::default();
    let module_map = adam::serve::build_module_map(app.manifest, &compiled.manifest).unwrap();
    with_bundled_compiled_artifacts(
        BundledCompiledArtifacts {
            manifest: Arc::new(compiled.manifest),
            metadata: Some(Arc::new(compiled.metadata)),
            module_map: Arc::new(module_map),
        },
        Some("prewarm-scenario"),
        prewarm_app_sandboxes(prewarm_input(
            root_string(app.path()),
            RuntimeCompiledArtifactsSource::Bundled,
            &events,
            None,
        )),
    )
    .await
    .unwrap();
    events.lock().clone()
}

/// Builds disk module maps from the linked constructors (the dev host's loader).
struct LinkedModuleMapLoader(&'static LinkedManifest);

impl ModuleMapLoader for LinkedModuleMapLoader {
    fn load(
        &self,
        manifest: &CompiledAgentManifest,
        _app_root: &str,
    ) -> Result<CompiledModuleMap, BoxError> {
        adam::serve::build_module_map(self.0, manifest)
    }
}

/// Prewarms a disk source under a runtime session that can load its module map.
async fn prewarm_disk(app: &App, source: RuntimeCompiledArtifactsSource) -> Events {
    let events = SharedEvents::default();
    let session = RuntimeSession::new("prewarm-scenario-disk");
    session.set_module_map_loader(Arc::new(LinkedModuleMapLoader(app.manifest)));
    with_runtime_session(
        session,
        prewarm_app_sandboxes(prewarm_input(
            root_string(app.path()),
            source,
            &events,
            None,
        )),
    )
    .await
    .unwrap();
    events.lock().clone()
}

fn sorted(mut values: Vec<String>) -> Vec<String> {
    values.sort();
    values
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

// --- cases --------------------------------------------------------------------------------------

/// "loads workspace seeds from an invocation-owned compiler directory"
#[tokio::test]
async fn loads_workspace_seeds_from_an_invocation_owned_compiler_directory() {
    let _serial = SERIAL.lock().await;
    let app = scenario_app_root();
    let compiler_app_root: PathBuf = app
        .path()
        .join(".adam")
        .join("builds")
        .join("isolated")
        .join("compiler");
    let artifacts = root_string(&compiler_app_root.join(".adam"));
    adam::compile::compile_linked_in_workspace(
        app.manifest,
        &root_string(app.path()),
        CompilerArtifactLocations {
            published_root: artifacts.clone(),
            write_root: artifacts,
        },
    )
    .unwrap();

    let events = prewarm_disk(
        &app,
        RuntimeCompiledArtifactsSource::Disk {
            app_root: root_string(&compiler_app_root),
            module_map_loader_path: None,
            sandbox_app_root: Some(root_string(app.path())),
            durable_reference: None,
        },
    )
    .await;

    assert_eq!(events.seeded_template_count, 2);
    assert_eq!(
        sorted(events.seeded_file_paths),
        [RESEARCH_SEED, ROUTE_WEATHER_SEED]
    );
}

/// "prewarms dev runtime snapshots with per-agent skill seeds"
#[tokio::test]
async fn prewarms_dev_runtime_snapshots_with_per_agent_skill_seeds() {
    let _serial = SERIAL.lock().await;
    let app = scenario_app_root();
    compile(&app);
    // `publishDevelopmentGeneration`: the dev host serves a snapshot of the compiled artifacts,
    // keyed back to the authored root for sandbox caches.
    let snapshot_app_root = app
        .path()
        .join(".adam")
        .join("dev-runtime")
        .join("snapshots")
        .join("generation-1")
        .join("app");
    let staged = tempfile::tempdir().unwrap();
    copy_dir(&app.path().join(".adam"), staged.path());
    copy_dir(staged.path(), &snapshot_app_root.join(".adam"));

    let events = prewarm_disk(
        &app,
        RuntimeCompiledArtifactsSource::Disk {
            app_root: root_string(&snapshot_app_root),
            module_map_loader_path: None,
            sandbox_app_root: Some(root_string(app.path())),
            durable_reference: None,
        },
    )
    .await;

    assert_eq!(events.template_keys.len(), 2);
    let roots: std::collections::BTreeSet<String> =
        events.runtime_context_app_roots.into_iter().collect();
    assert_eq!(roots, [root_string(app.path())].into_iter().collect());
    assert_eq!(events.seeded_template_count, 2);
    assert_eq!(
        sorted(events.seeded_file_paths),
        [RESEARCH_SEED, ROUTE_WEATHER_SEED]
    );
    assert_eq!(
        sorted(events.bootstrap_commands),
        ["echo child-bootstrap", "echo root-bootstrap"]
    );
}

/// "uses skill content to key seed-only sandbox templates across deploy roots"
#[tokio::test]
async fn uses_skill_content_to_key_seed_only_sandbox_templates_across_deploy_roots() {
    let _serial = SERIAL.lock().await;
    let first_app = skill_only_app_root("Route weather content.");
    let first = prewarm_bundled(&first_app, compile(&first_app)).await;

    let second_app = skill_only_app_root("Route weather content.");
    let second = prewarm_bundled(&second_app, compile(&second_app)).await;

    let changed_app = skill_only_app_root("Changed route weather content.");
    let changed = prewarm_bundled(&changed_app, compile(&changed_app)).await;

    assert_eq!(first.template_keys.len(), 1);
    assert_eq!(second.template_keys, first.template_keys);
    assert_ne!(changed.template_keys[0], first.template_keys[0]);
    assert_eq!(first.seeded_file_paths, [ROUTE_WEATHER_SEED]);
}

/// "uses compiled bootstrap revalidation keys across deploy roots without re-evaluating at
/// prewarm"
#[tokio::test]
async fn uses_compiled_bootstrap_revalidation_keys_across_deploy_roots_without_re_evaluating() {
    let _serial = SERIAL.lock().await;
    let v1 = || RevalidationKey::Value("bootstrap-revalidation-v1".to_string());

    let first_app = bootstrap_app_root(None, v1(), Some("Route weather content."));
    let first_compiled = compile(&first_app);
    // The compiled key must be used as-is: prewarm never calls `revalidationKey` again.
    control::set(Control {
        root_bootstrap_command: "echo bootstrap-revalidation-key".to_string(),
        root_revalidation_key: RevalidationKey::Throws,
    });
    let first = prewarm_bundled(&first_app, first_compiled).await;

    let second_app = bootstrap_app_root(None, v1(), Some("Route weather content."));
    let second = prewarm_bundled(&second_app, compile(&second_app)).await;

    let changed_key_app = bootstrap_app_root(
        None,
        RevalidationKey::Value("bootstrap-revalidation-v2".to_string()),
        Some("Route weather content."),
    );
    let changed_key = prewarm_bundled(&changed_key_app, compile(&changed_key_app)).await;

    let changed_seed_app = bootstrap_app_root(None, v1(), Some("Changed route weather content."));
    let changed_seed = prewarm_bundled(&changed_seed_app, compile(&changed_seed_app)).await;

    let changed_source_app = bootstrap_app_root(
        Some("echo bootstrap-revalidation-key-changed-source"),
        v1(),
        Some("Route weather content."),
    );
    let changed_source = prewarm_bundled(&changed_source_app, compile(&changed_source_app)).await;

    assert_eq!(first.template_keys.len(), 1);
    assert_eq!(second.template_keys, first.template_keys);
    assert_ne!(changed_key.template_keys[0], first.template_keys[0]);
    assert_ne!(changed_seed.template_keys[0], first.template_keys[0]);
    assert_ne!(changed_source.template_keys[0], first.template_keys[0]);
    assert_eq!(
        first.bootstrap_commands,
        ["echo bootstrap-revalidation-key"]
    );
}

/// "keeps unseeded bootstrap templates stable across deploy roots and instruction changes"
#[tokio::test]
async fn keeps_unseeded_bootstrap_templates_stable_across_deploy_roots_and_instruction_changes() {
    let _serial = SERIAL.lock().await;
    let first_app = bootstrap_app_root(None, RevalidationKey::Omitted, None);
    let first_compiled = compile(&first_app);
    let first_content_hash = first_compiled
        .manifest
        .workspace_resource_root
        .content_hash
        .clone();
    let first_graph_hash = first_compiled.metadata.discovery.source_graph_hash.clone();
    let first = prewarm_bundled(&first_app, first_compiled).await;

    let second_app = bootstrap_app_root(None, RevalidationKey::Omitted, None);
    std::fs::write(
        second_app.path().join("agent").join("instructions.md"),
        "Changed system prompt.\n",
    )
    .unwrap();
    let second_compiled = compile(&second_app);
    let second_content_hash = second_compiled
        .manifest
        .workspace_resource_root
        .content_hash
        .clone();
    let second_graph_hash = second_compiled.metadata.discovery.source_graph_hash.clone();
    let second = prewarm_bundled(&second_app, second_compiled).await;

    assert_eq!(first_content_hash, None);
    assert_eq!(second_content_hash, None);
    assert_ne!(second_graph_hash, first_graph_hash);
    assert_eq!(first.template_keys.len(), 1);
    assert_eq!(second.template_keys, first.template_keys);
    assert!(first.seeded_file_paths.is_empty());
    assert!(second.seeded_file_paths.is_empty());
}

/// "uses authored sandbox source when bootstrap omits revalidationKey"
#[tokio::test]
async fn uses_authored_sandbox_source_when_bootstrap_omits_revalidation_key() {
    let _serial = SERIAL.lock().await;
    let first_app = bootstrap_app_root(
        None,
        RevalidationKey::Omitted,
        Some("Route weather content."),
    );
    let first = prewarm_bundled(&first_app, compile(&first_app)).await;

    let second_app = bootstrap_app_root(
        None,
        RevalidationKey::Omitted,
        Some("Route weather content."),
    );
    let second = prewarm_bundled(&second_app, compile(&second_app)).await;

    let changed_source_app = bootstrap_app_root(
        Some("echo bootstrap-without-revalidation-key-changed-source"),
        RevalidationKey::Omitted,
        Some("Route weather content."),
    );
    let changed_source = prewarm_bundled(&changed_source_app, compile(&changed_source_app)).await;

    assert_eq!(first.template_keys.len(), 1);
    assert_eq!(second.template_keys, first.template_keys);
    assert_ne!(changed_source.template_keys[0], first.template_keys[0]);
    assert_eq!(
        first.bootstrap_commands,
        ["echo bootstrap-revalidation-key"]
    );
}

/// "authored default override receives skill seed files in its single target"
#[tokio::test]
async fn authored_default_override_receives_skill_seed_files_in_its_single_target() {
    let _serial = SERIAL.lock().await;
    let app = authored_override_app_root_with_skills();
    let events = prewarm_bundled(&app, compile(&app)).await;

    assert_eq!(events.template_keys.len(), 1);
    assert_eq!(events.seeded_template_count, 1);
    assert_eq!(
        sorted(events.seeded_file_paths),
        [
            "$HOME/.agents/skills/route-weather/SKILL.md",
            "$HOME/.agents/skills/route-weather/references/checklist.md",
        ]
    );
    assert_eq!(events.bootstrap_commands, ["echo default-bootstrap"]);
}
