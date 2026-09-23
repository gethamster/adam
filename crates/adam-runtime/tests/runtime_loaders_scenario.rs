//! Port of eve's `test/scenarios/runtime-loaders.scenario.test.ts` ("runtime compiled artifact
//! loaders").
//!
//! eve writes a throwaway app, runs `compileAgent`, and loads the written `.eve/compile`
//! artifacts back through the runtime loaders. Here the app lives in a [`MemoryProjectSource`]
//! (discovery reads it), each authored module's default export is served by a map loader keyed
//! by its source path (adam links modules into the binary instead of importing them), and
//! `compile_agent_in_workspace` writes the artifacts into a temporary app root that a disk
//! [`RuntimeCompiledArtifactsSource`] then reads. The disk module map is rebuilt from the same
//! linked modules by the runtime session's [`ModuleMapLoader`], as the dev host does.
//!
//! eve's `lib/` helpers become Rust functions the tool bodies call; the `lib/` files still exist
//! in the project so discovery sees them (and must not index them in the module map).
//!
//! Adapted (no adam equivalent), by eve title:
//! - "loads tool imports from tsconfig aliases for @/ and @/lib/*": TypeScript path aliases are
//!   resolved by eve's bundler; adam links Rust modules, whose imports the Rust compiler resolves.
//!
//! "rejects invalid compiled module maps" is ported against adam's module map: the runtime never
//! imports a generated module-map file; it rebuilds the map from the linked constructors, so an
//! invalid map is one whose bindings the linked modules cannot satisfy.
//!
//! [`MemoryProjectSource`]: adam_discover::project_source::MemoryProjectSource
//! [`ModuleMapLoader`]: adam_runtime::runtime_session::ModuleMapLoader

mod common;

use std::collections::HashMap;
use std::sync::Arc;

use adam_channel::define_channel::{ChannelDefinition, define_channel};
use adam_channel::http::ChannelResponse;
use adam_channel::routes::post;
use adam_compiler::artifacts::CompilerArtifactLocations;
use adam_compiler::compile_agent::{CompileAgentResult, compile_agent_in_workspace};
use adam_compiler::loader::MapAuthoredModuleLoader;
use adam_compiler::manifest::{CompiledAgentManifest, ROOT_COMPILED_AGENT_NODE_ID};
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::module_map::{CompiledModuleMap, create_programmatic_compiled_module_map};
use adam_compiler::namespace::ModuleNamespace;
use adam_compiler::normalize_helpers::CompileEnvironment;
use adam_definitions::agent::{AgentDefinition, Compaction};
use adam_definitions::connection::{
    ConnectionAuthError, TokenResult, ToolAuthOptions, ToolAuthProvider,
};
use adam_definitions::context::{CancelToken, SessionContext, SessionInfo};
use adam_definitions::instructions::InstructionsDefinition;
use adam_definitions::sandbox::{OwnSandboxDefinition, RuntimeSandboxSession, SandboxDefinition};
use adam_definitions::schedule::ScheduleDefinition;
use adam_definitions::skill::{SkillDefinition, SkillHandle};
use adam_definitions::tool::{ToolContext, ToolDefinition, ToolError, ToolExecution, ToolOutcome};
use adam_definitions::{BoxError, BoxFuture, Export};
use adam_discover::path;
use adam_discover::testing::{MemoryAgentProjectInput, build_memory_agent_project};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::compiled_agent_cache::{
    CompiledRuntimeAgentBundle, get_compiled_runtime_agent_bundle,
};
use adam_runtime::loaders::{
    load_compiled_manifest, load_compiled_module_map, resolve_runtime_compiler_artifact_paths,
};
use adam_runtime::resolve_agent_graph::resolve_runtime_agent_graph;
use adam_runtime::runtime_session::{
    BundledCompiledArtifacts, ModuleMapLoader, RuntimeSession, with_bundled_compiled_artifacts,
    with_runtime_session,
};
use adam_runtime::turn::PreparedRuntimeToolKind;
use adam_runtime::types::{ResolvedAgent, ResolvedAgentModel, ResolvedToolDefinition};
use serde_json::{Value, json};

// --- linked modules -----------------------------------------------------------------------------

/// `lib/weather/response.mjs`'s `createWeatherResponse`, parameterized by its `source` literal so
/// the reload case can "edit" it.
fn create_weather_response(input: &Value, source: &str) -> Value {
    json!({ "city": input["city"], "source": source })
}

/// `subagents/researcher/lib/search-response.mjs`'s `createSearchResponse`.
fn create_search_response(input: &Value) -> Value {
    json!({ "query": input["query"], "source": "subagent-lib" })
}

fn weather_tool(source: &'static str) -> Export {
    Export::Tool(Arc::new(ToolDefinition::new(
        "Get the weather.",
        Default::default(),
        Arc::new(move |input, _ctx| {
            Box::pin(async move { Ok(ToolOutcome::Value(create_weather_response(&input, source))) })
        }),
    )))
}

fn search_tool() -> Export {
    Export::Tool(Arc::new(ToolDefinition::new(
        "Search one topic.",
        Default::default(),
        Arc::new(|input, _ctx| {
            Box::pin(async move { Ok(ToolOutcome::Value(create_search_response(&input))) })
        }),
    )))
}

fn agent(definition: AgentDefinition) -> Export {
    Export::Agent(Arc::new(definition))
}

fn slack_channel() -> Export {
    Export::Channel(define_channel(ChannelDefinition::<()>::new(vec![post(
        "/slack",
        |_, _| async { Ok(ChannelResponse::ok_json(&json!("ok"))) },
    )])))
}

// --- scenario app -------------------------------------------------------------------------------

/// Builds disk module maps from the linked modules (the dev host's loader).
struct LinkedModuleMapLoader(HashMap<String, ModuleNamespace>);

impl ModuleMapLoader for LinkedModuleMapLoader {
    fn load(
        &self,
        manifest: &CompiledAgentManifest,
        _app_root: &str,
    ) -> Result<CompiledModuleMap, BoxError> {
        let mut loader = MapAuthoredModuleLoader::new();
        for (source_path, namespace) in &self.0 {
            loader.insert(source_path.clone(), namespace.clone());
        }
        let framework = common::framework_registry();
        create_programmatic_compiled_module_map(manifest, &[&framework], &loader)
            .map_err(|error| -> BoxError { error.to_string().into() })
    }
}

/// eve's `createAppRoot(..., { packageName: "runtime-loader-test-agent" })` plus the authored
/// modules it wrote. Artifacts land in a temporary directory read back as a disk source.
struct App {
    dir: tempfile::TempDir,
    files: Vec<(String, String)>,
    modules: HashMap<String, ModuleNamespace>,
}

impl App {
    fn new() -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
            files: Vec::new(),
            modules: HashMap::new(),
        }
    }

    /// An agent-root relative file whose content matters to discovery (markdown).
    fn file(mut self, logical_path: &str, content: &str) -> Self {
        self.files.push((logical_path.into(), content.into()));
        self
    }

    /// An agent-root relative module whose default export is `export`.
    fn module(mut self, logical_path: &str, export: Export) -> Self {
        self.files.push((logical_path.into(), String::new()));
        self.modules
            .insert(logical_path.into(), ModuleNamespace::default_export(export));
        self
    }

    /// Replaces a linked module's export (an authored edit followed by a rebuild).
    fn relink(&mut self, logical_path: &str, export: Export) {
        self.modules
            .insert(logical_path.into(), ModuleNamespace::default_export(export));
    }

    fn app_root(&self) -> String {
        self.dir.path().to_str().unwrap().to_string()
    }

    fn project(&self) -> adam_discover::testing::MemoryAgentProject {
        build_memory_agent_project(
            MemoryAgentProjectInput::default()
                .package_name("runtime-loader-test-agent")
                .agent_files(self.files.clone()),
        )
    }

    /// Modules keyed by absolute source path under the memory project's agent root.
    fn linked(&self) -> HashMap<String, ModuleNamespace> {
        let project = self.project();
        self.modules
            .iter()
            .map(|(logical_path, namespace)| {
                (
                    path::join2(&project.agent_root, logical_path),
                    namespace.clone(),
                )
            })
            .collect()
    }

    fn compile(&self) -> CompileAgentResult {
        let project = self.project();
        let framework = common::framework_registry();
        let catalog = BuiltInModelCatalog::new();
        let mut loader = MapAuthoredModuleLoader::new();
        for (source_path, namespace) in self.linked() {
            loader.insert(source_path, namespace);
        }
        let env = CompileEnvironment {
            framework_registry: &framework,
            source_registries: vec![],
            model_catalog: &catalog,
            authored_loader: &loader,
            project_source: &project.source,
            grammar: &project.grammar,
        };
        compile_agent_in_workspace(
            &env,
            &project.app_root,
            CompilerArtifactLocations {
                published_root: path::join2(&project.app_root, ".adam"),
                write_root: format!("{}/.adam", self.app_root()),
            },
        )
        .unwrap_or_else(|error| panic!("compile failed: {error}"))
    }

    fn source(&self) -> RuntimeCompiledArtifactsSource {
        RuntimeCompiledArtifactsSource::disk(self.app_root())
    }

    /// A runtime session that rebuilds this app's disk module maps from its linked modules.
    fn session(&self) -> Arc<RuntimeSession> {
        let session = RuntimeSession::new("runtime-loaders-test");
        session.set_module_map_loader(Arc::new(LinkedModuleMapLoader(self.linked())));
        session
    }
}

/// eve's `writeRuntimeLoaderFixture`.
fn runtime_loader_fixture() -> App {
    App::new()
        .module("channels/slack.mjs", slack_channel())
        .module("agent.mjs", agent(AgentDefinition::new("openai/gpt-5.4")))
        .module(
            "instructions.mjs",
            Export::Instructions(Arc::new(InstructionsDefinition::system(
                "You are a precise runtime loader test agent.",
            ))),
        )
        .file(
            "lib/instructions-copy.mjs",
            "export const instructionsMarkdown = \"You are a precise runtime loader test agent.\";\n",
        )
        .module(
            "schedules/daily-digest.mjs",
            Export::Schedule(Arc::new(ScheduleDefinition::markdown(
                "0 8 * * *",
                "Send a weather digest.",
            ))),
        )
        .module(
            "skills/route-weather.mjs",
            Export::Skill(Arc::new(SkillDefinition {
                description: "Route weather questions.".into(),
                license: None,
                markdown: "Route weather questions to the weather tool.".into(),
                metadata: None,
                files: None,
            })),
        )
        .module("tools/get_weather.mjs", weather_tool("lib"))
        .file(
            "lib/weather/response.mjs",
            "export function createWeatherResponse(input) {}\n",
        )
}

/// eve's `writeRuntimeLoaderSubagentFixture`.
fn runtime_loader_subagent_fixture() -> App {
    let mut researcher = AgentDefinition::new("openai/gpt-5.4");
    researcher.description = Some("Research one topic in depth.".into());
    App::new()
        .module("agent.mjs", agent(AgentDefinition::new("openai/gpt-5.4")))
        .file(
            "instructions.md",
            "You are a precise runtime loader test agent.",
        )
        .module("subagents/researcher/agent.mjs", agent(researcher))
        .file(
            "subagents/researcher/instructions.md",
            "Investigate research tasks thoroughly.",
        )
        .file(
            "subagents/researcher/lib/search-response.mjs",
            "export function createSearchResponse(input) {}\n",
        )
        .module("subagents/researcher/tools/search.mjs", search_tool())
        .module(
            "subagents/researcher/sandbox/sandbox.mjs",
            Export::Sandbox(Arc::new(SandboxDefinition::Own(OwnSandboxDefinition {
                backend: None,
                description: None,
                on_session: None,
                bootstrap: None,
                revalidation_key: None,
            }))),
        )
}

// --- tool execution -----------------------------------------------------------------------------

/// The minimal context eve's `{ messages: [], toolCallId: "call_1" }` stands for.
struct CallContext {
    session: SessionInfo,
    abort: CancelToken,
}

impl CallContext {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            session: SessionInfo {
                id: "session_1".into(),
                auth: Default::default(),
                turn: adam_protocol::SessionTurn {
                    id: "turn_1".into(),
                    sequence: 0,
                },
                parent: None,
            },
            abort: CancelToken::default(),
        })
    }
}

impl SessionContext for CallContext {
    fn session(&self) -> &SessionInfo {
        &self.session
    }
    fn get_sandbox(&self) -> BoxFuture<'_, Result<Arc<dyn RuntimeSandboxSession>, BoxError>> {
        Box::pin(async { Err("no sandbox in this test".into()) })
    }
    fn get_skill(&self, _identifier: &str) -> Result<Box<dyn SkillHandle>, BoxError> {
        Err("no skills in this test".into())
    }
}

impl ToolContext for CallContext {
    fn abort(&self) -> &CancelToken {
        &self.abort
    }
    fn call_id(&self) -> &str {
        "call_1"
    }
    fn tool_name(&self) -> &str {
        "tool"
    }
    fn get_token(
        &self,
        _provider: ToolAuthProvider,
        _options: Option<ToolAuthOptions>,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>> {
        Box::pin(async { Err(ConnectionAuthError::required("test")) })
    }
    fn require_auth(
        &self,
        _provider: ToolAuthProvider,
        _options: Option<ToolAuthOptions>,
    ) -> ToolError {
        ToolError::message("no connections in this test")
    }
}

async fn execute(tool: Option<&ResolvedToolDefinition>, input: Value) -> Value {
    let definition = tool
        .expect("tool")
        .definition
        .clone()
        .expect("executable tool");
    let ToolExecution::Inline(execute) = &definition.execution else {
        panic!("expected an inline tool");
    };
    match execute(input, CallContext::new()).await {
        Ok(ToolOutcome::Value(value)) => value,
        other => panic!("unexpected tool outcome: {:?}", other.is_ok()),
    }
}

fn find_tool<'a>(agent: &'a ResolvedAgent, name: &str) -> Option<&'a ResolvedToolDefinition> {
    agent.tools.iter().find(|tool| tool.name == name)
}

// --- loaders ------------------------------------------------------------------------------------

/// eve's `loadResolvedCompiledAgentGraph`, through the runtime's cached bundle loader.
async fn load_bundle(
    session: Arc<RuntimeSession>,
    source: RuntimeCompiledArtifactsSource,
) -> Arc<CompiledRuntimeAgentBundle> {
    with_runtime_session(session, async move {
        get_compiled_runtime_agent_bundle(&source, None)
            .await
            .unwrap_or_else(|error| panic!("load failed: {error}"))
    })
    .await
}

fn module_ids(module_map: &CompiledModuleMap, node_id: &str) -> Vec<String> {
    module_map
        .nodes
        .get(node_id)
        .map(|node| node.modules.keys().cloned().collect())
        .unwrap_or_default()
}

fn node_ids(module_map: &CompiledModuleMap) -> Vec<String> {
    module_map.nodes.keys().cloned().collect()
}

// --- cases --------------------------------------------------------------------------------------

#[tokio::test]
async fn loads_resolved_compaction_config_from_compiled_authored_artifacts() {
    let mut definition = AgentDefinition::new("openai/gpt-5.4");
    definition.compaction = Some(Compaction {
        model: Some("openai/gpt-5.4-mini".into()),
        threshold_percent: Some(0.75),
        ..Default::default()
    });
    let app = App::new().module("agent.mjs", agent(definition)).file(
        "instructions.md",
        "You are a precise runtime loader test agent.\n",
    );
    app.compile();

    let bundle = load_bundle(app.session(), app.source()).await;
    let config = bundle.resolved_agent().config.as_ref().unwrap();
    let compaction = config.compaction.as_ref().unwrap();
    let compaction_model = compaction.model.as_ref().unwrap();
    assert_eq!(compaction_model.id, "openai/gpt-5.4-mini");
    assert!(compaction_model.context_window_tokens.is_some());
    assert_eq!(compaction.threshold_percent, Some(0.75));
    let ResolvedAgentModel::Static(model) = &config.model else {
        panic!("expected a static model");
    };
    assert_eq!(model.id, "openai/gpt-5.4");
    assert!(model.context_window_tokens.is_some());
}

#[tokio::test]
async fn loads_the_compiled_manifest_and_module_map_from_disk_backed_compiler_artifacts() {
    let app = runtime_loader_fixture();
    app.compile();

    let session = app.session();
    let source = app.source();
    let manifest = load_compiled_manifest(&session, &source).unwrap();
    let module_map = load_compiled_module_map(&session, &source, &manifest).unwrap();
    let bundle = load_bundle(session, source).await;
    let resolved = bundle.resolved_agent();
    let manifest_json = serde_json::to_value(&*manifest).unwrap();

    assert_eq!(
        manifest_json["config"],
        json!({
            "compaction": {},
            "model": {
                "contextWindowTokens": manifest_json["config"]["model"]["contextWindowTokens"],
                "id": "openai/gpt-5.4",
                "maxOutputTokens": 128_000,
                "routing": { "kind": "gateway", "target": "openai" },
            },
            "name": "runtime-loader-test-agent",
            "source": { "sourceKind": "module", "logicalPath": "agent.mjs", "sourceId": "agent.mjs" },
        })
    );
    assert!(manifest_json["config"]["model"]["contextWindowTokens"].is_number());
    assert_eq!(
        manifest_json["instructions"],
        json!([{
            "content": "You are a precise runtime loader test agent.",
            "name": "instructions",
            "logicalPath": "instructions.mjs",
            "role": "system",
            "sourceId": "instructions.mjs",
            "sourceKind": "module",
        }])
    );
    let compiled_channel = manifest
        .channel_routes
        .effective
        .iter()
        .find(|channel| channel.name == "slack")
        .expect("Expected one compiled channel.");
    let compiled_channel = serde_json::to_value(compiled_channel).unwrap();
    assert_eq!(compiled_channel["kind"], "channel");
    assert_eq!(compiled_channel["method"], "POST");
    assert_eq!(compiled_channel["urlPath"], "/slack");
    assert_eq!(compiled_channel["logicalPath"], "channels/slack.mjs");
    assert_eq!(
        manifest_json["schedules"],
        json!([{
            "cron": "0 8 * * *",
            "hasRun": false,
            "name": "daily-digest",
            "logicalPath": "schedules/daily-digest.mjs",
            "markdown": "Send a weather digest.",
            "sourceId": "schedules/daily-digest.mjs",
            "sourceKind": "module",
        }])
    );
    assert_eq!(
        manifest_json["skills"],
        json!([{
            "description": "Route weather questions.",
            "logicalPath": "skills/route-weather.mjs",
            "markdown": "Route weather questions to the weather tool.",
            "name": "route-weather",
            "sourceId": "skills/route-weather.mjs",
            "sourceKind": "module",
        }])
    );

    let slack: Vec<_> = resolved
        .channels
        .iter()
        .filter(|channel| channel.name == "slack")
        .collect();
    assert_eq!(slack.len(), 1);
    assert_eq!(
        serde_json::to_value(slack[0].method).unwrap(),
        json!("POST")
    );
    assert_eq!(slack[0].url_path, "/slack");

    // The runtime module map excludes compile-only config, instructions, skills, and prompt
    // schedules while retaining executable entries.
    let root_module_ids = module_ids(&module_map, ROOT_COMPILED_AGENT_NODE_ID);
    assert_eq!(
        root_module_ids
            .iter()
            .filter(|id| !id.starts_with("eve:"))
            .collect::<Vec<_>>(),
        vec!["channels/slack.mjs", "tools/get_weather.mjs"]
    );
    assert!(root_module_ids.iter().any(|id| id.starts_with("eve:")));
    let Export::Tool(get_weather) =
        module_map.nodes[ROOT_COMPILED_AGENT_NODE_ID].modules["tools/get_weather.mjs"]
            .get("default")
            .unwrap()
            .materialize()
            .unwrap()
    else {
        panic!("expected a tool module");
    };
    assert_eq!(get_weather.description, "Get the weather.");
    assert_eq!(
        execute(
            find_tool(resolved, "get_weather"),
            json!({ "city": "Brooklyn" })
        )
        .await,
        json!({ "city": "Brooklyn", "source": "lib" })
    );

    let expected_instructions: Vec<Value> = manifest_json["instructions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|instruction| {
            let mut instruction = instruction.clone();
            instruction["owner"] = json!({ "kind": "application" });
            instruction
        })
        .collect();
    assert_eq!(resolved_instructions(resolved), expected_instructions);
    assert!(resolved.workspace_spec.root_entries.is_empty());
    assert_eq!(node_ids(&module_map), vec![ROOT_COMPILED_AGENT_NODE_ID]);
}

/// Resolved instructions in eve's JSON shape (`sourceKind` instead of adam's `is_module`).
fn resolved_instructions(agent: &ResolvedAgent) -> Vec<Value> {
    agent
        .instructions
        .iter()
        .map(|instruction| {
            json!({
                "content": instruction.content,
                "name": instruction.name,
                "logicalPath": instruction.logical_path,
                "role": instruction.role,
                "sourceId": instruction.source_id,
                "sourceKind": if instruction.is_module { "module" } else { "markdown" },
                "owner": instruction.owner,
            })
        })
        .collect()
}

#[tokio::test]
async fn loads_bundled_compiled_artifacts_when_no_app_root_is_available() {
    let app = runtime_loader_fixture();
    let compiled = app.compile();

    let session = app.session();
    let source = app.source();
    let manifest = load_compiled_manifest(&session, &source).unwrap();
    let module_map = load_compiled_module_map(&session, &source, &manifest).unwrap();

    let installed = BundledCompiledArtifacts {
        manifest: manifest.clone(),
        metadata: Some(Arc::new(compiled.metadata)),
        module_map: module_map.clone(),
    };
    let (manifest_for_check, module_map_for_check) = (manifest.clone(), module_map.clone());
    with_bundled_compiled_artifacts(
        installed,
        Some("runtime-loaders-bundled-test"),
        async move {
            let bundled_session = adam_runtime::runtime_session::get_active_runtime_session();
            let bundled = RuntimeCompiledArtifactsSource::bundled();
            let bundled_manifest = load_compiled_manifest(&bundled_session, &bundled).unwrap();
            let bundled_module_map =
                load_compiled_module_map(&bundled_session, &bundled, &bundled_manifest).unwrap();
            let bundle = get_compiled_runtime_agent_bundle(&bundled, None)
                .await
                .unwrap();

            assert_eq!(*bundled_manifest, *manifest_for_check);
            assert_eq!(
                node_ids(&bundled_module_map),
                node_ids(&module_map_for_check)
            );
            assert_eq!(
                module_ids(&bundled_module_map, ROOT_COMPILED_AGENT_NODE_ID),
                module_ids(&module_map_for_check, ROOT_COMPILED_AGENT_NODE_ID)
            );
            let description = |map: &CompiledModuleMap| match map.nodes[ROOT_COMPILED_AGENT_NODE_ID]
                .modules["tools/get_weather.mjs"]
                .get("default")
                .unwrap()
                .materialize()
                .unwrap()
            {
                Export::Tool(tool) => tool.description.clone(),
                _ => panic!("expected a tool module"),
            };
            assert_eq!(
                description(&bundled_module_map),
                description(&module_map_for_check)
            );
            let manifest_json = serde_json::to_value(&*manifest_for_check).unwrap();
            let expected: Vec<Value> = manifest_json["instructions"]
                .as_array()
                .unwrap()
                .iter()
                .map(|instruction| {
                    let mut instruction = instruction.clone();
                    instruction["owner"] = json!({ "kind": "application" });
                    instruction
                })
                .collect();
            assert_eq!(resolved_instructions(bundle.resolved_agent()), expected);
        },
    )
    .await;
}

#[tokio::test]
async fn loads_local_subagent_tools_and_sandboxes_without_indexing_lib_in_the_module_map() {
    let app = runtime_loader_subagent_fixture();
    app.compile();

    let session = app.session();
    let source = app.source();
    let manifest = load_compiled_manifest(&session, &source).unwrap();
    let module_map = load_compiled_module_map(&session, &source, &manifest).unwrap();
    let graph = resolve_runtime_agent_graph(&manifest, &module_map)
        .await
        .unwrap();
    let researcher = graph
        .nodes_by_node_id
        .get("subagents/researcher")
        .expect("researcher node");

    assert_eq!(
        node_ids(&module_map),
        vec![ROOT_COMPILED_AGENT_NODE_ID, "subagents/researcher"]
    );
    let researcher_module_ids = module_ids(&module_map, "subagents/researcher");
    assert_eq!(
        researcher_module_ids
            .iter()
            .filter(|id| !id.starts_with("eve:defaults:"))
            .collect::<Vec<_>>(),
        vec!["sandbox/sandbox.mjs", "tools/search.mjs"]
    );
    assert!(
        researcher_module_ids
            .iter()
            .any(|id| id.starts_with("eve:defaults:"))
    );
    assert_eq!(
        resolved_instructions(&researcher.agent),
        vec![json!({
            "content": "Investigate research tasks thoroughly.",
            "name": "instructions",
            "owner": { "kind": "application" },
            "logicalPath": "instructions.md",
            "role": "system",
            "sourceId": "instructions.md",
            "sourceKind": "markdown",
        })]
    );
    assert_eq!(
        researcher.agent.sandbox.source.logical_path,
        "sandbox/sandbox.mjs"
    );
    assert_eq!(
        researcher.agent.sandbox.source.source_id,
        "sandbox/sandbox.mjs"
    );
    // Authored sandboxes no longer auto-generate model tools: the tool list holds only framework
    // tools and authored tool files.
    assert!(!researcher.turn_agent().tools.iter().any(|tool| {
        tool.kind == PreparedRuntimeToolKind::AuthoredTool && tool.name.ends_with("_sandbox")
    }));
    assert_eq!(
        execute(
            find_tool(&researcher.agent, "search"),
            json!({ "query": "climate" })
        )
        .await,
        json!({ "query": "climate", "source": "subagent-lib" })
    );
}

#[tokio::test]
async fn reloads_disk_backed_tool_modules_after_authored_source_changes() {
    let mut app = runtime_loader_fixture();
    app.compile();

    // One long-lived runtime session, as in a dev host: its bundle cache must not serve the
    // stale tool after the source changes and the app is rebuilt.
    let session = app.session();
    let first = load_bundle(session.clone(), app.source()).await;
    assert_eq!(
        execute(
            find_tool(first.resolved_agent(), "get_weather"),
            json!({ "city": "Brooklyn" })
        )
        .await,
        json!({ "city": "Brooklyn", "source": "lib" })
    );

    let response = app
        .files
        .iter_mut()
        .find(|(logical_path, _)| logical_path == "lib/weather/response.mjs")
        .unwrap();
    let updated = response
        .1
        .replace("(input) {}", "(input) { /* updated-lib */ }");
    assert_ne!(updated, response.1);
    response.1 = updated;
    app.relink("tools/get_weather.mjs", weather_tool("updated-lib"));
    app.compile();
    session.set_module_map_loader(Arc::new(LinkedModuleMapLoader(app.linked())));

    let second = load_bundle(session, app.source()).await;
    assert_eq!(
        execute(
            find_tool(second.resolved_agent(), "get_weather"),
            json!({ "city": "Brooklyn" })
        )
        .await,
        json!({ "city": "Brooklyn", "source": "updated-lib" })
    );
}

#[test]
fn rejects_invalid_compiled_manifests() {
    let app = App::new();
    let paths = resolve_runtime_compiler_artifact_paths(&app.app_root());
    std::fs::create_dir_all(&paths.compile_directory_path).unwrap();
    std::fs::write(
        &paths.compiled_manifest_path,
        json!({ "kind": "not-a-eve-manifest" }).to_string(),
    )
    .unwrap();

    let error = load_compiled_manifest(&app.session(), &app.source()).unwrap_err();
    assert_eq!(
        error.path.as_deref(),
        Some(paths.compiled_manifest_path.as_str())
    );
    assert!(error.message.contains("valid compiled eve agent manifest"));
}

#[test]
fn rejects_discovery_manifests_written_to_the_compiled_manifest_path() {
    let app = App::new()
        .module("agent.mjs", agent(AgentDefinition::new("openai/gpt-5.4")))
        .file("instructions.md", "You are a precise assistant.\n");
    app.compile();

    let paths = resolve_runtime_compiler_artifact_paths(&app.app_root());
    let discovery_manifest = std::fs::read_to_string(&paths.discovery_manifest_path).unwrap();
    std::fs::write(&paths.compiled_manifest_path, discovery_manifest).unwrap();

    let error = load_compiled_manifest(&app.session(), &app.source()).unwrap_err();
    assert!(error.message.contains("valid compiled eve agent manifest"));
}

#[test]
fn rejects_invalid_compiled_module_maps() {
    let app = runtime_loader_fixture();
    app.compile();

    // A module map whose bindings the linked modules cannot satisfy: the binary no longer links
    // the tool the compiled manifest names.
    let session = app.session();
    let mut linked = app.linked();
    linked.retain(|source_path, _| !source_path.ends_with("tools/get_weather.mjs"));
    session.set_module_map_loader(Arc::new(LinkedModuleMapLoader(linked)));
    let source = app.source();
    let manifest = load_compiled_manifest(&session, &source).unwrap();

    let error = load_compiled_module_map(&session, &source, &manifest).unwrap_err();
    let paths = resolve_runtime_compiler_artifact_paths(&app.app_root());
    assert_eq!(error.path.as_deref(), Some(paths.module_map_path.as_str()));
    assert!(
        error.message.contains("tools/get_weather.mjs"),
        "{}",
        error.message
    );
}
