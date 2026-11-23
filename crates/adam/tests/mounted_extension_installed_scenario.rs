//! Port of eve's `test/scenarios/mounted-extension-installed.scenario.test.ts`
//! ("loads every supported contribution form from a dist-only package").
//!
//! eve builds a TypeScript-authored extension package with its real bundler (`buildExtensionPackage`)
//! into a dist-only npm package (no `extension/` source directory under `node_modules` — only
//! `package.json` plus the built `dist/` tree), mounts it twice (once on the root agent, once on a
//! nested local subagent), and exercises every contribution kind an extension can publish: static
//! tools, a dynamic-tool resolver, a channel route, a schedule, a nested local subagent, a remote
//! subagent, static skills (one with a bundled resource file, one as an on-disk `SKILL.md`
//! directory), a dynamic-skill resolver, static instructions and a dynamic-instructions resolver.
//!
//! Adapted (no adam equivalent): building the dist tree with eve's TypeScript compiler/bundler
//! (`buildExtensionPackage`) — adam has no TypeScript toolchain, so this test hand-authors the
//! package's publishable files directly (`package.json` + a `_manifest.json` + a `dist/` tree with
//! no `extension/` source directory, preserving eve's own "no source leaked" precondition), the
//! same adaptation already applied to `compile-agent.scenario.test.ts`'s tsc/bundler cases. Every
//! downstream assertion below is otherwise ported by name against real adam composition/resolution
//! code, matching `mounted_extension_no_config_scenario.rs` and
//! `mounted_extension_authored_source_scenario.rs`'s narrower mounted-extension scenarios and
//! `adam-compiler/tests/compile_agent_scenario.rs`'s per-contribution-kind compiler tests (dynamic
//! tools, schedules, recursive subagents, remote subagents, skill package files) for the shape of
//! each hand-authored contribution.
//!
//! Dropped: eve's assertion that the built `_manifest.json`'s `requires` field carries
//! `buildExtensionPackage`'s auto-detected `channel`/`schedule`/`subagent` capability versions —
//! this test hand-authors `_manifest.json` (see "Adapted" above), and that per-capability
//! compatibility-manifest logic is separately ported and tested by
//! `adam-discover/src/extension_compatibility.rs`'s `eve_port_tests` module.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use adam_channel::define_channel::{ChannelDefinition, define_channel};
use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_channel::routes::{HttpRouteDefinition, RouteDefinition, RouteHandlerArgs, route_handler};
use adam_channel::schedule_auth::SCHEDULE_APP_AUTH;
use adam_compiler::artifacts::CompilerArtifactLocations;
use adam_compiler::compile_agent::{CompileAgentResult, compile_agent_in_workspace};
use adam_compiler::loader::MapAuthoredModuleLoader;
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::module_map::create_programmatic_compiled_module_map;
use adam_compiler::namespace::ModuleNamespace;
use adam_compiler::normalize_helpers::CompileEnvironment;
use adam_compiler::source_graph::AgentSourceRegistry;
use adam_definitions::Export;
use adam_definitions::agent::AgentDefinition;
use adam_definitions::channel::{ChannelMethod, ChannelRouteMethod};
use adam_definitions::context::{CancelToken, SessionContext, SessionInfo};
use adam_definitions::dynamic::{DynamicDefinition, DynamicResolveContext, DynamicResolver};
use adam_definitions::extension::{ExtensionCapabilityRequirements, ExtensionPackage};
use adam_definitions::instructions::{DynamicInstructionsResult, InstructionsDefinition};
use adam_definitions::sandbox::RuntimeSandboxSession;
use adam_definitions::schedule::{
    ProactiveTarget, ScheduleBody, ScheduleDefinition, ScheduleHandlerArgs,
};
use adam_definitions::skill::{DynamicSkillResult, SkillDefinition, SkillFileContent};
use adam_definitions::subagent::{RemoteAgentDefinition, RemoteAgentUrl, SubagentExport};
use adam_definitions::tool::{
    DynamicToolResult, ToolContext, ToolDefinition, ToolError, ToolExecution, ToolOutcome,
};
use adam_definitions::{BoxError, BoxFuture};
use adam_discover::module_grammar::ModuleGrammar;
use adam_discover::project_source::DiskProjectSource;
use adam_runtime::graph::ResolvedAgentGraphBundle;
use adam_runtime::resolve_agent_graph::resolve_runtime_agent_graph;
use serde::{Deserialize, Serialize};
use serde_json::json;

const PACKAGE_NAME: &str = "@acme/installed-crm";

const CRM_CONFIG_SCHEMA: &str = r#"{
    "type": "object",
    "properties": { "apiKey": { "type": "string" } },
    "required": ["apiKey"]
}"#;

static CRM_PACKAGE: ExtensionPackage = ExtensionPackage {
    package_name: PACKAGE_NAME,
    discovery_json: "{}",
    format_version: 1,
    requires: ExtensionCapabilityRequirements {
        extension: 1,
        tool: 1,
    },
    nodes: &[],
    config_schema: Some(CRM_CONFIG_SCHEMA),
};

#[derive(Clone, Serialize, Deserialize)]
struct CrmConfig {
    #[serde(rename = "apiKey")]
    api_key: String,
}

fn bound_api_key() -> String {
    CRM_PACKAGE
        .config::<CrmConfig>()
        .expect("the runtime bound the mount's config before any node resolves")
        .api_key
        .clone()
}

fn echo_tool() -> Arc<ToolDefinition> {
    let mut object = adam_protocol::JsonObject::new();
    object.insert("type".into(), "object".into());
    let execute: adam_definitions::tool::ToolExecuteFn = Arc::new(|_input, _ctx| {
        Box::pin(async { Ok(ToolOutcome::Value(json!({ "apiKey": bound_api_key() }))) })
    });
    Arc::new(ToolDefinition::new(
        "Echo the configured API key.",
        object,
        execute,
    ))
}

fn shout_tool() -> Arc<ToolDefinition> {
    let mut object = adam_protocol::JsonObject::new();
    object.insert("type".into(), "object".into());
    let execute: adam_definitions::tool::ToolExecuteFn = Arc::new(|_input, _ctx| {
        Box::pin(async {
            Ok(ToolOutcome::Value(
                json!({ "apiKey": bound_api_key().to_uppercase() }),
            ))
        })
    });
    Arc::new(ToolDefinition::new(
        "Shout the configured API key.",
        object,
        execute,
    ))
}

fn quote_tool() -> Arc<ToolDefinition> {
    let mut object = adam_protocol::JsonObject::new();
    object.insert("type".into(), "object".into());
    let execute: adam_definitions::tool::ToolExecuteFn = Arc::new(|_input, _ctx| {
        Box::pin(async { Ok(ToolOutcome::Value(json!({ "apiKey": bound_api_key() }))) })
    });
    Arc::new(ToolDefinition::new(
        "Quote the configured API key.",
        object,
        execute,
    ))
}

fn key_tool() -> Arc<ToolDefinition> {
    let mut object = adam_protocol::JsonObject::new();
    object.insert("type".into(), "object".into());
    let execute: adam_definitions::tool::ToolExecuteFn = Arc::new(|_input, _ctx| {
        Box::pin(async { Ok(ToolOutcome::Value(json!({ "apiKey": bound_api_key() }))) })
    });
    Arc::new(ToolDefinition::new(
        "Read the configured API key.",
        object,
        execute,
    ))
}

/// The `tools/dynamic.mjs` function returns `{ quote: <tool> }`.
fn dynamic_tool_definition() -> Arc<DynamicDefinition<DynamicToolResult>> {
    let resolver: DynamicResolver<DynamicToolResult> = Arc::new(|_ctx| {
        Box::pin(async {
            let mut map = BTreeMap::new();
            map.insert("quote".to_string(), quote_tool());
            Ok(DynamicToolResult::Map(map))
        })
    });
    Arc::new(DynamicDefinition::new(resolver))
}

/// The `skills/oncall.mjs` function returns `{ escalation: <skill> }`.
fn dynamic_skill_definition() -> Arc<DynamicDefinition<DynamicSkillResult>> {
    let resolver: DynamicResolver<DynamicSkillResult> = Arc::new(|_ctx| {
        Box::pin(async {
            let mut map = BTreeMap::new();
            map.insert(
                "escalation".to_string(),
                SkillDefinition {
                    description: "Escalate an incident.".into(),
                    license: None,
                    markdown: "# Escalation\nPage the on-call.".into(),
                    metadata: None,
                    files: None,
                },
            );
            Ok(DynamicSkillResult::Map(map))
        })
    });
    Arc::new(DynamicDefinition::new(resolver))
}

/// The `instructions/dynamic.mjs` function returns a single instructions prompt.
fn dynamic_instructions_definition() -> Arc<DynamicDefinition<DynamicInstructionsResult>> {
    let resolver: DynamicResolver<DynamicInstructionsResult> = Arc::new(|_ctx| {
        Box::pin(async {
            Ok(Some(InstructionsDefinition::system(
                "Treat CRM results as authoritative.",
            )))
        })
    });
    Arc::new(DynamicDefinition::new(resolver))
}

/// The `channels/status.mjs` channel: `GET /crm/status` answering the bound API key as plain text.
fn crm_channel() -> Arc<dyn adam_definitions::channel::ChannelExport> {
    define_channel(ChannelDefinition::<()>::new(vec![RouteDefinition::Http(
        HttpRouteDefinition {
            method: ChannelMethod::Get,
            path: "/crm/status".to_string(),
            handler: route_handler(|_request, _args| async {
                Ok(ChannelResponse::text(http::StatusCode::OK, bound_api_key()))
            }),
        },
    )]))
}

/// Minimal [`RouteHandlerArgs`] for a route that never calls continuation/cross-channel ops.
fn route_handler_args() -> RouteHandlerArgs {
    RouteHandlerArgs {
        from: Arc::new(|_| panic!("not used by the /crm/status route")),
        resolve_session: Arc::new(|_| panic!("not used by the /crm/status route")),
        attach_session: Arc::new(|_| panic!("not used by the /crm/status route")),
        to: Arc::new(|_, _| panic!("not used by the /crm/status route")),
        params: Default::default(),
        wait_until: Arc::new(|_| {}),
        request_ip: None,
        extensions: Default::default(),
    }
}

/// Arguments for invoking a [`ScheduleHandlerArgs`] run function directly in a test: captures the
/// `wait_until` task into a slot the caller retains outside the `Box<dyn ScheduleHandlerArgs>`, so
/// it can be awaited after `run` returns -- mirroring eve's test overriding `waitUntil` to capture
/// the scheduled promise.
struct TestScheduleArgs {
    captured_task: Arc<Mutex<Option<BoxFuture<'static, ()>>>>,
}

impl ScheduleHandlerArgs for TestScheduleArgs {
    fn to(
        &self,
        _channel: &dyn adam_definitions::channel::ChannelExport,
        _target: serde_json::Value,
    ) -> Box<dyn ProactiveTarget> {
        panic!("not used by the crm__sync schedule")
    }
    fn wait_until(&self, task: BoxFuture<'static, ()>) {
        *self.captured_task.lock().unwrap() = Some(task);
    }
    fn app_auth(&self) -> adam_protocol::SessionAuthContext {
        SCHEDULE_APP_AUTH.clone()
    }
}

/// eve's `useScenarioApp()`'s files, written to a real temporary app root (as
/// `adam-runtime/tests/compiled_artifacts_bootstrap_scenario.rs`'s `compile` does), since the
/// `guide` skill below is an on-disk `SKILL.md` directory: the compiler's skill-package
/// materialization step (`adam-compiler/src/workspace_resources.rs::materialize_skill`) copies a
/// skill package's `root_path` with real `std::fs` calls, which only resolves for a
/// [`DiskProjectSource`]-backed project, not an in-memory one.
struct App {
    #[allow(dead_code)]
    dir: tempfile::TempDir,
    app_root: String,
    loader: MapAuthoredModuleLoader,
    framework: AgentSourceRegistry,
    catalog: BuiltInModelCatalog,
    grammar: ModuleGrammar,
}

impl App {
    fn new(agent_files: &[(&str, &str)], app_files: &[(&str, &str)]) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let app_root = dir
            .path()
            .canonicalize()
            .expect("canonicalize app root")
            .to_str()
            .expect("utf8 app root")
            .to_string();
        std::fs::write(
            Path::new(&app_root).join("package.json"),
            json!({ "name": "mounted-extension-installed" }).to_string(),
        )
        .expect("write package.json");
        for (logical_path, content) in agent_files {
            let file = Path::new(&app_root).join("agent").join(logical_path);
            std::fs::create_dir_all(file.parent().expect("parent")).expect("create agent dir");
            std::fs::write(file, content).expect("write agent file");
        }
        for (logical_path, content) in app_files {
            let file = Path::new(&app_root).join(logical_path);
            std::fs::create_dir_all(file.parent().expect("parent")).expect("create app dir");
            std::fs::write(file, content).expect("write app file");
        }
        let framework = adam::tools::framework::framework_registry(
            ".ts",
            &adam::channels::framework_channel_export,
        )
        .expect("framework registry");
        Self {
            dir,
            app_root,
            loader: MapAuthoredModuleLoader::new(),
            framework,
            catalog: BuiltInModelCatalog::new(),
            grammar: ModuleGrammar::eve(),
        }
    }

    /// Serves `export` as the default export of the agent-root relative `logical_path`.
    fn export(mut self, logical_path: &str, export: Export) -> Self {
        let source_path = Path::new(&self.app_root)
            .join("agent")
            .join(logical_path)
            .to_str()
            .expect("utf8 source path")
            .to_string();
        self.loader
            .insert(source_path, ModuleNamespace::default_export(export));
        self
    }

    /// Serves `export` as the default export of the app-root relative `app_path`.
    fn app_export(mut self, app_path: &str, export: Export) -> Self {
        let source_path = Path::new(&self.app_root)
            .join(app_path)
            .to_str()
            .expect("utf8 source path")
            .to_string();
        self.loader
            .insert(source_path, ModuleNamespace::default_export(export));
        self
    }

    fn compile(&self) -> CompileAgentResult {
        let env = CompileEnvironment {
            framework_registry: &self.framework,
            source_registries: vec![],
            model_catalog: &self.catalog,
            authored_loader: &self.loader,
            project_source: &DiskProjectSource,
            grammar: &self.grammar,
        };
        let artifacts = format!("{}/.adam", self.app_root);
        compile_agent_in_workspace(
            &env,
            &self.app_root,
            CompilerArtifactLocations {
                published_root: artifacts.clone(),
                write_root: artifacts,
            },
        )
        .unwrap_or_else(|error| panic!("compile failed: {error}"))
    }

    fn resolve(&self, result: &CompileAgentResult) -> ResolvedAgentGraphBundle {
        let module_map = create_programmatic_compiled_module_map(
            &result.manifest,
            &[&self.framework],
            &self.loader,
        )
        .unwrap_or_else(|error| panic!("module map failed: {error}"));
        futures::executor::block_on(resolve_runtime_agent_graph(&result.manifest, &module_map))
            .unwrap_or_else(|error| panic!("resolve failed: {error}"))
    }
}

struct CallContext {
    session: SessionInfo,
    abort: CancelToken,
}

impl SessionContext for CallContext {
    fn session(&self) -> &SessionInfo {
        &self.session
    }
    fn get_sandbox(&self) -> BoxFuture<'_, Result<Arc<dyn RuntimeSandboxSession>, BoxError>> {
        Box::pin(async { Err("no sandbox in this test".into()) })
    }
    fn get_skill(
        &self,
        _identifier: &str,
    ) -> Result<Box<dyn adam_definitions::skill::SkillHandle>, BoxError> {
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
        _provider: adam_definitions::connection::ToolAuthProvider,
        _options: Option<adam_definitions::connection::ToolAuthOptions>,
    ) -> BoxFuture<
        '_,
        Result<
            adam_definitions::connection::TokenResult,
            adam_definitions::connection::ConnectionAuthError,
        >,
    > {
        Box::pin(async {
            Err(adam_definitions::connection::ConnectionAuthError::required(
                "test",
            ))
        })
    }
    fn require_auth(
        &self,
        _provider: adam_definitions::connection::ToolAuthProvider,
        _options: Option<adam_definitions::connection::ToolAuthOptions>,
    ) -> ToolError {
        ToolError::message("no connections in this test")
    }
}

fn call_context() -> Arc<CallContext> {
    Arc::new(CallContext {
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

async fn call(
    tool: &adam_runtime::types::ResolvedToolDefinition,
    input: serde_json::Value,
) -> serde_json::Value {
    let definition = tool.definition.clone().expect("an executable tool");
    let ToolExecution::Inline(execute) = &definition.execution else {
        panic!("expected an inline tool");
    };
    match execute(input, call_context()).await {
        Ok(ToolOutcome::Value(value)) => value,
        other => panic!("unexpected outcome (ok: {})", other.is_ok()),
    }
}

fn resolve_context(graph: &ResolvedAgentGraphBundle) -> DynamicResolveContext {
    let mut context = adam_context::ContextContainer::new();
    context.set(&adam_context::keys::SESSION_ID_KEY, "session_1".into());
    let definition = graph
        .root
        .agent
        .config
        .as_ref()
        .expect("fixture agent definition");
    let model = match &definition.model {
        adam_runtime::types::ResolvedAgentModel::Static(model) => {
            Some(adam_context::keys::RuntimeModelReference {
                model: model.clone(),
                reasoning: definition.reasoning,
            })
        }
        adam_runtime::types::ResolvedAgentModel::Dynamic(_) => None,
    };
    context.set(&adam_context::keys::STATIC_MODEL_REFERENCE_KEY, model);
    adam_context::dynamic_resolve_context::build_resolve_context(&context, Vec::new(), None)
        .unwrap()
}

/// The extension's dist tree: every file `buildInstalledExtensionFiles()` writes in eve, minus
/// the `extension/` source directory (dist-only, matching eve's own precondition).
fn extension_files() -> Vec<(&'static str, &'static str)> {
    vec![
        (
            "node_modules/@acme/installed-crm/package.json",
            r#"{"name":"@acme/installed-crm","type":"module","eve":{"extension":{"dist":"dist"}},"exports":{".":"./dist/index.mjs"}}"#,
        ),
        (
            "node_modules/@acme/installed-crm/dist/_manifest.json",
            r#"{"kind":"eve-extension","formatVersion":3,"builtWithEve":"0.1.0","contractMajor":0}"#,
        ),
        ("node_modules/@acme/installed-crm/dist/index.mjs", ""),
        ("node_modules/@acme/installed-crm/dist/tools/echo.mjs", ""),
        ("node_modules/@acme/installed-crm/dist/tools/shout.mjs", ""),
        (
            "node_modules/@acme/installed-crm/dist/tools/dynamic.mjs",
            "",
        ),
        (
            "node_modules/@acme/installed-crm/dist/channels/status.mjs",
            "",
        ),
        (
            "node_modules/@acme/installed-crm/dist/schedules/sync.mjs",
            "",
        ),
        (
            "node_modules/@acme/installed-crm/dist/subagents/reviewer/agent.mjs",
            "",
        ),
        (
            "node_modules/@acme/installed-crm/dist/subagents/reviewer/tools/key.mjs",
            "",
        ),
        (
            "node_modules/@acme/installed-crm/dist/subagents/weather.mjs",
            "",
        ),
        ("node_modules/@acme/installed-crm/dist/skills/notes.mjs", ""),
        (
            "node_modules/@acme/installed-crm/dist/skills/research.mjs",
            "",
        ),
        (
            "node_modules/@acme/installed-crm/dist/skills/guide/SKILL.md",
            "---\ndescription: How to triage with the CRM.\n---\n\n# Guide\n\nFollow references/steps.md.\n",
        ),
        (
            "node_modules/@acme/installed-crm/dist/skills/guide/references/steps.md",
            "# Steps\n",
        ),
        (
            "node_modules/@acme/installed-crm/dist/skills/oncall.mjs",
            "",
        ),
        (
            "node_modules/@acme/installed-crm/dist/instructions/policy.md",
            "Prefer the CRM tools for account questions.\n",
        ),
        (
            "node_modules/@acme/installed-crm/dist/instructions/dynamic.mjs",
            "",
        ),
    ]
}

#[tokio::test]
async fn loads_every_supported_contribution_form_from_a_dist_only_package() {
    let sync_result: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let sync_result_for_schedule = sync_result.clone();
    let sync_schedule = Arc::new(ScheduleDefinition::run(
        "0 9 * * *",
        Arc::new(move |args| {
            let sync_result = sync_result_for_schedule.clone();
            Box::pin(async move {
                let api_key = bound_api_key();
                args.wait_until(Box::pin(async move {
                    *sync_result.lock().unwrap() = Some(api_key);
                }));
                Ok(())
            })
        }),
    ));

    let app = App::new(
        &[
            ("agent.mjs", ""),
            ("instructions.md", "You are a precise assistant.\n"),
            (
                "extensions/crm.mjs",
                "import crm from \"@acme/installed-crm\";\nexport default crm({ apiKey: \"sk-installed\" });\n",
            ),
            ("subagents/manager/agent.mjs", ""),
            (
                "subagents/manager/extensions/nested.mjs",
                "import crm from \"@acme/installed-crm\";\nexport default crm({ apiKey: \"sk-installed\" });\n",
            ),
        ],
        &extension_files(),
    )
    .export(
        "agent.mjs",
        Export::Agent(Arc::new(AgentDefinition::new("openai/gpt-5.4"))),
    )
    .export(
        "extensions/crm.mjs",
        Export::Extension(Arc::new(adam::__private::mount_with_config(
            &CRM_PACKAGE,
            CrmConfig {
                api_key: "sk-installed".to_string(),
            },
        ))),
    )
    .export("subagents/manager/agent.mjs", {
        let mut definition = AgentDefinition::new("openai/gpt-5.4");
        definition.description = Some("Manage CRM reviews.".into());
        Export::Agent(Arc::new(definition))
    })
    .export(
        "subagents/manager/extensions/nested.mjs",
        Export::Extension(Arc::new(adam::__private::mount_with_config(
            &CRM_PACKAGE,
            CrmConfig {
                api_key: "sk-installed".to_string(),
            },
        ))),
    )
    .app_export(
        "node_modules/@acme/installed-crm/dist/skills/notes.mjs",
        Export::Skill(Arc::new(SkillDefinition {
            description: "Take structured notes.".into(),
            license: None,
            markdown: "# Notes\nRecord decisions as bullet points.".into(),
            metadata: None,
            files: None,
        })),
    )
    .app_export(
        "node_modules/@acme/installed-crm/dist/tools/echo.mjs",
        Export::Tool(echo_tool()),
    )
    .app_export(
        "node_modules/@acme/installed-crm/dist/tools/shout.mjs",
        Export::Tool(shout_tool()),
    )
    .app_export(
        "node_modules/@acme/installed-crm/dist/tools/dynamic.mjs",
        Export::DynamicTools(dynamic_tool_definition()),
    )
    .app_export(
        "node_modules/@acme/installed-crm/dist/channels/status.mjs",
        Export::Channel(crm_channel()),
    )
    .app_export(
        "node_modules/@acme/installed-crm/dist/schedules/sync.mjs",
        Export::Schedule(sync_schedule.clone()),
    )
    .app_export(
        "node_modules/@acme/installed-crm/dist/subagents/reviewer/agent.mjs",
        {
            let mut definition = AgentDefinition::new("openai/gpt-5.4");
            definition.description = Some("Review CRM records.".into());
            Export::Agent(Arc::new(definition))
        },
    )
    .app_export(
        "node_modules/@acme/installed-crm/dist/subagents/reviewer/tools/key.mjs",
        Export::Tool(key_tool()),
    )
    .app_export(
        "node_modules/@acme/installed-crm/dist/subagents/weather.mjs",
        Export::Subagent(SubagentExport::Remote(Arc::new(RemoteAgentDefinition {
            remote_protocol: adam_definitions::subagent::RemoteAgentProtocol::NativeUnversioned,
            auth: None,
            description: "Answer weather questions.".into(),
            forward_principal: None,
            headers: None,
            output_schema: None,
            path: "/eve/v1/session".into(),
            tool: None,
            url: RemoteAgentUrl::Static("https://weather.example.com".into()),
            workspace_name: None,
        }))),
    )
    .app_export(
        "node_modules/@acme/installed-crm/dist/skills/research.mjs",
        Export::Skill(Arc::new(SkillDefinition {
            description: "Research an account.".into(),
            license: None,
            markdown: "# Research\nUse the checklist.".into(),
            metadata: None,
            files: Some(BTreeMap::from([(
                "references/checklist.md".to_string(),
                SkillFileContent::Text("# Checklist\n".into()),
            )])),
        })),
    )
    .app_export(
        "node_modules/@acme/installed-crm/dist/skills/oncall.mjs",
        Export::DynamicSkills(dynamic_skill_definition()),
    )
    .app_export(
        "node_modules/@acme/installed-crm/dist/instructions/dynamic.mjs",
        Export::DynamicInstructions(dynamic_instructions_definition()),
    );

    // No source directory leaked into the installed package: only `package.json` and `dist/`.
    assert!(
        extension_files()
            .iter()
            .all(|(path, _)| !path.contains("@acme/installed-crm/extension/")),
    );

    let result = app.compile();

    let sync = result
        .manifest
        .schedules
        .iter()
        .find(|entry| entry.name == "crm__sync")
        .unwrap_or_else(|| panic!("no composed schedule in {:?}", result.manifest.schedules));
    assert_eq!(sync.cron, "0 9 * * *");
    assert!(sync.has_run);
    assert_eq!(sync.source_id, "ext:crm:schedules/sync.mjs");
    assert!(matches!(sync_schedule.body, ScheduleBody::Run(_)));

    let graph = app.resolve(&result);

    let echo = graph
        .root
        .agent
        .tools
        .iter()
        .find(|entry| entry.name == "crm__echo")
        .unwrap_or_else(|| panic!("no composed echo tool"));
    assert_eq!(
        call(echo, json!({})).await,
        json!({ "apiKey": "sk-installed" })
    );

    let shout = graph
        .root
        .agent
        .tools
        .iter()
        .find(|entry| entry.name == "crm__shout")
        .unwrap_or_else(|| panic!("no composed shout tool"));
    assert_eq!(
        call(shout, json!({})).await,
        json!({ "apiKey": "SK-INSTALLED" })
    );

    let status = graph
        .root
        .agent
        .channels
        .iter()
        .find(|entry| entry.name == "crm__status")
        .unwrap_or_else(|| panic!("no composed channel"));
    assert_eq!(status.method, ChannelRouteMethod::Get);
    assert_eq!(status.source_id, "ext:crm:channels/status.mjs");
    assert_eq!(status.url_path, "/crm/status");
    let request = ChannelRequest::new(
        http::Method::GET,
        "https://example.com/crm/status".parse().unwrap(),
    );
    let response = (status.fetch)(request, route_handler_args()).await.unwrap();
    assert_eq!(
        String::from_utf8(response.body_bytes().to_vec()).unwrap(),
        "sk-installed"
    );

    // Use the same retained, source-scoped export loader as host schedule dispatch.
    let schedule_source = adam_runtime::resolve_helpers::create_resolved_module_source_ref(
        &sync.source_id,
        &sync.logical_path,
        None,
    );
    let Export::Schedule(bound_schedule) =
        adam_runtime::resolve_helpers::load_resolved_module_export(
            &graph.module_map,
            None,
            &schedule_source,
            "schedule",
        )
        .unwrap()
    else {
        panic!("expected a retained schedule export");
    };
    let ScheduleBody::Run(run) = &bound_schedule.body else {
        panic!("expected a run-form schedule");
    };
    let captured_task = Arc::new(Mutex::new(None));
    run(Box::new(TestScheduleArgs {
        captured_task: captured_task.clone(),
    }))
    .await
    .unwrap();
    let task = captured_task
        .lock()
        .unwrap()
        .take()
        .expect("the schedule called wait_until");
    task.await;
    assert_eq!(
        sync_result.lock().unwrap().clone(),
        Some("sk-installed".to_string())
    );

    let reviewer = graph
        .root
        .subagent_registry
        .subagents_by_name
        .get("crm__reviewer")
        .unwrap_or_else(|| panic!("no composed reviewer subagent"));
    let adam_runtime::types::ResolvedRuntimeDelegationNode::Subagent(reviewer_node) =
        &reviewer.definition
    else {
        panic!("expected a local subagent node");
    };
    assert_eq!(reviewer_node.name, "crm__reviewer");
    assert_eq!(reviewer_node.source.source_id, "ext:crm:subagents/reviewer");
    let reviewer_graph_node = graph
        .nodes_by_node_id
        .get(&reviewer_node.node_id)
        .unwrap_or_else(|| panic!("no resolved node for the reviewer subagent"));
    let key = reviewer_graph_node
        .agent
        .tools
        .iter()
        .find(|entry| entry.name == "key")
        .unwrap_or_else(|| panic!("no key tool on the reviewer subagent"));
    assert_eq!(
        call(key, json!({})).await,
        json!({ "apiKey": "sk-installed" })
    );

    let weather = graph
        .root
        .subagent_registry
        .subagents_by_name
        .get("crm__weather")
        .unwrap_or_else(|| panic!("no composed weather subagent"));
    let adam_runtime::types::ResolvedRuntimeDelegationNode::Remote(weather_node) =
        &weather.definition
    else {
        panic!("expected a remote subagent node");
    };
    assert_eq!(
        weather_node.source.source_id,
        "ext:crm:subagents/weather.mjs"
    );
    assert_eq!(weather_node.url, "https://weather.example.com");

    let manager = graph
        .root
        .subagent_registry
        .subagents_by_name
        .get("manager")
        .unwrap_or_else(|| panic!("no manager subagent"));
    let manager_node_id = manager.definition.node_id().to_string();
    let manager_graph_node = graph
        .nodes_by_node_id
        .get(&manager_node_id)
        .unwrap_or_else(|| panic!("no resolved node for the manager subagent"));
    let nested_reviewer = manager_graph_node
        .subagent_registry
        .subagents_by_name
        .get("nested__reviewer")
        .unwrap_or_else(|| panic!("no nested__reviewer under the manager subagent"));
    let adam_runtime::types::ResolvedRuntimeDelegationNode::Subagent(nested_reviewer_node) =
        &nested_reviewer.definition
    else {
        panic!("expected a local subagent node");
    };
    let nested_reviewer_graph_node = graph
        .nodes_by_node_id
        .get(&nested_reviewer_node.node_id)
        .unwrap_or_else(|| panic!("no resolved node for the nested reviewer subagent"));
    let nested_key = nested_reviewer_graph_node
        .agent
        .tools
        .iter()
        .find(|entry| entry.name == "key")
        .unwrap_or_else(|| panic!("no key tool on the nested reviewer subagent"));
    assert_eq!(
        call(nested_key, json!({})).await,
        json!({ "apiKey": "sk-installed" })
    );

    let skill_names: Vec<&str> = graph
        .root
        .agent
        .skills
        .iter()
        .map(|skill| skill.name.as_str())
        .collect();
    assert!(skill_names.contains(&"crm__notes"), "{skill_names:?}");
    assert!(skill_names.contains(&"crm__research"), "{skill_names:?}");
    assert!(skill_names.contains(&"crm__guide"), "{skill_names:?}");
    let notes = graph
        .root
        .agent
        .skills
        .iter()
        .find(|skill| skill.name == "crm__notes")
        .unwrap();
    assert!(
        notes
            .markdown
            .contains("Record decisions as bullet points.")
    );
    let research = graph
        .root
        .agent
        .skills
        .iter()
        .find(|skill| skill.name == "crm__research")
        .unwrap();
    assert!(research.markdown.contains("Use the checklist."));

    let skills_resource_root = format!(
        "{}/workspace-resources/__root__/skills",
        result.paths.compile_directory_path
    );
    assert_eq!(
        std::fs::read_to_string(format!(
            "{skills_resource_root}/crm__guide/references/steps.md"
        ))
        .unwrap(),
        "# Steps\n"
    );
    assert_eq!(
        std::fs::read_to_string(format!(
            "{skills_resource_root}/crm__research/references/checklist.md"
        ))
        .unwrap(),
        "# Checklist\n"
    );

    let dynamic_tools = graph
        .root
        .agent
        .dynamic_tool_resolvers
        .iter()
        .find(|resolver| resolver.slug == "crm__dynamic")
        .unwrap_or_else(|| panic!("no composed dynamic tool resolver"));
    let produced_tools = (dynamic_tools.definition.evaluate)(resolve_context(&graph))
        .await
        .unwrap();
    let DynamicToolResult::Map(produced_tools) = produced_tools else {
        panic!("expected a map of produced tools");
    };
    let quote = produced_tools.get("quote").expect("a produced quote tool");
    let ToolExecution::Inline(execute) = &quote.execution else {
        panic!("expected an inline tool");
    };
    match execute(json!({}), call_context()).await {
        Ok(ToolOutcome::Value(value)) => assert_eq!(value, json!({ "apiKey": "sk-installed" })),
        other => panic!("unexpected outcome (ok: {})", other.is_ok()),
    }

    let dynamic_skills = graph
        .root
        .agent
        .dynamic_skill_resolvers
        .iter()
        .find(|resolver| resolver.slug == "crm__oncall")
        .unwrap_or_else(|| panic!("no composed dynamic skill resolver"));
    let produced_skills = (dynamic_skills.definition.evaluate)(resolve_context(&graph))
        .await
        .unwrap();
    let DynamicSkillResult::Map(produced_skills) = produced_skills else {
        panic!("expected a map of produced skills");
    };
    assert!(
        produced_skills
            .get("escalation")
            .expect("a produced escalation skill")
            .markdown
            .contains("Page the on-call.")
    );

    let dynamic_instructions = graph
        .root
        .agent
        .dynamic_instructions_resolvers
        .iter()
        .find(|resolver| resolver.slug == "crm__dynamic")
        .unwrap_or_else(|| panic!("no composed dynamic instructions resolver"));
    let produced_instructions = (dynamic_instructions.definition.evaluate)(resolve_context(&graph))
        .await
        .unwrap()
        .expect("a produced instructions prompt");
    assert_eq!(
        produced_instructions.content,
        "Treat CRM results as authoritative."
    );

    let instructions_joined: String = graph
        .root
        .agent
        .instructions
        .iter()
        .map(|entry| entry.content.clone())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(instructions_joined.contains("Prefer the CRM tools for account questions."));
}
