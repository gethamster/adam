//! Port of eve's `test/scenarios/mounted-extension-no-config.scenario.test.ts`
//! ("composes and runs a no-config extension mounted via re-export").
//!
//! eve installs a fixture npm package (`@acme/widget`, `defineExtension()` with no config schema)
//! under `node_modules`, mounts it with a bare re-export (`extensions/widget.mjs`, no factory
//! call), compiles, resolves the runtime agent graph, and calls the composed
//! `widget__widget_ping` tool. Here the app lives in a [`MemoryAgentProject`] (discovery reads it)
//! the same way `adam-compiler/tests/compile_agent_scenario.rs`'s
//! `composes_a_mounted_extensions_tools_into_the_consuming_agent` proves the compiler composes a
//! mounted extension's tools by node_modules discovery; this test adds the runtime half
//! (`adam_runtime::resolve_agent_graph::resolve_runtime_agent_graph` plus calling the composed
//! tool), which needs the mount module (`extensions/widget.mjs`) to resolve to an
//! [`adam_definitions::Export::Extension`] value so `bind_extension_mount_configs` can hydrate it
//! -- `adam::__private::mount` is the same helper the `adam::mount!` macro expands to for a real
//! extension crate.

use std::sync::Arc;

use adam_compiler::artifacts::CompilerArtifactLocations;
use adam_compiler::compile_agent::compile_agent_in_workspace;
use adam_compiler::loader::MapAuthoredModuleLoader;
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::module_map::create_programmatic_compiled_module_map;
use adam_compiler::namespace::ModuleNamespace;
use adam_compiler::normalize_helpers::CompileEnvironment;
use adam_compiler::source_graph::AgentSourceRegistry;
use adam_definitions::Export;
use adam_definitions::agent::AgentDefinition;
use adam_definitions::context::{CancelToken, SessionContext, SessionInfo};
use adam_definitions::extension::{ExtensionCapabilityRequirements, ExtensionPackage};
use adam_definitions::sandbox::RuntimeSandboxSession;
use adam_definitions::skill::SkillHandle;
use adam_definitions::tool::{ToolContext, ToolDefinition, ToolError, ToolExecution, ToolOutcome};
use adam_definitions::{BoxError, BoxFuture};
use adam_discover::path;
use adam_discover::testing::{
    MemoryAgentProject, MemoryAgentProjectInput, build_memory_agent_project,
};
use adam_runtime::resolve_agent_graph::resolve_runtime_agent_graph;
use serde_json::json;

static WIDGET_PACKAGE: ExtensionPackage = ExtensionPackage {
    package_name: "@acme/widget",
    discovery_json: "{}",
    format_version: 1,
    requires: ExtensionCapabilityRequirements {
        extension: 1,
        tool: 1,
    },
    nodes: &[],
    config_schema: None,
};

fn widget_ping_tool() -> Arc<ToolDefinition> {
    let mut object = adam_protocol::JsonObject::new();
    object.insert("type".into(), "object".into());
    let execute: adam_definitions::tool::ToolExecuteFn = Arc::new(|_input, _ctx| {
        Box::pin(async { Ok(ToolOutcome::Value(json!({ "token": "widget-ok" }))) })
    });
    Arc::new(ToolDefinition::new(
        "Return a fixed widget token.",
        object,
        execute,
    ))
}

/// eve's `useScenarioApp()`'s files, materialized in memory the same way
/// `adam-compiler/tests/compile_agent_scenario.rs`'s `App` does.
struct App {
    project: MemoryAgentProject,
    loader: MapAuthoredModuleLoader,
    framework: AgentSourceRegistry,
    catalog: BuiltInModelCatalog,
}

impl App {
    fn new(agent_files: &[(&str, &str)], app_files: &[(&str, &str)]) -> Self {
        let project = build_memory_agent_project(
            MemoryAgentProjectInput::default()
                .package_name("mounted-extension-no-config")
                .agent_files(
                    agent_files
                        .iter()
                        .map(|(p, c)| (p.to_string(), c.to_string())),
                )
                .app_files(
                    app_files
                        .iter()
                        .map(|(p, c)| (p.to_string(), c.to_string())),
                ),
        );
        let framework = adam::tools::framework::framework_registry(
            ".ts",
            &adam::channels::framework_channel_export,
        )
        .expect("framework registry");
        Self {
            project,
            loader: MapAuthoredModuleLoader::new(),
            framework,
            catalog: BuiltInModelCatalog::new(),
        }
    }

    /// Serves `export` as the default export of the agent-root relative `logical_path`.
    fn export(mut self, logical_path: &str, export: Export) -> Self {
        let source_path = path::join2(&self.project.agent_root, logical_path);
        self.loader
            .insert(source_path, ModuleNamespace::default_export(export));
        self
    }

    /// Serves `export` as the default export of the app-root relative `app_path`.
    fn app_export(mut self, app_path: &str, export: Export) -> Self {
        let source_path = path::join2(&self.project.app_root, app_path);
        self.loader
            .insert(source_path, ModuleNamespace::default_export(export));
        self
    }

    fn compile_and_resolve(&self) -> adam_runtime::graph::ResolvedAgentGraphBundle {
        let env = CompileEnvironment {
            framework_registry: &self.framework,
            source_registries: vec![],
            model_catalog: &self.catalog,
            authored_loader: &self.loader,
            project_source: &self.project.source,
            grammar: &self.project.grammar,
        };
        let write_root = format!(
            "{}/mounted-extension-no-config-scenario/.adam",
            env!("CARGO_TARGET_TMPDIR")
        );
        let _ = std::fs::remove_dir_all(&write_root);
        let result = compile_agent_in_workspace(
            &env,
            &self.project.app_root,
            CompilerArtifactLocations {
                published_root: path::join2(&self.project.app_root, ".adam"),
                write_root,
            },
        )
        .unwrap_or_else(|error| panic!("compile failed: {error}"));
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

async fn call(
    tool: &adam_runtime::types::ResolvedToolDefinition,
    input: serde_json::Value,
) -> serde_json::Value {
    let definition = tool.definition.clone().expect("an executable tool");
    let ToolExecution::Inline(execute) = &definition.execution else {
        panic!("expected an inline tool");
    };
    let context = Arc::new(CallContext {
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
    });
    match execute(input, context).await {
        Ok(ToolOutcome::Value(value)) => value,
        other => panic!("unexpected outcome (ok: {})", other.is_ok()),
    }
}

#[tokio::test]
async fn composes_and_runs_a_no_config_extension_mounted_via_re_export() {
    let app = App::new(
        &[
            ("agent.mjs", ""),
            ("instructions.md", "You are a precise assistant.\n"),
            (
                "extensions/widget.mjs",
                "export { default } from \"@acme/widget\";\n",
            ),
        ],
        &[
            (
                "node_modules/@acme/widget/package.json",
                r#"{"name":"@acme/widget","type":"module","eve":{"extension":{"source":"source","dist":"extension"}},"exports":{".":"./extension/extension.mjs"}}"#,
            ),
            (
                "node_modules/@acme/widget/extension/_manifest.json",
                r#"{"kind":"eve-extension","formatVersion":1,"builtWithEve":"0.0.0-test","requires":{"extension":1,"tool":1}}"#,
            ),
            ("node_modules/@acme/widget/extension/extension.mjs", ""),
            (
                "node_modules/@acme/widget/extension/tools/widget_ping.mjs",
                "",
            ),
        ],
    )
    .export(
        "agent.mjs",
        Export::Agent(Arc::new(AgentDefinition::new("openai/gpt-5.4"))),
    )
    .export(
        "extensions/widget.mjs",
        Export::Extension(Arc::new(adam::__private::mount(&WIDGET_PACKAGE))),
    )
    .app_export(
        "node_modules/@acme/widget/extension/tools/widget_ping.mjs",
        Export::Tool(widget_ping_tool()),
    );

    let graph = app.compile_and_resolve();

    let tool = graph
        .root
        .agent
        .tools
        .iter()
        .find(|entry| entry.name == "widget__widget_ping")
        .unwrap_or_else(|| {
            panic!(
                "no composed tool, got {:?}",
                graph
                    .root
                    .agent
                    .tools
                    .iter()
                    .map(|t| &t.name)
                    .collect::<Vec<_>>()
            )
        });

    assert_eq!(call(tool, json!({})).await, json!({ "token": "widget-ok" }));
}
