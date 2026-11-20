//! Port of eve's `test/scenarios/compile-agent.scenario.test.ts` ("compiler artifacts" and
//! "compileAgent").
//!
//! eve writes a throwaway app to disk, lets `compileAgent` bundle and import each authored
//! module, and inspects the written `.eve/` artifacts. Here the app lives in a
//! [`MemoryProjectSource`] (discovery reads it), each authored module's default export is served
//! by a [`MapAuthoredModuleLoader`] keyed by its source path (adam links modules into the binary
//! instead of importing them), and [`compile_agent_in_workspace`] writes the artifacts under
//! `CARGO_TARGET_TMPDIR` while recording them at the app's `.adam/` published root.
//!
//! Adapted (no adam equivalent), by eve title:
//! - "loads the selected memory and derived wrapper from a generated map in a fresh process":
//!   eve imports the generated JavaScript module map in a child Node process; adam's module map
//!   is a JSON index resolved against constructors linked into the binary.
//! - "narrows authored channel metadata without generated declarations": a `tsc` type-check of
//!   generated `.d.ts` declarations; Rust channel metadata is typed by the compiler itself.
//! - "compiles verbose-bundling fixture tools that import from @/ and @/lib/* aliases" and
//!   "compiles authored modules from cjs and cts extensions": JavaScript bundler/module-format
//!   behavior; adam links Rust modules.
//! - "rejects unsupported inline local subagent fields instead of silently dropping them",
//!   "rejects legacy workspace kind fields in authored agent config modules",
//!   "rejects the removed experimental.codeMode field" and
//!   "rejects the removed experimental.subagentPersistentSessions field": runtime shape checks
//!   of an untyped JavaScript object; `AgentDefinition` has none of these fields, so the Rust
//!   compiler rejects them before adam's compiler runs.
//!
//! - "compiles extension-variant authored modules from a fixture app": the fixture mixes
//!   `.cjs`/`.cts`/`.mts`/`.mjs` authored modules to exercise JavaScript module-format loading;
//!   adam authors every module as `.rs`.
//!
//! "compiles the provided sleep definition as a workflow tool" is ported in
//! `adam-tools/tests/compile_agent_sleep_scenario.rs` (it needs the real `sleep` definition, and
//! `adam-tools` depends on this crate).
//!
//! Within ported cases, the type-level halves are dropped: the omitted-`model` rejection in
//! "uses the framework default model when agent.ts is omitted" (`AgentDefinition::new` requires
//! a model) and the non-string key in "rejects sandbox bootstrap revalidation keys that resolve
//! to empty or non-string values" (the key function returns a `String`).
//!
//! Also ports `compiler/normalize-sandbox.scenario.test.ts` ("sandbox compilation").
//! "compiles an exported environment and selector" is **adapted** (no adam equivalent), for the
//! same reason as `compiler/normalize-sandbox.test.ts`'s row: adam models parent selection as the
//! typed `SandboxDefinition::Parent` variant, so there is no `DefaultSandbox.environment()`
//! callback or `environmentExportName` field to compile. "compiles managed child resources for
//! runtime rejection" is ported below as
//! `compiles_managed_child_resources_for_runtime_rejection`.
//!
//! Also ports `compiler/subagent-execution.scenario.test.ts` ("subagent compilation").
//! "compiles a local subagent without an execution selector" is ported below as
//! `compiles_a_local_subagent_without_task_update_in_its_tools` (adam's `CompiledSubagentNode`
//! never carries an `execution` field at all, so only the tool-composition half is a live
//! assertion). "compiles a subagent without root configuration" is
//! `hand-checked:` against `uses_the_authored_local_subagent_id_as_the_canonical_compiled_runtime_id`
//! above: both fixtures are a plain local subagent with no root `agent.ts` configuration hook,
//! and that test already asserts the subagent compiles and is named `researcher`.
//!
//! Also ports `compiler/module-lifecycle.scenario.test.ts` ("authored module lifecycle") as
//! `classifies_static_dynamic_direct_model_and_remote_subagent_configs`.

// The crate's own `CompileAgentFailure` is large by design (see `lib.rs`).
#![allow(clippy::result_large_err)]

mod common;

use std::sync::Arc;

use adam_compiler::artifacts::{
    COMPILE_METADATA_KIND, COMPILE_METADATA_VERSION, CompilerArtifactLocations,
    CreateCompileMetadataInput, create_compile_metadata, resolve_compiler_artifact_paths,
};
use adam_compiler::compile_agent::{
    CompileAgentFailure, CompileAgentResult, compile_agent_in_workspace,
};
use adam_compiler::loader::MapAuthoredModuleLoader;
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::namespace::ModuleNamespace;
use adam_compiler::normalize_helpers::CompileEnvironment;
use adam_compiler::source_graph::AgentSourceRegistry;
use adam_compiler::testing::{StubChannel, stub_dynamic, stub_tool, test_framework_registry};
use adam_definitions::Export;
use adam_definitions::agent::{
    AgentDefinition, DEFAULT_AGENT_MODEL_ID, ModelInstance, ModelSelection, StaticModel,
};
use adam_definitions::channel::ChannelRouteMethod;
use adam_definitions::dynamic::{DynamicDefinition, DynamicResolver};
use adam_definitions::sandbox::{OwnSandboxDefinition, SandboxDefinition};
use adam_definitions::schedule::ScheduleDefinition;
use adam_definitions::subagent::{DynamicSubagentResult, SubagentExport};
use adam_discover::diagnostics::DiscoverDiagnosticsSummary;
use adam_discover::path;
use adam_discover::testing::{
    MemoryAgentProject, MemoryAgentProjectInput, build_memory_agent_project,
};
use common::{assert_match_object, json};
use serde_json::{Value, json};

/// eve's `createAppRoot(..., { packageName: "test-agent" })` plus the authored modules it wrote.
struct App {
    project: MemoryAgentProject,
    loader: MapAuthoredModuleLoader,
    framework: AgentSourceRegistry,
    catalog: BuiltInModelCatalog,
    write_root: String,
}

impl App {
    /// `name` keeps each test's artifacts apart; `files` are agent-root relative (content only
    /// matters for markdown); `directories` are agent-root relative empty directories.
    fn new(name: &str, files: &[(&str, &str)], directories: &[&str]) -> Self {
        Self::with_app_files(name, files, directories, &[])
    }

    /// As [`App::new`], plus app-root relative files (e.g. an installed extension package).
    fn with_app_files(
        name: &str,
        files: &[(&str, &str)],
        directories: &[&str],
        app_files: &[(&str, &str)],
    ) -> Self {
        let project = build_memory_agent_project(
            MemoryAgentProjectInput::default()
                .package_name("test-agent")
                .agent_files(files.iter().map(|(p, c)| (p.to_string(), c.to_string())))
                .agent_directories(directories.iter().map(|d| d.to_string()))
                .app_files(
                    app_files
                        .iter()
                        .map(|(p, c)| (p.to_string(), c.to_string())),
                ),
        );
        let framework = test_framework_registry(&project.grammar);
        Self {
            project,
            loader: MapAuthoredModuleLoader::new(),
            framework,
            catalog: BuiltInModelCatalog::new(),
            write_root: format!(
                "{}/compile-agent-scenario/{name}/.adam",
                env!("CARGO_TARGET_TMPDIR")
            ),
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

    fn compile(&self) -> Result<CompileAgentResult, CompileAgentFailure> {
        let _ = std::fs::remove_dir_all(&self.write_root);
        let env = CompileEnvironment {
            framework_registry: &self.framework,
            source_registries: vec![],
            model_catalog: &self.catalog,
            authored_loader: &self.loader,
            project_source: &self.project.source,
            grammar: &self.project.grammar,
        };
        compile_agent_in_workspace(
            &env,
            &self.project.app_root,
            CompilerArtifactLocations {
                published_root: path::join2(&self.project.app_root, ".adam"),
                write_root: self.write_root.clone(),
            },
        )
    }

    fn compiled(&self) -> CompileAgentResult {
        match self.compile() {
            Ok(result) => result,
            Err(error) => panic!("compile failed: {error}"),
        }
    }

    fn compile_error(&self) -> String {
        match self.compile() {
            Ok(_) => panic!("expected the compile to fail"),
            Err(error) => error.to_string(),
        }
    }
}

fn agent(model: &str) -> Export {
    Export::Agent(Arc::new(AgentDefinition::new(model)))
}

fn subagent(model: &str, description: &str) -> Export {
    let mut definition = AgentDefinition::new(model);
    definition.description = Some(description.into());
    Export::Agent(Arc::new(definition))
}

fn tool(description: &str) -> Export {
    Export::Tool(stub_tool(description))
}

fn sandbox(bootstrap: bool, on_session: bool, revalidation_key: Option<&'static str>) -> Export {
    Export::Sandbox(Arc::new(SandboxDefinition::Own(OwnSandboxDefinition {
        backend: None,
        description: None,
        on_session: on_session.then(|| {
            let hook: adam_definitions::sandbox::SandboxOnSessionFn =
                Arc::new(|_| Box::pin(async { Ok(()) }));
            hook
        }),
        bootstrap: bootstrap.then(|| {
            let hook: adam_definitions::sandbox::SandboxBootstrapFn =
                Arc::new(|_| Box::pin(async { Ok(()) }));
            hook
        }),
        revalidation_key: revalidation_key.map(|key| {
            Arc::new(move || Ok(key.to_string()))
                as adam_definitions::sandbox::SandboxRevalidationKeyFn
        }),
    })))
}

fn read(path: &str) -> String {
    std::fs::read_to_string(path).unwrap_or_else(|error| panic!("read {path}: {error}"))
}

/// Entries whose binding is application-owned (eve's `applicationOwnedEntries`).
fn application_owned(manifest: &Value, entries: &Value) -> Vec<Value> {
    entries
        .as_array()
        .unwrap()
        .iter()
        .filter(|entry| {
            let source_id = entry["sourceId"].as_str().unwrap();
            manifest["bindings"][source_id]["owner"]["kind"] == "application"
        })
        .cloned()
        .collect()
}

const INSTRUCTIONS: (&str, &str) = ("instructions.md", "You are a precise assistant.");

// -------------------------------------------------------------------------------------------
// compiler artifacts
// -------------------------------------------------------------------------------------------

#[test]
fn uses_the_framework_default_model_when_agent_ts_is_omitted() {
    let app = App::new(
        "default-model",
        &[("instructions.md", "You are a precise assistant.")],
        &[],
    );
    let result = app.compiled();
    let manifest = json(&result.manifest);
    assert_match_object(
        &manifest["config"],
        &json!({ "compaction": {}, "model": { "id": DEFAULT_AGENT_MODEL_ID }, "name": "test-agent" }),
    );
    assert!(manifest["config"]["model"]["contextWindowTokens"].is_number());
    let source = &manifest["config"]["source"];
    assert_eq!(source["sourceKind"], "module");
    assert_eq!(source["sourceId"], "eve:defaults:agent.ts");
    assert_eq!(source["logicalPath"], "agent.ts");
    assert_eq!(
        manifest["bindings"]["eve:defaults:agent.ts"]["owner"],
        json!({ "feature": "eve:defaults", "kind": "framework" })
    );
}

#[test]
fn writes_stable_discovery_artifacts_under_adam() {
    let app = App::new(
        "stable-artifacts",
        &[
            ("agent.mjs", ""),
            ("channels/support.mjs", ""),
            ("instructions.md", "You are a precise assistant."),
        ],
        &["drafts"],
    )
    .export("agent.mjs", agent("openai/gpt-5.4"))
    .export(
        "channels/support.mjs",
        Export::Channel(StubChannel::routes(vec![
            (ChannelRouteMethod::Post, "/support"),
            (ChannelRouteMethod::Get, "/support/events"),
        ])),
    );
    let result = app.compiled();
    let app_root = &app.project.app_root;

    // eve hand-builds this discovery manifest with `defineInstructions({ markdown })`; discovery
    // itself lowers `instructions.md` to the `{ content, role }` instructions definition.
    let discovery: Value =
        serde_json::from_str(&read(&result.paths.discovery_manifest_path)).unwrap();
    assert_match_object(
        &discovery,
        &json!({
            "agentId": "test-agent",
            "agentRoot": format!("{app_root}/agent"),
            "appRoot": app_root,
            "diagnosticsSummary": { "errors": 0, "warnings": 1 },
            "channels": [{ "logicalPath": "channels/support.mjs", "sourceId": "channels/support.mjs", "sourceKind": "module" }],
            "kind": "eve-agent-discovery-manifest",
            "instructions": [{ "definition": { "content": "You are a precise assistant.", "role": "system" }, "sourceKind": "markdown", "logicalPath": "instructions.md", "sourceId": "instructions.md" }],
        }),
    );

    let compiled: Value =
        serde_json::from_str(&read(&result.paths.compiled_manifest_path)).unwrap();
    assert_match_object(
        &compiled,
        &json!({
            "agentRoot": format!("{app_root}/agent"),
            "appRoot": app_root,
            "config": { "compaction": {}, "model": { "id": "openai/gpt-5.4" }, "name": "test-agent" },
            "diagnosticsSummary": { "errors": 0, "warnings": 1 },
            "kind": "eve-agent-compiled-manifest",
            "instructions": [{ "content": "You are a precise assistant.", "name": "instructions", "logicalPath": "instructions.md", "role": "system", "sourceId": "instructions.md", "sourceKind": "markdown" }],
        }),
    );
    let routes = compiled["channelRoutes"]["effective"].as_array().unwrap();
    for (method, url_path) in [("POST", "/support"), ("GET", "/support/events")] {
        assert!(
            common::contains_object(
                routes,
                &json!({ "kind": "channel", "logicalPath": "channels/support.mjs", "method": method, "name": "support", "sourceId": "channels/support.mjs", "sourceKind": "module", "urlPath": url_path }),
            ),
            "missing {method} {url_path} in {routes:#?}"
        );
    }

    let diagnostics: Value = serde_json::from_str(&read(&result.paths.diagnostics_path)).unwrap();
    assert_match_object(
        &diagnostics,
        &json!({
            "diagnostics": [{
                "code": "discover/unsupported-directory",
                "message": "Ignoring unsupported directory \"drafts/\" in the agent root.",
                "severity": "warning",
                "sources": [{ "nodeId": "__root__", "sourcePath": format!("{app_root}/agent/drafts") }],
            }],
            "kind": "eve-compiler-diagnostics",
            "summary": { "errors": 0, "warnings": 1 },
            "version": 2,
        }),
    );

    let metadata: Value = serde_json::from_str(&read(&result.paths.compile_metadata_path)).unwrap();
    assert_match_object(
        &metadata,
        &json!({
            "compile": { "moduleMap": { "path": ".adam/compile/module-map.json" } },
            "discovery": {
                "diagnostics": { "path": ".adam/discovery/diagnostics.json" },
                "manifest": { "path": ".adam/discovery/agent-discovery-manifest.json" },
                "summary": { "errors": 0, "warnings": 1 },
            },
            "generator": { "name": "adam" },
            "kind": COMPILE_METADATA_KIND,
            "status": "ready",
            "version": COMPILE_METADATA_VERSION,
        }),
    );
    for digest in [
        &metadata["compile"]["moduleMap"]["sha256"],
        &metadata["discovery"]["diagnostics"]["sha256"],
        &metadata["discovery"]["manifest"]["sha256"],
        &metadata["discovery"]["sourceGraphHash"],
    ] {
        assert!(
            digest.as_str().is_some_and(|d| !d.is_empty()),
            "{metadata:#}"
        );
    }

    let module_map = read(&result.paths.module_map_path);
    assert!(module_map.contains("__root__"), "{module_map}");
    assert!(
        module_map.contains("\"channels/support.mjs\""),
        "{module_map}"
    );
    assert!(!module_map.contains("\"agent.mjs\""), "{module_map}");
    assert!(!module_map.contains("subagents/"), "{module_map}");
}

#[test]
fn generates_a_recursive_module_map_for_module_backed_authored_sources() {
    let app = App::new(
        "module-map",
        &[
            ("agent.mjs", ""),
            ("instructions.md", "Root instructions prompt."),
            (
                "schedules/daily-digest.md",
                "---\ncron: \"0 8 * * *\"\n---\nSend a digest.",
            ),
            ("tools/get_weather.mjs", ""),
            ("subagents/reviewer/agent.mjs", ""),
            (
                "subagents/reviewer/instructions.md",
                "Reviewer instructions prompt.",
            ),
            ("subagents/reviewer/tools/review.mjs", ""),
        ],
        &[],
    )
    .export("agent.mjs", agent("openai/gpt-5.4"))
    .export("tools/get_weather.mjs", tool("Get the weather."))
    .export(
        "subagents/reviewer/agent.mjs",
        subagent("openai/gpt-5.4", "Review one draft."),
    )
    .export(
        "subagents/reviewer/tools/review.mjs",
        tool("Review content."),
    );
    let result = app.compiled();
    let module_map = read(&result.paths.module_map_path);
    assert!(module_map.contains("__root__"), "{module_map}");
    assert!(!module_map.contains("\"agent.mjs\""), "{module_map}");
    assert!(
        module_map.contains("\"tools/get_weather.mjs\""),
        "{module_map}"
    );
    assert!(
        module_map.contains("\"subagents/reviewer\""),
        "{module_map}"
    );
    assert!(module_map.contains("\"tools/review.mjs\""), "{module_map}");
}

#[test]
fn records_versioned_artifact_hashes_in_compile_metadata() {
    let app_root = "/tmp/weather-agent";
    let paths = resolve_compiler_artifact_paths(app_root);
    let metadata = |discovery_manifest_json: &str| {
        create_compile_metadata(CreateCompileMetadataInput {
            app_root,
            compiled_manifest_json: "{\"kind\":\"eve-compiled-agent-manifest\"}\n",
            diagnostics_artifact_json: "{\"kind\":\"eve-compiler-diagnostics\"}\n",
            diagnostics_summary: DiscoverDiagnosticsSummary {
                errors: 0,
                warnings: 1,
            },
            discovery_manifest_json,
            module_map_source: "{}\n",
            paths: &paths,
        })
    };
    let first =
        metadata("{\"kind\":\"eve-agent-discovery-manifest\",\"agentId\":\"weather-agent\"}\n");
    let second =
        metadata("{\"kind\":\"eve-agent-discovery-manifest\",\"agentId\":\"weather-agent-v2\"}\n");
    assert_eq!(first.kind, COMPILE_METADATA_KIND);
    assert_eq!(first.version, COMPILE_METADATA_VERSION);
    assert_eq!(
        first.compile.module_map.path,
        ".adam/compile/module-map.json"
    );
    assert_eq!(
        first.discovery.manifest.path,
        ".adam/discovery/agent-discovery-manifest.json"
    );
    assert_eq!(
        first.discovery.diagnostics.path,
        ".adam/discovery/diagnostics.json"
    );
    assert_ne!(
        first.discovery.manifest.sha256,
        second.discovery.manifest.sha256
    );
    assert_ne!(
        first.discovery.source_graph_hash,
        second.discovery.source_graph_hash
    );
}

// -------------------------------------------------------------------------------------------
// compileAgent
// -------------------------------------------------------------------------------------------

#[test]
fn compiles_nested_authored_tools_using_the_path_derived_tool_name() {
    let app = App::new(
        "nested-tools",
        &[
            ("agent.mjs", ""),
            INSTRUCTIONS,
            ("tools/ping.ts", ""),
            ("tools/billing/refund.ts", ""),
        ],
        &[],
    )
    .export("agent.mjs", agent("openai/gpt-5.4"))
    .export("tools/ping.ts", tool("Ping."))
    .export("tools/billing/refund.ts", tool("Refund a charge."));
    let manifest = json(&app.compiled().manifest);
    let tools = application_owned(&manifest, &manifest["tools"]);
    assert_match_object(
        &Value::Array(tools),
        &json!([
            { "description": "Refund a charge.", "logicalPath": "tools/billing/refund.ts", "name": "billing-refund", "sourceId": "tools/billing/refund.ts", "sourceKind": "module" },
            { "description": "Ping.", "logicalPath": "tools/ping.ts", "name": "ping", "sourceId": "tools/ping.ts", "sourceKind": "module" },
        ]),
    );
}

#[test]
fn compiles_authored_schedules_into_deterministic_manifest_entries_module_and_markdown_forms() {
    let app = App::new(
        "schedules",
        &[
            ("agent.mjs", ""),
            INSTRUCTIONS,
            ("schedules/daily-digest.mjs", ""),
            (
                "schedules/cleanup.md",
                "---\ncron: \"0 0 * * 0\"\n---\nClean up stale data.",
            ),
            ("schedules/heartbeat.mjs", ""),
        ],
        &[],
    )
    .export("agent.mjs", agent("openai/gpt-5.4"))
    .export(
        "schedules/daily-digest.mjs",
        Export::Schedule(Arc::new(ScheduleDefinition::run(
            "0 8 * * *",
            Arc::new(|_| Box::pin(async { Ok(()) })),
        ))),
    )
    .export(
        "schedules/heartbeat.mjs",
        Export::Schedule(Arc::new(ScheduleDefinition::markdown(
            "*/1 * * * *",
            "Heartbeat — no channel.",
        ))),
    );
    let manifest = json(&app.compiled().manifest);
    assert_match_object(
        &manifest["schedules"],
        &json!([
            { "cron": "0 0 * * 0", "hasRun": false, "name": "cleanup", "logicalPath": "schedules/cleanup.md", "markdown": "Clean up stale data.", "sourceId": "schedules/cleanup.md", "sourceKind": "markdown" },
            { "cron": "0 8 * * *", "hasRun": true, "name": "daily-digest", "logicalPath": "schedules/daily-digest.mjs", "sourceId": "schedules/daily-digest.mjs", "sourceKind": "module" },
            { "cron": "*/1 * * * *", "hasRun": false, "name": "heartbeat", "logicalPath": "schedules/heartbeat.mjs", "markdown": "Heartbeat — no channel.", "sourceId": "schedules/heartbeat.mjs", "sourceKind": "module" },
        ]),
    );
}

fn researcher_app(name: &str, files: &[(&str, &str)]) -> App {
    let mut all = vec![
        ("agent.mjs", ""),
        INSTRUCTIONS,
        (
            "subagents/researcher/instructions.md",
            "Research tasks deeply.",
        ),
        ("subagents/researcher/agent.mjs", ""),
    ];
    all.extend_from_slice(files);
    App::new(name, &all, &[])
        .export("agent.mjs", agent("openai/gpt-5.4"))
        .export(
            "subagents/researcher/agent.mjs",
            subagent("openai/gpt-5.4", "Investigate one task in depth."),
        )
}

#[test]
fn uses_the_authored_local_subagent_id_as_the_canonical_compiled_runtime_id() {
    let manifest = json(&researcher_app("subagent-id", &[]).compiled().manifest);
    let subagents = manifest["subagents"].as_array().unwrap();
    assert_eq!(subagents.len(), 1);
    assert_eq!(subagents[0]["sourceId"], "subagents/researcher");
    assert!(
        subagents[0]
            .get("configResolver")
            .is_none_or(Value::is_null)
    );
    assert_eq!(subagents[0]["agent"]["config"]["name"], "researcher");
}

#[test]
fn compiles_a_local_subagent_without_task_update_in_its_tools() {
    let manifest = json(
        &researcher_app("subagent-execution-edge", &[])
            .compiled()
            .manifest,
    );
    let subagent = &manifest["subagents"][0];
    assert!(subagent.get("execution").is_none_or(Value::is_null));
    assert!(subagent.get("configResolver").is_none_or(Value::is_null));
    let tool_names: Vec<&str> = subagent["agent"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert!(tool_names.contains(&"task_cancel"), "{tool_names:?}");
    assert!(!tool_names.contains(&"task_update"), "{tool_names:?}");
}

fn sandbox_app(name: &str, export: Export) -> App {
    App::new(
        name,
        &[("agent.mjs", ""), INSTRUCTIONS, ("sandbox/sandbox.mjs", "")],
        &[],
    )
    .export("agent.mjs", agent("openai/gpt-5.4"))
    .export("sandbox/sandbox.mjs", export)
}

#[test]
fn stores_resolved_sandbox_bootstrap_revalidation_keys_in_compiled_artifacts() {
    let app = sandbox_app(
        "sandbox-revalidation-key",
        sandbox(true, false, Some("bootstrap-revalidation-key-v1")),
    );
    let manifest = json(&app.compiled().manifest);
    let sandbox = &manifest["sandbox"];
    assert_match_object(
        sandbox,
        &json!({ "logicalPath": "sandbox/sandbox.mjs", "revalidationKey": "bootstrap-revalidation-key-v1", "sourceId": "sandbox/sandbox.mjs", "sourceKind": "module" }),
    );
    assert!(sandbox["sourceHash"].is_string(), "{sandbox:#}");
    assert!(sandbox.get("description").is_none_or(Value::is_null));
    assert!(sandbox.get("exportName").is_none_or(Value::is_null));
}

#[test]
fn compiles_sandbox_bootstrap_without_a_revalidation_key() {
    let app = sandbox_app("sandbox-without-key", sandbox(true, false, None));
    let manifest = json(&app.compiled().manifest);
    let sandbox = &manifest["sandbox"];
    assert_match_object(
        sandbox,
        &json!({ "logicalPath": "sandbox/sandbox.mjs", "sourceId": "sandbox/sandbox.mjs", "sourceKind": "module" }),
    );
    assert!(sandbox["sourceHash"].is_string(), "{sandbox:#}");
    assert!(sandbox.get("revalidationKey").is_none_or(Value::is_null));
}

#[test]
fn rejects_sandbox_bootstrap_revalidation_keys_that_resolve_to_empty_or_non_string_values() {
    let app = sandbox_app("sandbox-empty-key", sandbox(true, false, Some("")));
    let error = app.compile_error();
    assert!(error.contains("must return a non-empty string"), "{error}");
}

#[test]
fn compiles_authored_subagent_sandboxes_into_child_runtime_nodes() {
    let app = researcher_app(
        "subagent-sandbox",
        &[("subagents/researcher/sandbox/sandbox.mjs", "")],
    )
    .export(
        "subagents/researcher/sandbox/sandbox.mjs",
        sandbox(false, true, None),
    );
    let result = app.compiled();
    let manifest = json(&result.manifest);
    assert_match_object(
        &manifest["subagents"][0],
        &json!({
            "agent": { "sandbox": { "logicalPath": "sandbox/sandbox.mjs", "sourceId": "sandbox/sandbox.mjs", "sourceKind": "module" } },
            "nodeId": "subagents/researcher",
            "sourceId": "subagents/researcher",
        }),
    );
    let module_map = read(&result.paths.module_map_path);
    assert!(
        module_map.contains("\"subagents/researcher\""),
        "{module_map}"
    );
    assert!(
        module_map.contains("\"sandbox/sandbox.mjs\""),
        "{module_map}"
    );
    assert!(!module_map.contains("\"agent.mjs\""), "{module_map}");
}

#[test]
fn fails_fast_on_discovery_errors_after_writing_inspectable_artifacts() {
    // No instructions authored: discovery fails with the required-instructions diagnostic.
    let app = App::new("fast-fail", &[("agent.mjs", "")], &[])
        .export("agent.mjs", agent("openai/gpt-5.4"));
    let error = match app.compile() {
        Err(CompileAgentFailure::Diagnostics(error)) => error,
        Err(other) => panic!("expected a CompileAgentError, got {other}"),
        Ok(_) => panic!("expected a CompileAgentError"),
    };
    for artifact in [
        &error.paths.compiled_manifest_path,
        &error.paths.discovery_manifest_path,
        &error.paths.compile_metadata_path,
    ] {
        read(artifact);
    }
    let diagnostics: Value = serde_json::from_str(&read(&error.paths.diagnostics_path)).unwrap();
    let metadata: Value = serde_json::from_str(&read(&error.paths.compile_metadata_path)).unwrap();
    assert!(
        error
            .message
            .contains("Discovery failed with 1 error(s) and 0 warning(s)."),
        "{}",
        error.message
    );
    assert_eq!(
        diagnostics["summary"],
        json!({ "errors": 1, "warnings": 0 })
    );
    assert_eq!(metadata["status"], "failed");
}

fn remote(description: &str, url: adam_definitions::subagent::RemoteAgentUrl) -> Export {
    Export::Subagent(adam_definitions::subagent::SubagentExport::Remote(
        Arc::new(adam_definitions::subagent::RemoteAgentDefinition {
            remote_protocol: adam_definitions::subagent::RemoteAgentProtocol::NativeUnversioned,
            auth: None,
            description: description.into(),
            forward_principal: None,
            headers: None,
            output_schema: None,
            path: "/eve/v1/session".into(),
            tool: None,
            url,
            workspace_name: None,
        }),
    ))
}

#[test]
fn compiles_remote_subagents_into_the_owning_node_manifest() {
    let app = researcher_app(
        "remote-subagents",
        &[
            ("subagents/weather.ts", ""),
            ("subagents/researcher/subagents/qux.ts", ""),
        ],
    )
    .export(
        "subagents/weather.ts",
        remote(
            "Answer weather questions remotely.",
            adam_definitions::subagent::RemoteAgentUrl::Resolver(Arc::new(|| {
                Box::pin(async { Ok("https://weather.example.com".to_string()) })
            })),
        ),
    )
    .export(
        "subagents/researcher/subagents/qux.ts",
        remote(
            "Answer niche follow-up questions remotely.",
            "https://qux.example.com".into(),
        ),
    );
    let result = app.compiled();
    let manifest = json(&result.manifest);
    assert_match_object(
        &manifest["remoteAgents"],
        &json!([{ "description": "Answer weather questions remotely.", "logicalPath": "subagents/weather.ts", "name": "weather", "nodeId": "subagents/weather.ts", "path": "/eve/v1/session", "sourceId": "subagents/weather.ts" }]),
    );
    // A resolver `url` is resolved at runtime, so nothing is baked here.
    assert!(
        manifest["remoteAgents"][0]
            .get("url")
            .is_none_or(Value::is_null)
    );
    let subagents = manifest["subagents"].as_array().unwrap();
    assert_eq!(subagents.len(), 1);
    assert_eq!(subagents[0]["name"], "researcher");
    assert_match_object(
        &subagents[0]["agent"]["remoteAgents"],
        &json!([{ "description": "Answer niche follow-up questions remotely.", "logicalPath": "subagents/qux.ts", "name": "qux", "nodeId": "subagents/researcher::subagents/qux.ts", "path": "/eve/v1/session", "sourceId": "subagents/qux.ts", "url": "https://qux.example.com" }]),
    );
    let module_map = read(&result.paths.module_map_path);
    assert!(module_map.contains("subagents/weather.ts"), "{module_map}");
    assert!(module_map.contains("subagents/qux.ts"), "{module_map}");
}

/// eve's `TOOL_OVERRIDES_DESCRIPTOR` scenario app: wraps `bash`, replaces `todo`, and disables
/// `agent`, `web_fetch` and `web_search`.
#[test]
fn compiles_a_fixture_that_wraps_disables_and_replaces_framework_tools() {
    let app = App::new(
        "tool-overrides",
        &[
            ("agent.ts", ""),
            INSTRUCTIONS,
            ("tools/agent.ts", ""),
            ("tools/bash.ts", ""),
            ("tools/todo.ts", ""),
            ("tools/web_fetch.ts", ""),
            ("tools/web_search.ts", ""),
        ],
        &[],
    )
    .export("agent.ts", agent("openai/gpt-5.4"))
    .export("tools/agent.ts", Export::DisabledTool)
    .export("tools/web_fetch.ts", Export::DisabledTool)
    .export("tools/web_search.ts", Export::DisabledTool)
    .export(
        "tools/bash.ts",
        tool("Run a vetted shell command in the project sandbox."),
    )
    .export(
        "tools/todo.ts",
        tool("Append a note or read the running list of notes."),
    );
    let result = app.compiled();
    let manifest = json(&result.manifest);
    let mut disabled: Vec<String> = manifest["sourceComposition"]["entries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|entry| entry["kind"] == "disabled")
        .map(|entry| entry["source"]["logicalPath"].as_str().unwrap().to_string())
        .collect();
    disabled.sort();
    assert_eq!(
        disabled,
        vec![
            "tools/agent.ts",
            "tools/web_fetch.ts",
            "tools/web_search.ts"
        ]
    );
    let mut tools = application_owned(&manifest, &manifest["tools"]);
    tools.sort_by_key(|tool| tool["name"].as_str().unwrap().to_string());
    assert_match_object(
        &Value::Array(tools),
        &json!([
            { "description": "Run a vetted shell command in the project sandbox.", "logicalPath": "tools/bash.ts", "name": "bash", "sourceId": "tools/bash.ts", "sourceKind": "module" },
            { "description": "Append a note or read the running list of notes.", "logicalPath": "tools/todo.ts", "name": "todo", "sourceId": "tools/todo.ts", "sourceKind": "module" },
        ]),
    );
    assert!(result.diagnostics.is_empty(), "{:?}", result.diagnostics);
}

#[test]
fn materializes_typescript_authored_skill_package_files_as_workspace_resources() {
    use adam_definitions::skill::{SkillDefinition, SkillFileContent};
    let files = [
        (
            "references/checklist.md".to_string(),
            SkillFileContent::Text("# Checklist\n\n- Find primary sources.\n".into()),
        ),
        (
            "assets/query-template.bin".to_string(),
            SkillFileContent::Bytes(vec![0, 1, 255]),
        ),
    ]
    .into_iter()
    .collect();
    let app = App::new(
        "skill-package-files",
        &[("agent.mjs", ""), INSTRUCTIONS, ("skills/research.mjs", "")],
        &[],
    )
    .export("agent.mjs", agent("openai/gpt-5.4"))
    .export(
        "skills/research.mjs",
        Export::Skill(Arc::new(SkillDefinition {
            description: "Research unfamiliar topics.".into(),
            license: None,
            markdown: "Gather evidence first.".into(),
            metadata: None,
            files: Some(files),
        })),
    );
    let result = app.compiled();
    let skill_root = format!(
        "{}/workspace-resources/__root__/skills/research",
        result.paths.compile_directory_path
    );
    assert_eq!(
        read(&format!("{skill_root}/SKILL.md")),
        "Gather evidence first."
    );
    assert_eq!(
        read(&format!("{skill_root}/references/checklist.md")),
        "# Checklist\n\n- Find primary sources.\n"
    );
    assert_eq!(
        std::fs::read(format!("{skill_root}/assets/query-template.bin")).unwrap(),
        vec![0, 1, 255]
    );
    let manifest = json(&result.manifest);
    assert_match_object(
        &Value::Array(application_owned(&manifest, &manifest["skills"])),
        &json!([{ "description": "Research unfamiliar topics.", "logicalPath": "skills/research.mjs", "markdown": "Gather evidence first.", "name": "research", "sourceId": "skills/research.mjs", "sourceKind": "module" }]),
    );
    let compiled = read(&result.paths.compiled_manifest_path);
    assert!(!compiled.contains("Find primary sources"));
    assert!(!compiled.contains("query-template.bin"));
    assert!(!read(&result.paths.module_map_path).contains("Find primary sources"));
}

#[test]
fn composes_a_mounted_extensions_tools_into_the_consuming_agent() {
    let app = App::with_app_files(
        "mounted-extension",
        &[
            ("agent.mjs", ""),
            ("instructions.md", "You are a precise assistant.\n"),
            (
                "extensions/crm.ts",
                "export { default } from \"@acme/crm\";\n",
            ),
        ],
        &[],
        &[
            (
                "node_modules/@acme/crm/package.json",
                r#"{"name":"@acme/crm","type":"module","eve":{"extension":{"source":"source","dist":"extension"}},"exports":{".":"./extension/index.mjs"}}"#,
            ),
            (
                "node_modules/@acme/crm/extension/_manifest.json",
                r#"{"kind":"eve-extension","formatVersion":1,"builtWithEve":"0.0.0-test","requires":{"extension":1,"tool":1,"instructions":1}}"#,
            ),
            ("node_modules/@acme/crm/extension/index.mjs", ""),
            (
                "node_modules/@acme/crm/extension/instructions/policy.md",
                "Prefer the CRM over guessing.",
            ),
            ("node_modules/@acme/crm/extension/tools/crm_search.mjs", ""),
        ],
    )
    .export("agent.mjs", agent("openai/gpt-5.4"))
    .app_export(
        "node_modules/@acme/crm/extension/tools/crm_search.mjs",
        tool("Search the CRM."),
    );
    let result = app.compiled();
    let manifest = json(&result.manifest);
    let composed = manifest["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == "crm__crm_search")
        .unwrap_or_else(|| panic!("no composed tool in {:#}", manifest["tools"]))
        .clone();
    assert_eq!(composed["sourceId"], "ext:crm:tools/crm_search.mjs");
    assert_eq!(composed["description"], "Search the CRM.");
    let instructions = serde_json::to_string(&manifest["instructions"]).unwrap();
    assert!(
        instructions.contains("Prefer the CRM over guessing."),
        "{instructions}"
    );
    let module_map = read(&result.paths.module_map_path);
    assert!(
        module_map.contains("@acme/crm/extension/tools/crm_search.mjs"),
        "{module_map}"
    );
    assert!(
        module_map.contains("\"ext:crm:tools/crm_search.mjs\""),
        "{module_map}"
    );
}

// -------------------------------------------------------------------------------------------
// mounted extension via directory form, with a co-located override
// -------------------------------------------------------------------------------------------

/// Port of eve's `test/scenarios/mounted-extension-directory-override.scenario.test.ts`
/// ("mounted extension via directory form with override").
///
/// eve's directory mount form (`extensions/<ns>/extension.ts` plus co-located
/// `extensions/<ns>/tools/*.ts` overrides) maps onto adam's own directory-mount discovery
/// (`adam_discover::discover_agent::collect_extension_mounts`'s `overrides_root`), which project
/// (`adam_compiler::project_sources::project_agent_sources`) into the same source-composition
/// algebra as any other override layer (`AgentSourceLayer::ExtensionOverride` outranks
/// `ExtensionPackage`), the same algebra `compiles_a_fixture_that_wraps_disables_and_replaces_framework_tools`
/// already exercises for framework tools.
///
/// Adapted (dropped from this port): the config-binding half of eve's first case (asserting
/// `crm__crm_echo`'s `apiKey` reads back the value bound at the mount) is not re-tested here —
/// `adam-runtime/src/extension_config.rs` already covers config binding on its own, and this test
/// focuses on the directory-mount override composition eve's title actually names.
#[test]
fn binds_a_directory_mounted_extension_and_lets_a_co_located_override_shadow_or_disable_a_tool() {
    let app = App::with_app_files(
        "mounted-extension-directory-override",
        &[
            ("agent.ts", ""),
            INSTRUCTIONS,
            ("extensions/crm/extension.ts", "export { default } from \"@acme/crm\";\n"),
            ("extensions/crm/tools/crm_status.ts", ""),
            ("extensions/crm/tools/crm_legacy.ts", ""),
            ("extensions/crm/tools/crm_pulse.ts", ""),
        ],
        &[],
        &[
            (
                "node_modules/@acme/crm/package.json",
                r#"{"name":"@acme/crm","type":"module","eve":{"extension":{"source":"source","dist":"extension"}},"exports":{".":"./extension/extension.ts"}}"#,
            ),
            (
                "node_modules/@acme/crm/extension/_manifest.json",
                r#"{"kind":"eve-extension","formatVersion":1,"builtWithEve":"0.0.0-test","requires":{"extension":1,"tool":1,"dynamicTool":1}}"#,
            ),
            ("node_modules/@acme/crm/extension/extension.ts", ""),
            ("node_modules/@acme/crm/extension/tools/crm_echo.ts", ""),
            ("node_modules/@acme/crm/extension/tools/crm_status.ts", ""),
            ("node_modules/@acme/crm/extension/tools/crm_legacy.ts", ""),
            ("node_modules/@acme/crm/extension/tools/crm_pulse.ts", ""),
        ],
    )
    .export("agent.ts", agent("openai/gpt-5.4"))
    // Co-located overrides: shadow crm_status, disable crm_legacy and the dynamic crm_pulse.
    .export(
        "extensions/crm/tools/crm_status.ts",
        tool("Report the consumer status."),
    )
    .export("extensions/crm/tools/crm_legacy.ts", Export::DisabledTool)
    .export("extensions/crm/tools/crm_pulse.ts", Export::DisabledTool)
    // The extension's own contributions.
    .app_export(
        "node_modules/@acme/crm/extension/tools/crm_echo.ts",
        tool("Echo the configured API key."),
    )
    .app_export(
        "node_modules/@acme/crm/extension/tools/crm_status.ts",
        tool("Report the extension status."),
    )
    .app_export(
        "node_modules/@acme/crm/extension/tools/crm_legacy.ts",
        tool("A legacy tool the consumer opts out of."),
    )
    .app_export(
        "node_modules/@acme/crm/extension/tools/crm_pulse.ts",
        Export::DynamicTools(Arc::new(stub_dynamic())),
    );
    let result = app.compiled();
    assert!(result.diagnostics.is_empty(), "{:?}", result.diagnostics);
    let manifest = json(&result.manifest);

    let echo = manifest["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == "crm__crm_echo")
        .unwrap_or_else(|| panic!("no crm__crm_echo tool in {:#}", manifest["tools"]));
    assert_eq!(echo["sourceId"], "ext:crm:tools/crm_echo.ts");
    assert_eq!(echo["description"], "Echo the configured API key.");

    let status = manifest["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == "crm__crm_status")
        .unwrap_or_else(|| panic!("no crm__crm_status tool in {:#}", manifest["tools"]));
    // The co-located override wins: application-owned, from the override layer, not the
    // extension's own "extension status" tool.
    assert_eq!(status["sourceId"], "ext-override:crm:tools/crm_status.ts");
    assert_eq!(status["description"], "Report the consumer status.");
    assert_eq!(
        manifest["bindings"][status["sourceId"].as_str().unwrap()]["owner"]["kind"],
        "application"
    );

    assert!(
        !manifest["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["name"] == "crm__crm_legacy"),
        "crm__crm_legacy should have been disabled by the co-located override: {:#}",
        manifest["tools"]
    );
    assert!(
        !manifest["dynamicTools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|dynamic| dynamic["slug"] == "crm__crm_pulse"),
        "crm__crm_pulse should have been disabled by the co-located override: {:#}",
        manifest["dynamicTools"]
    );
}

/// Port of eve's `test/scenarios/mounted-extension-directory-override.scenario.test.ts`:
/// "replaces extension local and remote subagents with remote overrides".
///
/// eve overrides one *local* extension subagent (`weather`) and one *remote* extension subagent
/// (`alerts`), both with remote overrides, to show the override layer wins regardless of the
/// extension's own subagent kind. adam's flat single-file subagent discovery
/// (`adam_discover::discover_subagent::discover_single_file_subagent`) does not care whether the
/// module ends up exporting a local [`Export::Agent`] or a [`Export::RemoteAgent`], so this port
/// keeps eve's shape exactly: `weather` is the extension's own local subagent, `alerts` its own
/// remote one, and both are shadowed by a co-located remote override.
#[test]
fn a_co_located_override_replaces_an_extensions_local_and_remote_subagents() {
    let app = App::with_app_files(
        "mounted-extension-subagent-override",
        &[
            ("agent.ts", ""),
            INSTRUCTIONS,
            ("extensions/crm/extension.ts", "export { default } from \"@acme/crm\";\n"),
            ("extensions/crm/subagents/weather.ts", ""),
            ("extensions/crm/subagents/alerts.ts", ""),
        ],
        &[],
        &[
            (
                "node_modules/@acme/crm/package.json",
                r#"{"name":"@acme/crm","type":"module","eve":{"extension":{"source":"source","dist":"extension"}},"exports":{".":"./extension/extension.ts"}}"#,
            ),
            (
                "node_modules/@acme/crm/extension/_manifest.json",
                r#"{"kind":"eve-extension","formatVersion":1,"builtWithEve":"0.0.0-test","requires":{"extension":1,"subagent":6}}"#,
            ),
            ("node_modules/@acme/crm/extension/extension.ts", ""),
            ("node_modules/@acme/crm/extension/subagents/weather.ts", ""),
            ("node_modules/@acme/crm/extension/subagents/alerts.ts", ""),
        ],
    )
    .export("agent.ts", agent("openai/gpt-5.4"))
    .export(
        "extensions/crm/subagents/weather.ts",
        remote(
            "Use the consumer weather agent.",
            "https://consumer-weather.example.com".into(),
        ),
    )
    .export(
        "extensions/crm/subagents/alerts.ts",
        remote(
            "Use the consumer alerts agent.",
            "https://consumer-alerts.example.com".into(),
        ),
    )
    .app_export(
        "node_modules/@acme/crm/extension/subagents/weather.ts",
        subagent("openai/gpt-5.4", "Use the extension local weather agent."),
    )
    .app_export(
        "node_modules/@acme/crm/extension/subagents/alerts.ts",
        remote(
            "Use the extension alerts agent.",
            "https://extension-alerts.example.com".into(),
        ),
    );
    let result = app.compiled();
    assert!(result.diagnostics.is_empty(), "{:?}", result.diagnostics);
    let manifest = json(&result.manifest);

    assert_eq!(manifest["subagents"].as_array().unwrap().len(), 0);
    let mut remote_agents: Vec<Value> = manifest["remoteAgents"].as_array().unwrap().clone();
    remote_agents.sort_by_key(|entry| entry["name"].as_str().unwrap().to_string());
    assert_match_object(
        &Value::Array(remote_agents),
        &json!([
            { "name": "crm__alerts", "url": "https://consumer-alerts.example.com" },
            { "name": "crm__weather", "url": "https://consumer-weather.example.com" },
        ]),
    );
    for entry in manifest["remoteAgents"].as_array().unwrap() {
        assert_eq!(entry["owner"]["kind"], "application", "{entry:#}");
    }
}

// -------------------------------------------------------------------------------------------
// sandbox compilation (`compiler/normalize-sandbox.scenario.test.ts`)
// -------------------------------------------------------------------------------------------

/// A `defineParentSandbox()` export (eve's `SandboxDefinition::Parent`). The selector function is
/// never invoked at compile time, so it only needs to type-check.
fn parent_sandbox() -> Export {
    let parent: adam_definitions::sandbox::SandboxParentFn =
        Arc::new(|_context| Box::pin(async { unreachable!("not invoked at compile time") }));
    Export::Sandbox(Arc::new(SandboxDefinition::Parent(parent)))
}

/// eve's "compiles managed child resources for runtime rejection": a local subagent whose sandbox
/// inherits the parent and seeds a `workspace/` resource directory. Unlike the rest of this file,
/// this goes through a real disk-backed [`adam_discover::project_source::DiskProjectSource`]
/// rather than the in-memory [`App`] harness, because [`materialize_workspace_resources`] copies
/// the sandbox's `workspace/` directory with real filesystem calls
/// (`workspace_resources.rs::copy_directory_contents`), which an in-memory project source cannot
/// back.
///
/// [`materialize_workspace_resources`]: adam_compiler::workspace_resources::materialize_workspace_resources
#[test]
fn compiles_managed_child_resources_for_runtime_rejection() {
    use adam_discover::module_grammar::ModuleGrammar;
    use adam_discover::project_source::DiskProjectSource;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let files = [
        (
            "package.json",
            r#"{ "name": "inherited-sandbox-child-resources" }"#,
        ),
        ("agent/agent.ts", ""),
        ("agent/instructions.md", "You are a precise assistant.\n"),
        ("agent/subagents/foo/agent.ts", ""),
        ("agent/subagents/foo/instructions.md", "Investigate foo.\n"),
        ("agent/subagents/foo/sandbox/sandbox.ts", ""),
        (
            "agent/subagents/foo/sandbox/workspace/bar.txt",
            "child seed\n",
        ),
    ];
    for (relative_path, content) in files {
        let path = root.join(relative_path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    }

    let grammar = ModuleGrammar::eve();
    let framework = test_framework_registry(&grammar);
    let catalog = BuiltInModelCatalog::new();
    let app_root = root.to_str().unwrap().to_string();
    let agent_root = path::join2(&app_root, "agent");
    let mut loader = MapAuthoredModuleLoader::new();
    loader.insert(
        path::join2(&agent_root, "agent.ts"),
        ModuleNamespace::default_export(agent("openai/gpt-5.4")),
    );
    loader.insert(
        path::join2(&agent_root, "subagents/foo/agent.ts"),
        ModuleNamespace::default_export(subagent("openai/gpt-5.4", "foo")),
    );
    loader.insert(
        path::join2(&agent_root, "subagents/foo/sandbox/sandbox.ts"),
        ModuleNamespace::default_export(parent_sandbox()),
    );

    let env = CompileEnvironment {
        framework_registry: &framework,
        source_registries: vec![],
        model_catalog: &catalog,
        authored_loader: &loader,
        project_source: &DiskProjectSource,
        grammar: &grammar,
    };
    let write_root = format!(
        "{}/compile-agent-scenario/inherited-sandbox-child-resources/.adam",
        env!("CARGO_TARGET_TMPDIR")
    );
    let _ = std::fs::remove_dir_all(&write_root);
    let result = compile_agent_in_workspace(
        &env,
        &app_root,
        CompilerArtifactLocations {
            published_root: path::join2(&app_root, ".adam"),
            write_root,
        },
    )
    .unwrap_or_else(|error| panic!("compile failed: {error}"));

    let manifest = json(&result.manifest);
    let child = &manifest["subagents"][0]["agent"];
    assert_eq!(child["sandbox"]["inheritsParent"], true, "{child:#}");
    assert_eq!(
        child["workspaceResourceRoot"]["rootEntries"],
        json!(["bar.txt"]),
        "{child:#}"
    );
}

// -------------------------------------------------------------------------------------------
// authored module lifecycle (`compiler/module-lifecycle.scenario.test.ts`)
// -------------------------------------------------------------------------------------------

/// A static local subagent whose `model` field is itself resolved dynamically (eve's
/// `dynamic-model` fixture: a whole subagent that is not dynamic, only its model is).
fn dynamic_model_agent(description: &str, model: &str) -> Export {
    let model = model.to_string();
    let evaluate: DynamicResolver<ModelSelection> = Arc::new(move |_ctx| {
        let model = model.clone();
        Box::pin(async move { Ok(ModelSelection::from(StaticModel::from(model))) })
    });
    let mut definition = AgentDefinition::new(DynamicDefinition::new(evaluate));
    definition.description = Some(description.into());
    Export::Agent(Arc::new(definition))
}

/// A static local subagent authored with a direct AI SDK-style model instance (eve's
/// `direct-model` fixture) rather than a gateway model id string.
fn direct_model_agent(description: &str, provider: &str, model_id: &str) -> Export {
    let instance = ModelInstance {
        provider: provider.into(),
        model_id: model_id.into(),
        base_url: None,
        api_key_env: None,
        api: None,
        provider_options: None,
    };
    let mut definition = AgentDefinition::new(instance);
    definition.description = Some(description.into());
    definition.model_context_window_tokens = Some(8192);
    Export::Agent(Arc::new(definition))
}

/// A whole subagent resolved dynamically (eve's `dynamic` fixture: `kind: "eve:dynamic"` at the
/// subagent's own export, not just its model).
fn dynamic_subagent(description: &str, model: &str) -> Export {
    let description = description.to_string();
    let model = model.to_string();
    let evaluate: DynamicResolver<DynamicSubagentResult> = Arc::new(move |_ctx| {
        let mut definition = AgentDefinition::new(model.clone());
        definition.description = Some(description.clone());
        Box::pin(async move { Ok(DynamicSubagentResult::Local(definition)) })
    });
    let definition = DynamicDefinition::new(evaluate);
    Export::Subagent(SubagentExport::Dynamic {
        definition: Arc::new(definition),
        build: None,
    })
}

/// eve's "classifies static, dynamic, direct-model, and remote subagent configs": every subagent
/// config kind resolves to the right `CompiledModuleUsage` (`compile`/`runtimeEntry`), exercised
/// end to end through the full manifest rather than `module_lifecycle.rs`'s unit tests.
#[test]
fn classifies_static_dynamic_direct_model_and_remote_subagent_configs() {
    let app = App::new(
        "module-lifecycle-subagents",
        &[
            ("agent.mjs", ""),
            INSTRUCTIONS,
            ("subagents/static/agent.mjs", ""),
            ("subagents/static/instructions.md", "Always available.\n"),
            ("subagents/dynamic/agent.mjs", ""),
            (
                "subagents/dynamic/instructions.md",
                "Dynamically available.\n",
            ),
            ("subagents/dynamic-model/agent.mjs", ""),
            (
                "subagents/dynamic-model/instructions.md",
                "Chooses a model at runtime.\n",
            ),
            ("subagents/direct-model/agent.mjs", ""),
            (
                "subagents/direct-model/instructions.md",
                "Uses a direct provider model.\n",
            ),
            ("subagents/remote.mjs", ""),
        ],
        &[],
    )
    .export("agent.mjs", agent("openai/gpt-5.4"))
    .export(
        "subagents/static/agent.mjs",
        subagent("openai/gpt-5.4", "Always available."),
    )
    .export(
        "subagents/dynamic/agent.mjs",
        dynamic_subagent("Dynamically available.", "openai/gpt-5.4"),
    )
    .export(
        "subagents/dynamic-model/agent.mjs",
        dynamic_model_agent("Chooses a model at runtime.", "openai/gpt-5.4"),
    )
    .export(
        "subagents/direct-model/agent.mjs",
        direct_model_agent(
            "Uses a direct provider model.",
            "test-provider",
            "direct-model",
        ),
    )
    .export(
        "subagents/remote.mjs",
        remote(
            "Calls a remote deployment.",
            "https://remote.example.com".into(),
        ),
    );

    let manifest = json(&app.compiled().manifest);

    let root_source_id = manifest["config"]["source"]["sourceId"].as_str().unwrap();
    assert_eq!(
        manifest["bindings"][root_source_id]["usage"],
        json!({ "compile": true, "runtimeEntry": false }),
        "{manifest:#}"
    );

    let subagents = manifest["subagents"].as_array().unwrap();
    let find = |name: &str| {
        subagents
            .iter()
            .find(|node| node["name"] == name)
            .unwrap_or_else(|| panic!("no subagent named {name} in {subagents:#?}"))
    };

    let static_node = find("static");
    assert!(static_node.get("configResolver").is_none_or(Value::is_null));
    let static_source_id = static_node["agent"]["config"]["source"]["sourceId"]
        .as_str()
        .unwrap();
    assert_eq!(
        static_node["agent"]["bindings"][static_source_id]["usage"],
        json!({ "compile": true, "runtimeEntry": false }),
    );

    let dynamic_node = find("dynamic");
    assert!(dynamic_node.get("configResolver").is_some());
    let dynamic_resolver_source_id = dynamic_node["configResolver"]["sourceId"].as_str().unwrap();
    assert_eq!(
        dynamic_node["agent"]["bindings"][dynamic_resolver_source_id]["usage"],
        json!({ "compile": true, "runtimeEntry": true }),
    );

    for name in ["dynamic-model", "direct-model"] {
        let node = find(name);
        let source_id = node["agent"]["config"]["source"]["sourceId"]
            .as_str()
            .unwrap();
        assert_eq!(
            node["agent"]["bindings"][source_id]["usage"],
            json!({ "compile": true, "runtimeEntry": true }),
            "{name}"
        );
    }

    let remote_agents = manifest["remoteAgents"].as_array().unwrap();
    let remote = remote_agents
        .iter()
        .find(|node| node["name"] == "remote")
        .unwrap();
    assert_eq!(
        remote["binding"]["usage"],
        json!({ "compile": true, "runtimeEntry": true }),
    );
}

#[test]
fn compiles_current_remote_protocol_without_changing_absent_native_schema() {
    let current = adam_definitions::subagent::define_remote_agent(
        adam_definitions::subagent::RemoteAgentInput {
            description: "Current remote child".into(),
            remote_protocol: adam_definitions::subagent::RemoteAgentProtocol::Current,
            url: Some("https://remote.example".into()),
            ..Default::default()
        },
    );
    let app = researcher_app("current-remote-protocol", &[("subagents/current.ts", "")])
        .export("subagents/current.ts", current.into());
    let manifest = json(&app.compiled().manifest);
    let current = &manifest["remoteAgents"][0];
    assert_eq!(current["remoteProtocol"], "current");
    let decoded: adam_compiler::manifest::CompiledRemoteAgentNode =
        serde_json::from_value(current.clone()).unwrap();
    assert_eq!(
        decoded.remote_protocol,
        adam_definitions::subagent::RemoteAgentProtocol::Current
    );
    let mut old_wire = current.clone();
    old_wire.as_object_mut().unwrap().remove("remoteProtocol");
    let legacy: adam_compiler::manifest::CompiledRemoteAgentNode =
        serde_json::from_value(old_wire.clone()).unwrap();
    assert_eq!(
        legacy.remote_protocol,
        adam_definitions::subagent::RemoteAgentProtocol::NativeUnversioned
    );
    assert_eq!(serde_json::to_value(legacy).unwrap(), old_wire);
}
