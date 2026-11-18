//! Transliteration of eve's `compiler/normalize-manifest.test.ts` (the discovery/compile half;
//! runtime graph resolution assertions live with `adam-runtime`).
//!
//! Eve-only (no adam equivalent): "freezes source metadata behind an immutable registry map" —
//! it asserts `Object.isFrozen(sourceRegistry)` and `"set" in sourceRegistry.sources === false`,
//! JS-runtime mutability reflection with no Rust analogue; `AgentSourceRegistry`'s fields carry
//! no public mutator methods at the type level, so there is nothing to freeze or unit-test.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_compiler::module_map::create_programmatic_compiled_module_map;
use adam_compiler::normalize_manifest_helpers::assert_root_only_config;
use adam_compiler::source_graph::*;
use adam_compiler::testing::{
    StubChannel, TestEnvironment, noop_execute, object_schema, stub_dynamic, stub_tool,
};
use adam_compiler::validate_artifact::validate_compiled_module_map;
use adam_definitions::Export;
use adam_definitions::agent::{
    AgentDefinition, AgentModel, BuildConfig, Experimental, ModelInstance, StaticModel,
    WorkflowConfig,
};
use adam_definitions::channel::{ChannelCors, ChannelCorsOptions, ChannelRouteMethod, CorsOrigin};
use adam_definitions::connection::{ConnectionDefinition, McpClientConnectionDefinition};
use adam_definitions::dynamic::DynamicEvent;
use adam_definitions::hook::{HookDefinition, HookEventKey};
use adam_definitions::instructions::InstructionsDefinition;
use adam_definitions::instrumentation::InstrumentationExport;
use adam_definitions::memory::{MemoryDefinition, MemoryProvider, MemoryScopeDefinition};
use adam_definitions::schedule::ScheduleDefinition;
use adam_definitions::skill::SkillDefinition;
use adam_definitions::tool::{
    ToolDefinition, ToolExecution, WebSearchProvider, WorkflowProgramOptions,
};
use adam_discover::manifest::{
    CreateAgentSourceManifestInput, CreateLocalSubagentSourceRefInput, ResolvedExtensionMount,
    create_agent_source_manifest, create_local_subagent_source_ref, create_module_source_ref,
};
use common::*;
use pretty_assertions::assert_eq;
use serde_json::json;

fn tool_names(manifest: &adam_compiler::CompiledAgentManifest) -> Vec<&str> {
    manifest
        .tools
        .iter()
        .map(|tool| tool.name.as_str())
        .collect()
}

fn config(definition: AgentDefinition) -> Export {
    Export::Agent(Arc::new(definition))
}

/// Minimal `InstrumentationExport` impl so tests can build `Export::Instrumentation` without
/// depending on `adam-instrumentation` (which owns the real `InstrumentationProviderDefinition`).
struct StubInstrumentationProvider(&'static str);

impl InstrumentationExport for StubInstrumentationProvider {
    fn name(&self) -> &str {
        self.0
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

#[test]
fn allows_subagents_to_configure_workflow_model_calls_per_step_and_keeps_world_root_only() {
    let mut definition = adam_compiler::manifest::CompiledAgentDefinition {
        has_approval: false,
        build: None,
        compaction: Default::default(),
        default_tools: None,
        description: None,
        experimental: Some(
            adam_compiler::manifest::CompiledAgentExperimentalDefinition {
                workflow: Some(adam_compiler::manifest::CompiledAgentWorkflowDefinition {
                    model_calls_per_step: Some(4),
                    retention: None,
                    world: None,
                }),
            },
        ),
        name: "child".into(),
        output_schema: None,
        reasoning: None,
        limits: None,
        source: create_module_source_ref("agent.ts"),
        tool: None,
        model: None,
        dynamic_model: None,
    };
    assert!(assert_root_only_config(&definition, false, "child").is_ok());
    definition
        .experimental
        .as_mut()
        .unwrap()
        .workflow
        .as_mut()
        .unwrap()
        .world = Some("@workflow/world-postgres".into());
    assert!(
        assert_root_only_config(&definition, false, "child")
            .unwrap_err()
            .message()
            .contains("Remove \"experimental.workflow.world\" from \"child\".")
    );
}

#[test]
fn selects_authored_config_and_ordinary_tools_through_one_programmatic_source() {
    let test = TestEnvironment::eve();
    let source_registry = registry(vec![
        module("agent.ts", agent("openai/gpt-5.4")),
        module("tools/weather.ts", Export::Tool(stub_tool("Gets weather."))),
    ]);
    let compiled = compile(&test, vec![&source_registry], &manifest()).unwrap();
    let weather = compiled
        .tools
        .iter()
        .find(|tool| tool.name == "weather")
        .unwrap();
    assert_eq!(compiled.config.source.logical_path, "agent.ts");
    assert_eq!(
        compiled.bindings[&compiled.config.source.source_id].owner,
        AgentSourceOwner::Application
    );
    assert!(weather.has_execute);
    assert_eq!(weather.logical_path, "tools/weather.ts");
    assert!(compiled.source_composition.entries.iter().any(|entry| matches!(
        entry,
        AgentSourceCompositionEntry::Shadowed { source, .. } if source.logical_path == "agent.ts" && matches!(source.owner, AgentSourceOwner::Framework { .. })
    )));
    let module_map = create_programmatic_compiled_module_map(
        &compiled,
        &[&test.framework, &source_registry],
        &test.loader,
    )
    .unwrap();
    validate_compiled_module_map(&compiled, &module_map).unwrap();
}

#[test]
fn omits_the_built_in_agent_tool_when_the_root_sets_tool_false() {
    let test = TestEnvironment::eve();
    let mut definition = AgentDefinition::new("openai/gpt-5.4");
    definition.tool = Some(false);
    let source_registry = registry(vec![module("agent.ts", config(definition))]);
    let compiled = compile(&test, vec![&source_registry], &manifest()).unwrap();
    assert_eq!(compiled.config.tool, Some(false));
    assert!(!tool_names(&compiled).contains(&"agent"));
}

#[test]
fn lets_an_authored_agent_tool_override_root_tool_false() {
    let test = TestEnvironment::eve();
    let mut definition = AgentDefinition::new("openai/gpt-5.4");
    definition.tool = Some(false);
    let source_registry = registry(vec![
        module("agent.ts", config(definition)),
        module(
            "tools/agent.ts",
            adam_compiler::testing::framework_slot_export("tools/agent").unwrap(),
        ),
    ]);
    let compiled = compile(&test, vec![&source_registry], &manifest()).unwrap();
    assert!(tool_names(&compiled).contains(&"agent"));
}

#[test]
fn omits_default_tools_while_preserving_authored_tools_and_same_slug_overrides() {
    let test = TestEnvironment::eve();
    let mut definition = AgentDefinition::new("openai/gpt-5.4");
    definition.default_tools = Some(false);
    let source_registry = registry(vec![
        module("agent.ts", config(definition)),
        module(
            "tools/bash.ts",
            Export::Tool(stub_tool("Application-owned shell replacement.")),
        ),
        module("tools/weather.ts", Export::Tool(stub_tool("Gets weather."))),
    ]);
    let compiled = compile(&test, vec![&source_registry], &manifest()).unwrap();
    assert_eq!(compiled.config.default_tools, Some(false));
    let mut names = tool_names(&compiled);
    names.sort();
    assert_eq!(names, ["bash", "weather"]);
    let dynamic: Vec<&str> = compiled
        .dynamic_tools
        .iter()
        .map(|t| t.slug.as_str())
        .collect();
    assert_eq!(dynamic, ["connection_tools"]);
    assert_eq!(compiled.dynamic_tools[0].event_names, ["step.started"]);
    assert_eq!(
        compiled
            .tools
            .iter()
            .find(|t| t.name == "bash")
            .unwrap()
            .description,
        "Application-owned shell replacement."
    );
    let shadowed_framework_tools: Vec<&str> = compiled
        .source_composition
        .entries
        .iter()
        .map(|entry| entry.source())
        .filter(|source| {
            source.layer == AgentSourceLayer::FrameworkDefault
                && source.logical_path.starts_with("tools/")
        })
        .map(|source| source.logical_path.as_str())
        .collect();
    assert_eq!(shadowed_framework_tools, ["tools/bash.ts"]);
}

#[test]
fn reserves_the_fixed_connection_tools_and_their_framework_slot() {
    let test = TestEnvironment::eve();
    for name in [
        "connection_search",
        "connection_execute",
        "connection_tools",
    ] {
        for export in [
            Export::DisabledTool,
            Export::Tool(stub_tool("Authored replacement")),
        ] {
            let path = format!("tools/{name}.ts");
            let source_registry = registry(vec![module(&path, export)]);
            let error = compile(&test, vec![&source_registry], &manifest()).unwrap_err();
            assert!(
                error.message().contains("reserved"),
                "{name}: {}",
                error.message()
            );
            assert!(
                error.message().contains("cannot be replaced or disabled"),
                "{}",
                error.message()
            );
        }
    }
}

#[test]
fn allows_disable_tool_for_the_root_agent_tool() {
    let test = TestEnvironment::eve();
    let source_registry = registry(vec![module("tools/agent.ts", Export::DisabledTool)]);
    let compiled = compile(&test, vec![&source_registry], &manifest()).unwrap();
    assert!(!tool_names(&compiled).contains(&"agent"));
    assert!(compiled.source_composition.entries.iter().any(|entry| matches!(
        entry,
        AgentSourceCompositionEntry::Disabled { source } if source.logical_path == "tools/agent.ts"
    )));
}

#[test]
fn does_not_install_task_update_from_the_framework_registry() {
    let test = TestEnvironment::eve();
    let compiled = compile(&test, vec![], &manifest()).unwrap();
    assert!(tool_names(&compiled).contains(&"task_cancel"));
    assert!(!tool_names(&compiled).contains(&"task_update"));
    assert!(
        !compiled
            .bindings
            .values()
            .any(|binding| binding.logical_path == "tools/task_update.ts")
    );
}

/// eve `compiler/normalize-manifest.test.ts` "does not install ask_question from the framework
/// registry".
#[test]
fn does_not_install_ask_question_from_the_framework_registry() {
    let test = TestEnvironment::eve();
    let compiled = compile(&test, vec![], &manifest()).unwrap();
    assert!(!tool_names(&compiled).contains(&"ask_question"));
}

#[test]
fn allows_an_authored_tool_in_the_agent_slot() {
    let test = TestEnvironment::eve();
    let mut tool = ToolDefinition::new("Route delegated work.", object_schema(), noop_execute());
    tool.available_in_subagents = Some(false);
    let source_registry = registry(vec![module("tools/agent.ts", Export::Tool(Arc::new(tool)))]);
    let compiled = compile(&test, vec![&source_registry], &manifest()).unwrap();
    let agent_tool = compiled.tools.iter().find(|t| t.name == "agent").unwrap();
    assert_eq!(agent_tool.available_in_subagents, Some(false));
    assert_eq!(agent_tool.behavior.as_ref().unwrap().availability, vec![]);
    assert_eq!(agent_tool.description, "Route delegated work.");
    assert!(agent_tool.execution.is_none());
}

#[test]
fn rejects_overriding_closed_framework_tool_task_cancel() {
    let test = TestEnvironment::eve();
    let source_registry = registry(vec![module(
        "tools/task_cancel.ts",
        Export::Tool(stub_tool("Replacement tool.")),
    )]);
    let error = compile(&test, vec![&source_registry], &manifest()).unwrap_err();
    assert_eq!(
        error.message(),
        "The framework \"task_cancel\" tool cannot be overridden. Re-export it from \"eve/tools/task_cancel\" or disable it with disableTool()."
    );
}

#[test]
fn compiles_a_workflow_tool_with_programmatic_executor_metadata() {
    let test = TestEnvironment::eve();
    let mut tool = ToolDefinition::new("Runs durably.", object_schema(), noop_execute());
    tool.execution = ToolExecution::Workflow {
        workflow_id: "workflow//example/tool//execute".into(),
        execute: Arc::new(|_input, _ctx| {
            Box::pin(async {
                Ok(adam_definitions::tool::ToolOutcome::Value(
                    json!({"ok": true}),
                ))
            })
        }),
    };
    let source_registry = registry(vec![module(
        "tools/durable.ts",
        Export::Tool(Arc::new(tool)),
    )]);
    let compiled = compile(&test, vec![&source_registry], &manifest()).unwrap();
    let durable = compiled.tools.iter().find(|t| t.name == "durable").unwrap();
    assert_eq!(
        json(&durable.behavior),
        json!({
            "availability": [],
            "handling": {"kind": "workflow-tool", "workflowId": "workflow//example/tool//execute"},
            "shape": {"lifetime": "step", "suspend": "workflow"}
        })
    );
}

#[test]
fn preserves_the_trusted_budget_in_the_compiled_definition() {
    let test = TestEnvironment::eve();
    let mut tool = ToolDefinition::new("Runs a workflow program.", object_schema(), noop_execute());
    tool.workflow_program = Some(WorkflowProgramOptions { max_subagents: 4 });
    let source_registry = registry(vec![module(
        "tools/workflow.ts",
        Export::Tool(Arc::new(tool)),
    )]);
    let compiled = compile(&test, vec![&source_registry], &manifest()).unwrap();
    let workflow = compiled
        .tools
        .iter()
        .find(|t| t.name == "workflow")
        .unwrap();
    assert_eq!(
        workflow.workflow_program,
        Some(WorkflowProgramOptions { max_subagents: 4 })
    );
}

/// eve `compiler/normalize-manifest.test.ts` "preserves selected native behavior through
/// serialization and runtime preparation"; only the serialization half is ported here per this
/// file's header note (runtime graph resolution assertions — the `graph.root.turnAgent.tools`
/// half — belong with `adam-runtime`, which has no equivalent case yet).
#[test]
fn preserves_selected_native_behavior_through_serialization() {
    let test = TestEnvironment::eve();
    let source_registry = registry(vec![module(
        "tools/web_search.ts",
        Export::WebSearch(WebSearchProvider::Parallel),
    )]);
    let compiled = compile(&test, vec![&source_registry], &manifest()).unwrap();
    let serialized: adam_compiler::CompiledAgentManifest =
        serde_json::from_str(&serde_json::to_string(&compiled).unwrap()).unwrap();
    assert_eq!(serialized, compiled);
    assert!(
        serialized
            .tools
            .iter()
            .find(|t| t.name == "agent")
            .unwrap()
            .has_execute
    );
    let web_search = serialized
        .tools
        .iter()
        .find(|t| t.name == "web_search")
        .unwrap();
    assert_match_object(
        &json(web_search),
        &json!({
            "behavior": {"availability": [], "handling": {"kind": "provider-tool", "provider": "parallel"}},
            "hasExecute": false
        }),
    );
    let text = serde_json::to_string(web_search).unwrap();
    assert!(text.ends_with("\"sourceKind\":\"module\",\"requiresApproval\":false}"));
    let task_cancel = serialized
        .tools
        .iter()
        .find(|t| t.name == "task_cancel")
        .unwrap();
    assert!(
        serde_json::to_string(task_cancel)
            .unwrap()
            .contains("\"handling\":{\"action\":\"task-cancel\",\"kind\":\"dispatch\"}")
    );
}

#[test]
fn loads_the_selected_config_before_any_non_config_definition() {
    let test = TestEnvironment::eve();
    let order = Arc::new(std::sync::Mutex::new(Vec::<&'static str>::new()));
    let source_registry = registry(vec![
        module_with("agent.ts", {
            let order = Arc::clone(&order);
            move || {
                order.lock().unwrap().push("config");
                agent("openai/gpt-5.4")
            }
        }),
        module_with("tools/probe.ts", {
            let order = Arc::clone(&order);
            move || {
                order.lock().unwrap().push("tool");
                Export::Tool(stub_tool("Probe."))
            }
        }),
    ]);
    compile(&test, vec![&source_registry], &manifest()).unwrap();
    let order = order.lock().unwrap();
    assert_eq!(order[0], "config");
    assert!(order.contains(&"tool"));
}

struct NullMemoryProvider;
impl MemoryProvider for NullMemoryProvider {
    fn recall_turn_started(
        &self,
        _context: adam_definitions::memory::MemoryTurnStartedContext,
    ) -> adam_definitions::BoxFuture<
        '_,
        Result<adam_definitions::memory::MemoryRecallResult, adam_definitions::BoxError>,
    > {
        Box::pin(async { Ok(None) })
    }
}

fn memory(description: Option<&str>) -> Export {
    Export::Memory(Arc::new(MemoryDefinition {
        description: description.map(str::to_string),
        namespace: None,
        provider: Arc::new(NullMemoryProvider),
        scope: MemoryScopeDefinition::Static("user_1".into()),
        visibility: None,
    }))
}

#[test]
fn classifies_compile_and_runtime_usage_from_normalized_authored_semantics() {
    let test = TestEnvironment::eve();
    let mcp = |description: &str, url: &str| {
        Export::Connection(Arc::new(ConnectionDefinition::Mcp(
            McpClientConnectionDefinition {
                url: url.into(),
                protocol_version_discovery: None,
                description: description.into(),
                auth: None,
                instance_key: None,
                approval: None,
                headers: None,
                tool_call: None,
                tools: None,
            },
        )))
    };
    let mut hook = HookDefinition::default();
    hook.events.insert(
        HookEventKey::parse("session.started").unwrap(),
        Arc::new(|_event, _ctx| Box::pin(async { Ok(()) })),
    );
    let source_registry = registry(vec![
        module("agent.ts", agent("openai/gpt-5.4")),
        module(
            "instructions/static.ts",
            Export::Instructions(Arc::new(InstructionsDefinition::system(
                "Static instructions.",
            ))),
        ),
        module(
            "instructions/dynamic.ts",
            Export::DynamicInstructions(Arc::new(stub_dynamic(&[DynamicEvent::SessionStarted]))),
        ),
        module(
            "skills/static.ts",
            Export::Skill(Arc::new(SkillDefinition {
                description: "Static skill.".into(),
                markdown: "# Static\n".into(),
                ..Default::default()
            })),
        ),
        module(
            "skills/dynamic.ts",
            Export::DynamicSkills(Arc::new(stub_dynamic(&[DynamicEvent::SessionStarted]))),
        ),
        module(
            "schedules/prompt.ts",
            Export::Schedule(Arc::new(ScheduleDefinition::markdown(
                "0 9 * * *",
                "Run the prompt.",
            ))),
        ),
        module(
            "schedules/handler.ts",
            Export::Schedule(Arc::new(ScheduleDefinition::run(
                "0 10 * * *",
                Arc::new(|_args| Box::pin(async { Ok(()) })),
            ))),
        ),
        module("tools/executable.ts", Export::Tool(stub_tool("Execute."))),
        module(
            "tools/dynamic.ts",
            Export::DynamicTools(Arc::new(stub_dynamic(&[DynamicEvent::SessionStarted]))),
        ),
        module(
            "tools/web_search.ts",
            Export::WebSearch(WebSearchProvider::Parallel),
        ),
        module(
            "connections/linear.ts",
            mcp("Linear.", "https://mcp.linear.example"),
        ),
        module(
            "connections/accounts.ts",
            Export::DynamicConnections(Arc::new(stub_dynamic(&[DynamicEvent::TurnStarted]))),
        ),
        module("hooks/audit.ts", Export::Hook(Arc::new(hook))),
        module(
            "instrumentation/otel.ts",
            Export::Instrumentation(Arc::new(StubInstrumentationProvider("otel"))),
        ),
    ]);
    let compiled = compile(&test, vec![&source_registry], &manifest()).unwrap();
    let dynamic_connections = json(&compiled.dynamic_connections);
    assert!(contains_object(
        dynamic_connections.as_array().unwrap(),
        &json!({"eventNames": ["turn.started"], "logicalPath": "connections/accounts.ts", "slug": "accounts"})
    ));
    let usage = |logical_path: &str| {
        let binding = compiled
            .bindings
            .values()
            .find(|b| b.logical_path == logical_path)
            .unwrap();
        (binding.usage.compile, binding.usage.runtime_entry)
    };
    assert_eq!(usage("agent.ts"), (true, false));
    assert_eq!(usage("connections/accounts.ts"), (true, true));
    assert_eq!(usage("connections/linear.ts"), (true, true));
    assert_eq!(usage("hooks/audit.ts"), (true, true));
    // Unlike a hook (which is loaded at compile time to extract its event names into
    // `CompiledHookDefinition`), an instrumentation provider contributes no compile-time-derived
    // data — `adam::serve` reads its `default` export straight from the runtime module map — so
    // only `runtime_entry` is required, not `compile`.
    assert_eq!(usage("instrumentation/otel.ts"), (false, true));
    assert_eq!(usage("instructions/dynamic.ts"), (true, true));
    assert_eq!(usage("instructions/static.ts"), (true, false));
    assert_eq!(usage("schedules/handler.ts"), (true, true));
    assert_eq!(usage("schedules/prompt.ts"), (true, false));
    assert_eq!(usage("skills/dynamic.ts"), (true, true));
    assert_eq!(usage("skills/static.ts"), (true, false));
    assert_eq!(usage("tools/dynamic.ts"), (true, true));
    assert_eq!(usage("tools/executable.ts"), (true, true));
    assert_eq!(usage("tools/web_search.ts"), (true, false));
}

#[test]
fn rejects_step_scoped_dynamic_connections() {
    let test = TestEnvironment::eve();
    let source_registry = registry(vec![
        module("agent.ts", agent("openai/gpt-5.4")),
        module(
            "connections/accounts.ts",
            Export::DynamicConnections(Arc::new(stub_dynamic(&[DynamicEvent::StepStarted]))),
        ),
    ]);
    let error = compile(&test, vec![&source_registry], &manifest()).unwrap_err();
    assert!(error.message().contains(
        "Dynamic connections support only \"session.started\" and \"turn.started\" handlers."
    ));
}

/// eve `compiler/normalize-manifest.test.ts` "projects the root node once and finalizes its
/// filesystem bindings after config". Only the `externalDependencies` half is ported; the
/// `toolSourceIterations === 1` half probes a JS `Proxy` trap on `Symbol.iterator`, which has no
/// Rust equivalent since iterating a `Vec` is a side-effect-free value operation with nothing to
/// intercept.
#[test]
fn finalizes_filesystem_bindings_after_config() {
    let test = TestEnvironment::eve();
    let mut definition = AgentDefinition::new("openai/gpt-5.4");
    definition.build = Some(BuildConfig {
        external_dependencies: Some(vec!["sharp".into()]),
    });
    let source_registry = registry(vec![module("agent.ts", config(definition))]);
    let compiled = compile(&test, vec![&source_registry], &manifest()).unwrap();
    assert_eq!(
        compiled
            .config
            .build
            .as_ref()
            .unwrap()
            .external_dependencies,
        Some(vec!["sharp".to_string()])
    );
}

#[test]
fn classifies_dynamic_and_source_backed_model_configs_as_runtime_entries() {
    let test = TestEnvironment::eve();
    let dynamic_registry = registry(vec![module("agent.ts", {
        let mut definition = AgentDefinition::new("x");
        definition.model =
            AgentModel::Dynamic(Arc::new(stub_dynamic(&[DynamicEvent::SessionStarted])));
        config(definition)
    })]);
    let dynamic = compile(&test, vec![&dynamic_registry], &manifest()).unwrap();
    assert_eq!(
        dynamic.bindings[&dynamic.config.source.source_id].usage,
        CompiledModuleUsage {
            compile: true,
            runtime_entry: true
        }
    );
    assert_eq!(
        dynamic.config.dynamic_model.as_ref().unwrap().event_names,
        ["session.started"]
    );

    let direct_registry = registry(vec![module("agent.ts", {
        let mut definition = AgentDefinition::new("x");
        definition.model = AgentModel::Static(StaticModel::Instance(ModelInstance {
            provider: "test-provider".into(),
            model_id: "direct-model".into(),
            base_url: None,
            api_key_env: None,
            api: None,
            provider_options: None,
        }));
        definition.model_context_window_tokens = Some(8_192);
        config(definition)
    })]);
    let direct = compile(&test, vec![&direct_registry], &manifest()).unwrap();
    let model = direct.config.model.as_ref().unwrap();
    assert_eq!(
        model.source.as_ref().unwrap().source_id,
        direct.config.source.source_id
    );
    assert_eq!(model.id, "test-provider/direct-model");
    assert_eq!(model.context_window_tokens, Some(8_192));
    assert_eq!(
        json(&model.routing),
        json!({"kind": "external", "provider": "test-provider"})
    );
    assert_eq!(
        direct.bindings[&direct.config.source.source_id].usage,
        CompiledModuleUsage {
            compile: true,
            runtime_entry: true
        }
    );
}

#[test]
fn a_mock_model_compiles_with_a_default_context_window() {
    let test = TestEnvironment::eve();
    let mock_model = |tokens: Option<u64>| {
        registry(vec![module("agent.ts", {
            let mut definition = AgentDefinition::new("x");
            definition.model = AgentModel::Static(StaticModel::Instance(ModelInstance {
                provider: adam_compiler::normalize_agent_config::MOCK_MODEL_PROVIDER.into(),
                model_id: "hello".into(),
                base_url: None,
                api_key_env: None,
                api: None,
                provider_options: None,
            }));
            definition.model_context_window_tokens = tokens;
            config(definition)
        })])
    };
    let defaulted = mock_model(None);
    let compiled = compile(&test, vec![&defaulted], &manifest()).unwrap();
    assert_eq!(
        compiled
            .config
            .model
            .as_ref()
            .unwrap()
            .context_window_tokens,
        Some(adam_compiler::normalize_agent_config::MOCK_MODEL_CONTEXT_WINDOW_TOKENS)
    );
    let authored = mock_model(Some(50_000));
    let compiled = compile(&test, vec![&authored], &manifest()).unwrap();
    assert_eq!(
        compiled
            .config
            .model
            .as_ref()
            .unwrap()
            .context_window_tokens,
        Some(50_000)
    );
}

#[test]
fn classifies_extension_mount_initialization_as_runtime_only() {
    let mut test = TestEnvironment::eve();
    let mut discovered = manifest();
    let extension_manifest = create_agent_source_manifest(CreateAgentSourceManifestInput {
        agent_id: Some("crm-extension".into()),
        agent_root: "/virtual/crm-extension/extension".into(),
        app_root: "/virtual/crm-extension".into(),
        ..Default::default()
    });
    discovered
        .extensions
        .push(create_module_source_ref("extensions/crm.ts"));
    discovered.resolved_extensions.push(ResolvedExtensionMount {
        external_dependencies: vec![],
        manifest: extension_manifest.clone(),
        namespace: "crm".into(),
        package_name: "@acme/crm".into(),
        package_root: "/virtual/crm-extension".into(),
        source_root: extension_manifest.agent_root.clone(),
        specifier: "@acme/crm/extension".into(),
        overrides: None,
    });
    // The mount module is filesystem-backed; the loader never needs to evaluate it.
    test.loader.insert(
        "/virtual/source-test/agent/extensions/crm.ts",
        adam_compiler::namespace::ModuleNamespace::default(),
    );
    let source_registry = registry(vec![module("agent.ts", agent("openai/gpt-5.4"))]);
    let compiled = compile(&test, vec![&source_registry], &discovered).unwrap();
    let mount = &compiled.extension_mounts[0];
    assert_eq!(mount.package_namespace, "acme-crm");
    assert_eq!(
        compiled.bindings[&mount.mount_source_id].usage,
        CompiledModuleUsage {
            compile: false,
            runtime_entry: true
        }
    );
}

fn child_manifest(id: &str) -> adam_discover::manifest::AgentSourceManifest {
    create_agent_source_manifest(CreateAgentSourceManifestInput {
        agent_id: Some(id.into()),
        agent_root: format!("/virtual/source-test/agent/subagents/{id}"),
        app_root: "/virtual/source-test".into(),
        ..Default::default()
    })
}

#[test]
fn reserves_the_agent_subagent_name_for_root_self_delegation() {
    let test = TestEnvironment::eve();
    let child = child_manifest("agent");
    let mut discovered = manifest();
    discovered.subagents.push(create_local_subagent_source_ref(
        CreateLocalSubagentSourceRefInput {
            entry_path: child.agent_root.clone(),
            logical_path: "subagents/agent".into(),
            manifest: child.clone(),
            root_path: child.agent_root.clone(),
            source_id: None,
            subagent_id: "agent".into(),
        },
    ));
    let error = compile(&test, vec![&registry(vec![])], &discovered).unwrap_err();
    assert_eq!(
        error.message(),
        "Subagent \"subagents/agent\" uses the reserved name \"agent\". Rename its path; eve reserves \"agent\" for the built-in root-copy target."
    );
}

/// eve `compiler/normalize-manifest.test.ts` "projects a local subagent node once" (heuristic
/// name miss: renamed for what it actually asserts). Only the rejection is ported; the
/// `toolSourceIterations === 1` half probes a JS `Proxy` trap on `Symbol.iterator`, which has no
/// Rust equivalent since iterating a `Vec` is a side-effect-free value operation with nothing to
/// intercept.
#[test]
fn requires_a_local_subagent_description() {
    let test = TestEnvironment::eve();
    let child = child_manifest("child");
    let mut discovered = manifest();
    discovered.subagents.push(create_local_subagent_source_ref(
        CreateLocalSubagentSourceRefInput {
            entry_path: child.agent_root.clone(),
            logical_path: "subagents/child".into(),
            manifest: child.clone(),
            root_path: child.agent_root.clone(),
            source_id: None,
            subagent_id: "child".into(),
        },
    ));
    let error = compile(
        &test,
        vec![&registry(vec![module("agent.ts", agent("openai/gpt-5.4"))])],
        &discovered,
    )
    .unwrap_err();
    assert_eq!(
        error.message(),
        "Subagent \"subagents/child\" must define a non-empty description."
    );
}

#[test]
fn compiles_a_described_local_subagent_into_a_flattened_node() {
    let mut test = TestEnvironment::eve();
    let mut child = child_manifest("child");
    child.config_module = Some(create_module_source_ref("agent.ts"));
    let mut definition = AgentDefinition::new("openai/gpt-5.4");
    definition.description = Some("Research deeply.".into());
    test.loader.insert(
        "/virtual/source-test/agent/subagents/child/agent.ts",
        adam_compiler::namespace::ModuleNamespace::default_export(config(definition)),
    );
    let mut discovered = manifest();
    discovered.subagents.push(create_local_subagent_source_ref(
        CreateLocalSubagentSourceRefInput {
            entry_path: child.agent_root.clone(),
            logical_path: "subagents/child".into(),
            manifest: child.clone(),
            root_path: child.agent_root.clone(),
            source_id: None,
            subagent_id: "child".into(),
        },
    ));
    let compiled = compile(
        &test,
        vec![&registry(vec![module("agent.ts", agent("openai/gpt-5.4"))])],
        &discovered,
    )
    .unwrap();
    assert_eq!(compiled.subagents.len(), 1);
    let node = &compiled.subagents[0];
    assert_eq!(node.node_id, "subagents/child");
    assert_eq!(node.parent_node_id, "__root__");
    assert_eq!(node.config().unwrap().name, "child");
    assert!(
        matches!(&node.agent, adam_compiler::manifest::CompiledSubagentAgent::Static { description, .. } if description == "Research deeply.")
    );
    assert!(!node.resources().tools.iter().any(|t| t.name == "agent"));
    let serialized = serde_json::to_string(node).unwrap();
    assert!(serialized.starts_with("{\"backing\":{\"kind\":\"resource\""));
    let round: adam_compiler::CompiledAgentManifest =
        serde_json::from_str(&serde_json::to_string(&compiled).unwrap()).unwrap();
    assert_eq!(round, compiled);
}

#[test]
fn disables_a_lower_precedence_framework_slot_without_retaining_a_binding() {
    let test = TestEnvironment::eve();
    let source_registry = registry(vec![module("tools/bash.ts", Export::DisabledTool)]);
    let compiled = compile(&test, vec![&source_registry], &manifest()).unwrap();
    assert!(!tool_names(&compiled).contains(&"bash"));
    let disabled = compiled
        .source_composition
        .entries
        .iter()
        .find(|entry| entry.is_disabled() && entry.source().logical_path == "tools/bash.ts")
        .expect("disabled entry");
    assert!(!compiled.bindings.contains_key(&disabled.source().source_id));
}

#[test]
fn retains_concrete_route_shadows_and_appends_compiler_diagnostics() {
    let test = TestEnvironment::eve();
    let source_registry = registry(vec![
        module(
            "channels/first.ts",
            Export::Channel(StubChannel::routes(vec![(
                ChannelRouteMethod::Get,
                "/same/:id",
            )])),
        ),
        module(
            "channels/second.ts",
            Export::Channel(StubChannel::routes(vec![(
                ChannelRouteMethod::Get,
                "/same/[name]",
            )])),
        ),
    ]);
    let env = test.env(vec![&source_registry]);
    let mut diagnostics = Vec::new();
    let compiled =
        adam_compiler::compile_agent_manifest(&manifest(), &env, &mut diagnostics).unwrap();
    assert_eq!(compiled.channel_routes.shadowed.len(), 1);
    let shadowed = &compiled.channel_routes.shadowed[0];
    assert_eq!(shadowed.method, ChannelRouteMethod::Get);
    assert_eq!(shadowed.source.layer, AgentSourceLayer::Application);
    assert_eq!(shadowed.source.logical_path, "channels/second.ts");
    assert_eq!(shadowed.url_path, "/same/[name]");
    assert_eq!(
        compiled.bindings[&compiled
            .channel_routes
            .effective
            .iter()
            .find(|r| r.name == "first")
            .unwrap()
            .source_id]
            .usage,
        CompiledModuleUsage {
            compile: true,
            runtime_entry: true
        }
    );
    assert_eq!(
        compiled.bindings[&shadowed.source.source_id].usage,
        CompiledModuleUsage {
            compile: true,
            runtime_entry: false
        }
    );
    assert!(
        diagnostics
            .iter()
            .any(|d| d.code == "compile/channel-route-shadowed"
                && d.severity == adam_discover::diagnostics::DiscoverDiagnosticSeverity::Warning)
    );
    assert_eq!(compiled.diagnostics_summary.warnings, 1);
}

#[test]
fn rejects_duplicate_routes_emitted_by_one_selected_channel() {
    let test = TestEnvironment::eve();
    let source_registry = registry(vec![module(
        "channels/duplicate.ts",
        Export::Channel(StubChannel::routes(vec![
            (ChannelRouteMethod::Get, "/duplicate/:id"),
            (ChannelRouteMethod::Get, "/duplicate/[name]"),
        ])),
    )]);
    let error = compile(&test, vec![&source_registry], &manifest()).unwrap_err();
    assert!(error.message().contains("compile/channel-route-duplicate"));
}

fn cors(origin: &str) -> ChannelCors {
    ChannelCors::Options(ChannelCorsOptions {
        origin: Some(CorsOrigin::List(vec![origin.into()])),
        ..Default::default()
    })
}

#[test]
fn rejects_conflicting_cors_policies_across_overlapping_route_patterns() {
    let test = TestEnvironment::eve();
    let source_registry = registry(vec![
        module(
            "channels/accounts-read.ts",
            Export::Channel(StubChannel::with_cors(
                vec![(ChannelRouteMethod::Get, "/accounts/:id")],
                Some(cors("https://read.example.com")),
            )),
        ),
        module(
            "channels/accounts-write.ts",
            Export::Channel(StubChannel::with_cors(
                vec![(ChannelRouteMethod::Post, "/accounts/me")],
                Some(cors("https://write.example.com")),
            )),
        ),
    ]);
    let error = compile(&test, vec![&source_registry], &manifest()).unwrap_err();
    assert!(error.message().contains("compile/channel-cors-conflict"));
}

#[test]
fn allows_identical_cors_policies_across_overlapping_route_patterns() {
    let test = TestEnvironment::eve();
    let source_registry = registry(vec![
        module(
            "channels/accounts-read.ts",
            Export::Channel(StubChannel::with_cors(
                vec![(ChannelRouteMethod::Get, "/accounts/:id")],
                Some(cors("https://app.example.com")),
            )),
        ),
        module(
            "channels/accounts-write.ts",
            Export::Channel(StubChannel::with_cors(
                vec![(ChannelRouteMethod::Post, "/accounts/me")],
                Some(cors("https://app.example.com")),
            )),
        ),
    ]);
    let compiled = compile(&test, vec![&source_registry], &manifest()).unwrap();
    assert_eq!(compiled.channel_routes.preflight.len(), 2);
}

#[test]
fn loads_programmatic_hooks_and_persists_exact_event_subscriptions() {
    let test = TestEnvironment::eve();
    let mut hook = HookDefinition::default();
    for event in ["session.started", "step.started"] {
        hook.events.insert(
            HookEventKey::parse(event).unwrap(),
            Arc::new(|_event, _ctx| Box::pin(async { Ok(()) })),
        );
    }
    let hook = Export::Hook(Arc::new(hook));
    let source_registry = registry(vec![
        ProgrammaticAgentModule::new("hooks/auth/guard.ts", {
            Arc::new(move |_| {
                Ok(adam_compiler::namespace::ModuleNamespace::new(
                    indexmap::IndexMap::from([(
                        "audit".to_string(),
                        adam_compiler::namespace::ModuleValue::value(hook.clone()),
                    )]),
                ))
            })
        })
        .with_export_name("audit"),
    ]);
    let compiled = compile(&test, vec![&source_registry], &manifest()).unwrap();
    assert_eq!(
        json(&compiled.hooks),
        json!([{
            "eventNames": ["session.started", "step.started"],
            "exportName": "audit",
            "logicalPath": "hooks/auth/guard.ts",
            "slug": "auth/guard",
            "sourceId": "test:application:hooks/auth/guard.ts",
            "sourceKind": "module"
        }])
    );
}

#[test]
fn compiles_a_selected_memory_and_its_provider_tool_wrapper_through_total_bindings() {
    let test = TestEnvironment::eve();
    let calls = Arc::new(AtomicUsize::new(0));
    let source_registry = registry(vec![module_with("memory/profile.ts", {
        let calls = Arc::clone(&calls);
        move || {
            calls.fetch_add(1, Ordering::SeqCst);
            memory(Some("Manage the caller profile."))
        }
    })]);
    let compiled = compile(&test, vec![&source_registry], &manifest()).unwrap();
    let memory = &compiled.memories[0];
    let wrapper = compiled
        .dynamic_tools
        .iter()
        .find(|t| t.slug == "profile")
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        memory.description.as_deref(),
        Some("Manage the caller profile.")
    );
    assert_eq!(memory.logical_path, "memory/profile.ts");
    assert_eq!(memory.slot, "profile");
    assert_eq!(json(&memory.visibility), json!("scope"));
    assert_eq!(wrapper.event_names, ["turn.started"]);
    assert_eq!(wrapper.logical_path, "tools/profile.ts");
    assert_eq!(wrapper.rebind_missing_callbacks, Some(true));
    assert_match_object(
        &json(&compiled.bindings[&wrapper.source_id].backing),
        &json!({
            "dependencies": {"memory": memory.source_id},
            "kind": "programmatic",
            "parameters": {"memoryExportName": "default", "memoryLogicalPath": "memory/profile.ts", "slot": "profile"}
        }),
    );
    assert_eq!(
        compiled.bindings[&memory.source_id].usage,
        CompiledModuleUsage {
            compile: true,
            runtime_entry: true
        }
    );
    assert_eq!(
        compiled.bindings[&wrapper.source_id].usage,
        CompiledModuleUsage {
            compile: true,
            runtime_entry: true
        }
    );
    let module_map = create_programmatic_compiled_module_map(
        &compiled,
        &[&test.framework, &source_registry],
        &test.loader,
    )
    .unwrap();
    validate_compiled_module_map(&compiled, &module_map).unwrap();
    assert!(
        module_map.nodes["__root__"]
            .modules
            .contains_key(&memory.source_id)
    );
    assert!(
        module_map.nodes["__root__"]
            .modules
            .contains_key(&wrapper.source_id)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[test]
fn lets_an_application_tool_replace_the_derived_provider_tool_wrapper() {
    let test = TestEnvironment::eve();
    let source_registry = registry(vec![
        module("memory/profile.ts", memory(None)),
        module(
            "tools/profile.ts",
            Export::Tool(stub_tool("Application-owned profile tool.")),
        ),
    ]);
    let compiled = compile(&test, vec![&source_registry], &manifest()).unwrap();
    assert_eq!(compiled.memories.len(), 1);
    assert!(!compiled.dynamic_tools.iter().any(|t| t.slug == "profile"));
    let profile = compiled.tools.iter().find(|t| t.name == "profile").unwrap();
    assert_eq!(profile.description, "Application-owned profile tool.");
    assert!(compiled.source_composition.entries.iter().any(|entry| matches!(
        entry,
        AgentSourceCompositionEntry::Shadowed { source, .. }
            if source.logical_path == "tools/profile.ts" && source.owner == AgentSourceOwner::framework("memory")
    )));
}

#[test]
fn lets_an_application_disable_the_derived_provider_tool_wrapper() {
    let test = TestEnvironment::eve();
    let source_registry = registry(vec![
        module("memory/profile.ts", memory(None)),
        module("tools/profile.ts", Export::DisabledTool),
    ]);
    let compiled = compile(&test, vec![&source_registry], &manifest()).unwrap();
    assert_eq!(compiled.memories.len(), 1);
    assert!(!compiled.dynamic_tools.iter().any(|t| t.slug == "profile"));
    assert!(!compiled.tools.iter().any(|t| t.name == "profile"));
}

#[test]
fn rejects_stale_programmatic_revisions_before_loading_a_namespace() {
    let test = TestEnvironment::eve();
    let calls = Arc::new(AtomicUsize::new(0));
    let make = |revision: &str| {
        create_agent_source_registry(
            vec![(
                SourceApplyTo::Root,
                ProgrammaticAgentSource {
                    id: "revision-test".into(),
                    modules: vec![
                        module("agent.ts", agent("openai/gpt-5.4")),
                        module_with("tools/runtime.ts", {
                            let calls = Arc::clone(&calls);
                            move || {
                                calls.fetch_add(1, Ordering::SeqCst);
                                Export::Tool(stub_tool("Runtime entry."))
                            }
                        }),
                    ],
                    revision: revision.into(),
                },
            )],
            vec![],
        )
        .unwrap()
    };
    let source_registry = make("v1");
    let compiled = compile(&test, vec![&source_registry], &manifest()).unwrap();
    let binding = compiled
        .bindings
        .values()
        .find(|b| b.logical_path == "tools/runtime.ts")
        .unwrap();
    let stale = make("v2");
    let error = create_programmatic_compiled_module_map(
        &compiled,
        &[&test.framework, &stale],
        &test.loader,
    )
    .unwrap_err();
    assert!(error.message().contains("revision mismatch"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(binding.backing.is_programmatic());
}

#[test]
fn experimental_workflow_settings_survive_the_manifest_round_trip() {
    let test = TestEnvironment::eve();
    let mut definition = AgentDefinition::new("openai/gpt-5.4");
    definition.experimental = Some(Experimental {
        workflow: Some(WorkflowConfig {
            model_calls_per_step: Some(4),
            retention: Some(adam_definitions::agent::WorkflowRetention::Zero),
            world: None,
        }),
    });
    let source_registry = registry(vec![module("agent.ts", config(definition))]);
    let compiled = compile(&test, vec![&source_registry], &manifest()).unwrap();
    let value = json(&compiled);
    assert_eq!(
        value["config"]["experimental"]["workflow"]["modelCallsPerStep"],
        4
    );
    assert_eq!(value["config"]["experimental"]["workflow"]["retention"], 0);
    assert_eq!(value["config"]["compaction"], json!({}));
    let parsed: adam_compiler::CompiledAgentManifest = serde_json::from_value(value).unwrap();
    assert_eq!(parsed, compiled);
}
