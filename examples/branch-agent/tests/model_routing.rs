use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

use adam::agent::ModelRouting;
use adam::model::ToolSpec;
use adam::tool::WebSearchProvider;
use adam_compiler::manifest::CompiledRuntimeModelReference;
use adam_context::keys::RuntimeModelReference;
use adam_harness::background_tools::BackgroundToolCallBatch;
use adam_harness::execute_tool::{
    HarnessToolDefinition, PreparedToolBehavior, PreparedToolHandling,
};
use adam_harness::tools::{BuildToolSetInput, build_tool_set_with_provider_tools};
use adam_harness::types::HarnessToolMap;

// Include exactly the authored constructors and source identities used by the binary.
include!(concat!(env!("OUT_DIR"), "/adam_modules.rs"));

fn compile_branch() -> adam_compiler::compile_agent::CompileAgentResult {
    let fixture = tempfile::tempdir().unwrap();
    let source = Path::new(env!("CARGO_MANIFEST_DIR"));
    adam::compile::compile_linked_in_workspace(
        &ADAM_MANIFEST,
        source.to_str().unwrap(),
        adam_compiler::artifacts::CompilerArtifactLocations {
            published_root: source.to_string_lossy().into_owned(),
            write_root: fixture.path().to_string_lossy().into_owned(),
        },
    )
    .expect("compile the authored branch agent without calling a provider")
}

fn compiled_manifest() -> serde_json::Value {
    serde_json::to_value(compile_branch().manifest).unwrap()
}

fn compiled_model() -> CompiledRuntimeModelReference {
    serde_json::from_value(compiled_manifest()["config"]["model"].clone()).unwrap()
}

#[test]
fn branch_agent_uses_the_framework_conversation_lifetime() {
    let manifest = compiled_manifest();
    assert!(
        manifest["config"]["limits"]["sessionTimeoutMs"].is_null(),
        "the interactive branch agent must not impose a short absolute lifetime"
    );
}

#[test]
fn branch_agent_compiles_as_a_direct_anthropic_model() {
    let model = compiled_model();
    assert_eq!(model.id, "anthropic/claude-sonnet-5");
    assert_eq!(
        model.routing,
        ModelRouting::External {
            provider: "anthropic".into()
        }
    );
    let source = model
        .source
        .expect("direct Anthropic routing needs its authored model source");
    assert_eq!(source.logical_path, "agent.rs");
}

#[test]
fn compiled_branch_agent_injects_anthropic_search_into_the_model_tool_set() {
    let model = RuntimeModelReference {
        model: compiled_model(),
        reasoning: None,
    };
    // Exercise the harness boundary that previously injected gateway.exa_search.
    let definition = HarnessToolDefinition {
        name: "web_search".into(),
        description: "Search the web".into(),
        input_schema: Default::default(),
        output_schema: None,
        available_in_subagents: None,
        label: None,
        approval: None,
        approval_key: None,
        behavior: Some(PreparedToolBehavior {
            handling: Some(PreparedToolHandling::ProviderTool {
                provider: WebSearchProvider::Exa,
            }),
            ..Default::default()
        }),
        execute: None,
        execute_input: None,
        execution: None,
        framework_action: None,
        node_id: None,
        root_only: None,
        runtime_action: None,
        to_model_output: None,
        workflow_id: None,
    };
    let mut definitions = HarnessToolMap::new();
    definitions.insert("web_search".into(), definition);
    let approved = HashSet::new();
    let background = BackgroundToolCallBatch::new();
    let tools = build_tool_set_with_provider_tools(
        BuildToolSetInput {
            approved_tools: &approved,
            background_batch: &background,
            capabilities: None,
            disabled_provider_tools: None,
            tools: &definitions,
        },
        &model,
    )
    .unwrap();
    assert!(
        matches!(&tools["web_search"].spec, ToolSpec::Provider { id, .. } if id == "anthropic.web_search_20250305")
    );
}

#[test]
fn compiled_branch_agent_has_no_ambient_tools() {
    let manifest = compiled_manifest();
    let tools = manifest["tools"].as_array().expect("compiled tools");
    let mut names: Vec<_> = tools
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    names.sort();
    assert_eq!(
        names,
        vec![
            "edit_document",
            "get_run",
            "read_document",
            "submit_run",
            "system_workflow"
        ]
    );
    assert!(!names.contains(&"connection_search"));
    assert!(!names.contains(&"connection_execute"));
}

/// Compile and resolve the authored application, then observe a real harness model request.
/// No credentials, provider requests, System operation or connector is involved.
#[tokio::test]
async fn branch_model_receives_only_the_five_authorized_workspace_tools() {
    use adam::runtime::artifacts_source::RuntimeCompiledArtifactsSource;
    use adam::runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle;
    use adam::runtime::lifecycles::{DispatchDynamicToolEventInput, dispatch_dynamic_tool_event};
    use adam::runtime::runtime_session::{
        BundledCompiledArtifacts, with_bundled_compiled_artifacts,
    };
    use adam_context::keys::{SESSION_ID_KEY, SESSION_KEY, STATIC_MODEL_REFERENCE_KEY};
    use adam_context::provider::FrameworkContextProvider;
    use adam_harness::tool_loop::ToolLoopHarness;
    use adam_harness::types::{HarnessSession, SessionAgent, ToolLoopHarnessConfig};
    use adam_protocol::{RunMode, StepInput, StreamEventBody, UserContent};

    let compiled = compile_branch();
    assert!(compiled.manifest.resources.connections.is_empty());
    assert!(compiled.manifest.resources.dynamic_connections.is_empty());
    let module_map = adam::serve::build_module_map(&ADAM_MANIFEST, &compiled.manifest).unwrap();
    with_bundled_compiled_artifacts(
        BundledCompiledArtifacts {
            manifest: Arc::new(compiled.manifest),
            metadata: None,
            module_map: Arc::new(module_map),
        },
        Some("branch-model-tools"),
        async {
            let bundle =
                get_compiled_runtime_agent_bundle(&RuntimeCompiledArtifactsSource::bundled(), None)
                    .await
                    .unwrap();
            let turn = bundle.turn_agent();
            let adam::runtime::bootstrap::RuntimeTurnAgentModel::Static(model) = turn.model.clone()
            else {
                panic!("authored static model")
            };
            let model_reference = RuntimeModelReference {
                model,
                reasoning: turn.reasoning,
            };
            let mut context = adam_context::ContextContainer::default();
            context.set(&SESSION_ID_KEY, "branch-tool-capture".to_owned());
            context.set(
                &adam::runtime::runtime_context_keys::BUNDLE_KEY,
                bundle.clone(),
            );
            context.set(&STATIC_MODEL_REFERENCE_KEY, Some(model_reference.clone()));
            context.set_virtual_context(
                &SESSION_KEY,
                serde_json::from_value(serde_json::json!({
                    "auth":{"current":null,"initiator":null},"parent":null,
                    "sessionId":"branch-tool-capture","turn":{"id":"turn","sequence":1}
                }))
                .unwrap(),
            );
            let context = adam_context::share(context);
            let model = adam::model::mock::MockModel::text("Workspace tools are ready.");
            let shared: adam::model::SharedModel = Arc::new(model.clone());
            let tools = adam::session::node_step::create_node_harness_tools(&bundle.node, &turn);
            let mut config = ToolLoopHarnessConfig::new(
                RunMode::Conversation,
                tools,
                Arc::new(move |_, _| {
                    let shared = shared.clone();
                    Box::pin(async move { Ok(shared) })
                }),
            );
            let resolvers = bundle.node.agent.dynamic_tool_resolvers.clone();
            // Use the runtime's real compiled dynamic resolver when the harness starts its step.
            config.handle_event = Some(Arc::new(move |event, _| {
                let resolvers = resolvers.clone();
                Box::pin(async move {
                    if matches!(event, StreamEventBody::StepStarted(_)) {
                        let context = adam_context::current_context().unwrap();
                        dispatch_dynamic_tool_event(DispatchDynamicToolEventInput {
                            ctx: &context,
                            resolvers: &resolvers,
                            event: &event,
                            messages: &[],
                            channel_kind: None,
                        })
                        .await
                        .map_err(adam_harness::error::HarnessError::from_box)?;
                    }
                    Ok(())
                })
            }));
            let session = HarnessSession {
                session_id: "branch-tool-capture".into(),
                continuation_token: "test:branch-tools".into(),
                agent: SessionAgent {
                    model_reference: Some(model_reference),
                    system: turn.instructions.join("\n"),
                    ..Default::default()
                },
                compaction: adam_harness::types::CompactionConfig {
                    threshold: 100_000,
                    recent_window_size: 10,
                    ..Default::default()
                },
                ..Default::default()
            };
            // Exercise the owning provider too: an empty authored connection set must not
            // install an empty-but-present registry, which would expose the fixed pair.
            assert!(
                adam::session::connection_provider::ConnectionProvider
                    .create(&context, &session)
                    .await
                    .unwrap()
                    .is_none()
            );
            adam_context::scoped(
                context,
                ToolLoopHarness::new(config).run_step(
                    session,
                    Some(StepInput {
                        message: Some(UserContent::Text(
                            "Which workspace capabilities are available?".into(),
                        )),
                        ..Default::default()
                    }),
                ),
            )
            .await
            .unwrap();
            let calls = model.calls();
            assert_eq!(calls.len(), 1);
            let mut names: Vec<_> = calls[0]
                .tools
                .iter()
                .map(|tool| tool.name.as_str())
                .collect();
            names.sort();
            assert_eq!(
                names,
                vec![
                    "edit_document",
                    "get_run",
                    "read_document",
                    "submit_run",
                    "system_workflow"
                ]
            );
            assert!(!names.contains(&"connection_search"));
            assert!(!names.contains(&"connection_execute"));
        },
    )
    .await;
}
