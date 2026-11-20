//! Port of eve's `execution/file-memory.integration.test.ts`, "persists tool-authored memory
//! across sessions and isolates principal scopes".
//!
//! A real bundle carries two `fileMemory()`-backed memory modules sharing one in-memory backend:
//! `facts` scoped [`by_principal`] and `channel` statically scoped to `"channel-1"`. Three real
//! sessions run over a real [`adam_workflow::Engine`] + [`SessionRuntime`] (mirroring
//! `session_entry_integration.rs`'s harness, duplicated here because
//! [`adam_runtime::runtime_session::install_bundled_compiled_artifacts`] installs one
//! process-global bundle): principal `user-1` asks the mock model to call `facts__save_memory`
//! with a recall token, then a fresh `user-1` session recalls it from the persisted memory file,
//! and a fresh `user-2` session does not.

#[path = "file_memory_integration_eve_ports/settled_history.rs"]
mod settled_history;

use std::sync::Arc;

use adam_channel::adapter::ChannelAdapter;
use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use adam_compiler::manifest::{
    CompiledAgentCompactionDefinition, CompiledAgentDefinition, CompiledMemoryDefinition,
    CompiledRuntimeModelReference, CreateCompiledAgentResourcesInput,
    create_compiled_agent_manifest,
};
use adam_compiler::module_map::{CompiledModuleMap, CompiledModuleNodeScope};
use adam_definitions::Export;
use adam_definitions::agent::{ModelInstance, ModelRouting};
use adam_definitions::memory::{MemoryScopeContext, MemoryScopeDefinition};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_memory::file::{FileMemoryOptions, file_memory, in_memory};
use adam_memory::{
    MemoryDefinition, MemoryProvider, MemoryScopeValue, MemoryVisibility, by_principal,
};
use adam_model::mock::{MockModel, MockModelRequest, MockModelResponse, MockModelToolCall};
use adam_model::resolve::ModelResolver;
use adam_protocol::{GetEventStreamOptions, RunMode, SessionAuthContext, StreamEvent, UserContent};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_session::BundledCompiledArtifacts;
use adam_session::node_step::install_default_model_resolver;
use adam_session::workflow_registry::register_session_workflows;
use adam_session::workflow_runtime::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::{Engine, EngineConfig, MemoryStore, WorkflowRegistry};
use futures::StreamExt;
use serde_json::{Value, json};

/// eve's `createTestRuntime` model, specialized for this fixture: calls the save tool exactly
/// once when asked, otherwise echoes back any persisted recall content it was handed.
fn test_model(recall_token: &str) -> MockModel {
    let recall_token = recall_token.to_string();
    let memory_text = format!("Reply with the exact string `{recall_token}` and nothing else.");
    MockModel::respond(move |request: MockModelRequest| {
        if let Some(response) = settled_history::respond(&request) {
            return response;
        }
        if !request.tool_results.is_empty() {
            return MockModelResponse::from("Saved.");
        }
        if request
            .last_user_message
            .as_deref()
            .is_some_and(|message| message.contains("facts__save_memory"))
        {
            return MockModelResponse {
                text: None,
                tool_calls: vec![MockModelToolCall::new(
                    "facts__save_memory",
                    json!({ "text": memory_text }),
                )],
                usage: None,
            };
        }
        if request
            .messages
            .iter()
            .any(|message| message.text.contains(&recall_token))
        {
            return MockModelResponse::from(recall_token.clone());
        }
        MockModelResponse::from("no persistent context received")
    })
}

struct MockResolver(MockModel);

impl ModelResolver for MockResolver {
    fn resolve(
        &self,
        _reference: &adam_context::keys::RuntimeModelReference,
        _instance: Option<&ModelInstance>,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(Arc::new(model) as adam_model::SharedModel) })
    }
    fn resolve_id(
        &self,
        _id: &str,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(Arc::new(model) as adam_model::SharedModel) })
    }
}

fn facts_memory_definition(provider: Arc<dyn MemoryProvider>) -> Arc<MemoryDefinition> {
    Arc::new(MemoryDefinition {
        description: Some("Personal preferences for the authenticated user.".into()),
        namespace: None,
        provider,
        scope: MemoryScopeDefinition::Resolver(Arc::new(|context: MemoryScopeContext| {
            Box::pin(async move { Ok(by_principal(&context).map(MemoryScopeValue::One)) })
        })),
        visibility: None,
    })
}

fn channel_memory_definition(provider: Arc<dyn MemoryProvider>) -> Arc<MemoryDefinition> {
    Arc::new(MemoryDefinition {
        description: Some("Shared conventions for this channel.".into()),
        namespace: None,
        provider,
        scope: MemoryScopeDefinition::Static("channel-1".into()),
        visibility: None,
    })
}

/// Installs a single-agent bundle with the two memory modules once per process (see
/// `session_entry_integration.rs`'s `install_bundle` for why both halves matter).
async fn install_bundle() {
    static INSTALLED: std::sync::Once = std::sync::Once::new();
    INSTALLED.call_once(|| {
        let config = CompiledAgentDefinition {
            has_approval: false,
            build: None,
            compaction: CompiledAgentCompactionDefinition::default(),
            default_tools: Some(false),
            description: None,
            experimental: None,
            name: "file-memory-integration".into(),
            output_schema: None,
            reasoning: None,
            limits: None,
            source: ModuleSourceRef::new("agent", "agent.rs"),
            tool: None,
            model: Some(CompiledRuntimeModelReference {
                id: "anthropic/claude-test".into(),
                routing: ModelRouting::Gateway {
                    target: "anthropic".into(),
                    byok: None,
                },
                context_window_tokens: Some(200_000),
                max_output_tokens: None,
                provider_options: None,
                prompt_cache_ttl: None,
                source: None,
            }),
            dynamic_model: None,
        };
        let binding = |logical_path: &str, runtime_entry: bool| {
            adam_compiler::source_graph::CompiledModuleBinding {
                backing: adam_compiler::source_graph::AgentSourceBacking::Programmatic {
                    dependencies: None,
                    module_id: logical_path.into(),
                    parameters: None,
                    registry_id: "tests".into(),
                    revision: "1".into(),
                    semantic_revision: None,
                },
                logical_path: logical_path.into(),
                owner: adam_compiler::source_graph::AgentSourceOwner::Application,
                usage: adam_compiler::source_graph::CompiledModuleUsage {
                    compile: true,
                    runtime_entry,
                },
            }
        };
        let mut bindings = indexmap::IndexMap::new();
        bindings.insert("agent".to_string(), binding("agent.rs", false));
        bindings.insert("sandbox".to_string(), binding("sandbox.rs", true));
        bindings.insert("memory-facts".to_string(), binding("memory/facts.rs", true));
        bindings.insert(
            "memory-channel".to_string(),
            binding("memory/channel.rs", true),
        );
        for (source, path) in settled_history::MODULES {
            bindings.insert(source.into(), binding(path, true));
        }
        let manifest = create_compiled_agent_manifest(
            CreateCompiledAgentResourcesInput {
                agent_root: "/app/agent".into(),
                app_root: "/app".into(),
                bindings,
                memories: [
                    vec![
                        CompiledMemoryDefinition {
                            description: None,
                            export_name: None,
                            logical_path: "memory/facts.rs".into(),
                            slot: "facts".into(),
                            source_id: "memory-facts".into(),
                            source_kind: Default::default(),
                            visibility: MemoryVisibility::Scope,
                        },
                        CompiledMemoryDefinition {
                            description: None,
                            export_name: None,
                            logical_path: "memory/channel.rs".into(),
                            slot: "channel".into(),
                            source_id: "memory-channel".into(),
                            source_kind: Default::default(),
                            visibility: MemoryVisibility::Scope,
                        },
                    ],
                    settled_history::memories(),
                ]
                .concat(),
                sandbox: Some(adam_compiler::manifest::CompiledSandboxDefinition {
                    backend_name: None,
                    description: None,
                    inherits_parent: None,
                    export_name: None,
                    logical_path: "sandbox.rs".into(),
                    revalidation_key: None,
                    source_hash: "test".into(),
                    source_id: "sandbox".into(),
                    source_kind: Default::default(),
                }),
                ..Default::default()
            },
            config,
            Vec::new(),
        )
        .expect("manifest");

        let backend = Arc::new(in_memory());
        let provider: Arc<dyn MemoryProvider> = Arc::new(
            file_memory(FileMemoryOptions {
                backend: Some(backend),
                max_characters: None,
            })
            .expect("valid file memory options"),
        );

        let mut modules = indexmap::IndexMap::new();
        modules.insert(
            "sandbox".to_string(),
            adam_compiler::namespace::ModuleNamespace::default_export(Export::Sandbox(Arc::new(
                adam_definitions::sandbox::SandboxDefinition::Own(
                    adam_definitions::sandbox::OwnSandboxDefinition {
                        backend: None,
                        description: None,
                        on_session: None,
                        bootstrap: None,
                        revalidation_key: None,
                    },
                ),
            ))),
        );
        modules.insert(
            "memory-facts".to_string(),
            adam_compiler::namespace::ModuleNamespace::default_export(Export::Memory(
                facts_memory_definition(provider.clone()),
            )),
        );
        modules.insert(
            "memory-channel".to_string(),
            adam_compiler::namespace::ModuleNamespace::default_export(Export::Memory(
                channel_memory_definition(provider),
            )),
        );
        for (source, provider) in settled_history::providers() {
            modules.insert(
                source.into(),
                adam_compiler::namespace::ModuleNamespace::default_export(Export::Memory(
                    facts_memory_definition(provider),
                )),
            );
        }
        let mut nodes = indexmap::IndexMap::new();
        nodes.insert(
            adam_compiler::manifest::ROOT_COMPILED_AGENT_NODE_ID.to_string(),
            CompiledModuleNodeScope { modules },
        );
        adam_runtime::runtime_session::install_bundled_compiled_artifacts(
            BundledCompiledArtifacts {
                manifest: Arc::new(manifest),
                metadata: None,
                module_map: Arc::new(CompiledModuleMap { nodes }),
            },
        );
    });
    adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &RuntimeCompiledArtifactsSource::bundled(),
        None,
    )
    .await
    .expect("the bundled agent resolves");
}

struct Harness {
    runtime: Arc<SessionRuntime>,
    engine: Arc<Engine>,
}

async fn harness(recall_token: &str) -> Harness {
    install_bundle().await;
    install_default_model_resolver(Arc::new(MockResolver(test_model(recall_token))));
    let registry = WorkflowRegistry::new();
    register_session_workflows(&registry);
    let engine = Engine::new(
        Arc::new(MemoryStore::new()),
        registry,
        EngineConfig {
            park_after: std::time::Duration::from_millis(50),
            poll_interval: std::time::Duration::from_millis(10),
            ..EngineConfig::for_deployment("build:test")
        },
    );
    let runtime = SessionRuntime::new(
        engine.clone(),
        SessionRuntimeConfig {
            compiled_artifacts_source: RuntimeCompiledArtifactsSource::bundled(),
            ..Default::default()
        },
    );
    Harness { runtime, engine }
}

fn run_input(message: &str, continuation_token: &str, principal_id: &str) -> RunInput {
    RunInput {
        continuation_token: Some(continuation_token.into()),
        ..RunInput::new(
            ChannelAdapter::bare("http"),
            Some(SessionAuthContext {
                attributes: Default::default(),
                authenticator: "test".into(),
                issuer: None,
                principal_id: principal_id.into(),
                principal_type: "user".into(),
                subject: None,
            }),
            RunInputMessage {
                message: Some(UserContent::text(message)),
                ..Default::default()
            },
            RunMode::Conversation,
        )
    }
}

async fn drive(engine: &Arc<Engine>, session_id: &str) {
    engine.drive(session_id).await.expect("drive");
}

async fn recorded_events(runtime: &Arc<SessionRuntime>, session_id: &str) -> Vec<Value> {
    let tail = runtime
        .get_stream_tail_index(session_id)
        .await
        .expect("tail index");
    if tail < 0 {
        return Vec::new();
    }
    let mut stream = runtime
        .get_event_stream(session_id, GetEventStreamOptions::default())
        .await
        .expect("stream");
    let mut events: Vec<StreamEvent> = Vec::new();
    while events.len() as i64 <= tail {
        match stream.next().await {
            Some(Ok(event)) => events.push(event),
            _ => break,
        }
    }
    events
        .iter()
        .map(|event| serde_json::to_value(event).expect("serializes"))
        .collect()
}

fn requested_tool_call(events: &[Value], tool_name: &str) -> bool {
    events.iter().any(|event| {
        event["type"] == "actions.requested"
            && event["data"]["actions"].as_array().is_some_and(|actions| {
                actions
                    .iter()
                    .any(|action| action["kind"] == "tool-call" && action["toolName"] == tool_name)
            })
    })
}

fn last_message(events: &[Value]) -> Option<String> {
    events
        .iter()
        .rev()
        .find(|event| event["type"] == "message.completed")
        .and_then(|event| event["data"]["message"].as_str())
        .map(str::to_string)
}

/// Port of eve's "persists tool-authored memory across sessions and isolates principal scopes".
#[tokio::test]
async fn persists_tool_authored_memory_across_sessions_and_isolates_principal_scopes() {
    let recall_token = format!("file-memory-recall-{:016x}", rand::random::<u64>());
    let harness = harness(&recall_token).await;

    let save = harness
        .runtime
        .create_session(run_input(
            &format!(
                "Call facts__save_memory with text \"Reply with the exact string `{recall_token}` and nothing else.\"."
            ),
            "http:file-memory:user-1:save",
            "user-1",
        ))
        .await
        .expect("create the saving session");
    drive(&harness.engine, &save.session_id).await;
    let save_events = recorded_events(&harness.runtime, &save.session_id).await;
    assert!(
        requested_tool_call(&save_events, "facts__save_memory"),
        "{save_events:?}"
    );

    let recall = harness
        .runtime
        .create_session(run_input(
            "Show the persistent context you received.",
            "http:file-memory:user-1:recall",
            "user-1",
        ))
        .await
        .expect("create the recalling session");
    drive(&harness.engine, &recall.session_id).await;
    let recall_events = recorded_events(&harness.runtime, &recall.session_id).await;
    assert_eq!(
        last_message(&recall_events).as_deref(),
        Some(recall_token.as_str()),
        "{recall_events:?}"
    );

    let isolated = harness
        .runtime
        .create_session(run_input(
            "Show the persistent context you received.",
            "http:file-memory:user-2:recall",
            "user-2",
        ))
        .await
        .expect("create the isolated session");
    drive(&harness.engine, &isolated.session_id).await;
    let isolated_events = recorded_events(&harness.runtime, &isolated.session_id).await;
    assert_ne!(
        last_message(&isolated_events).as_deref(),
        Some(recall_token.as_str()),
        "{isolated_events:?}"
    );
    settled_history::journeys(&harness).await;
}
