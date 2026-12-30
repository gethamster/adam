//! `execution/session/entry.integration.test.ts` cases that assert on what the model said.
//!
//! `session_runtime.rs` ports the rest of the file; its tests install different mock models on
//! the process-global default resolver in parallel, so none of them may depend on the reply
//! text. This binary installs exactly one responder for every test — eve's test model: echo the
//! last user message, and answer a `final_output` tool (a turn output schema) with
//! `{ count: 1, title: "structured-output" }` — so these cases can assert on content.
//!
//! Ported on `adam-test-runtime` instead (`crates/adam-test-runtime/tests/session_entry.rs`):
//! "returns agent-declared structured output in task mode" (the compiled bundle is
//! process-global here, and an agent-level output schema would apply to every test of the
//! binary) and the subagent run's `$eve.trigger` (the `subagent` adapter is `adam-subagents`').

#[path = "support/drive_limit.rs"]
mod drive_limit;
#[path = "session_entry_integration/invocations.rs"]
mod invocations;

#[path = "session_entry_integration/schedules.rs"]
mod schedules;

#[path = "session_entry_integration/failures.rs"]
mod failures;

#[path = "session_entry_integration/imported_history.rs"]
mod imported_history;

#[path = "session_entry_integration/adapted_consumption.rs"]
mod adapted_consumption;

#[path = "session_entry_integration/current_work.rs"]
mod current_work;

use std::sync::Arc;

use adam_channel::adapter::ChannelAdapter;
use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use adam_compiler::manifest::{
    CompiledAgentCompactionDefinition, CompiledAgentDefinition, CompiledRuntimeModelReference,
    CreateCompiledAgentResourcesInput, create_compiled_agent_manifest,
};
use adam_compiler::module_map::{CompiledModuleMap, CompiledModuleNodeScope};
use adam_definitions::agent::{ModelInstance, ModelRouting};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_model::mock::{MockModel, MockModelRequest, MockModelResponse, MockModelToolCall};
use adam_model::resolve::ModelResolver;
use adam_protocol::inbox::session_inbox_hook_token;
use adam_protocol::{
    ChannelDeliveryMetadata, DeliverPayload, GetEventStreamOptions, ResetCommand, RunMode,
    SendCommand, SessionCommand, SessionCommandResult, SessionParent, SessionSendCommandResult,
    SessionTurn, StreamEvent, UserContent,
};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_session::BundledCompiledArtifacts;
use adam_session::node_step::install_default_model_resolver;
use adam_session::workflow_registry::register_session_workflows;
use adam_session::workflow_runtime::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::{Engine, EngineConfig, MemoryStore, WorkflowRegistry};
use futures::StreamExt;
use serde_json::{Value, json};

/// eve's `createTestRuntime` model.
fn test_model() -> MockModel {
    MockModel::respond(|request: MockModelRequest| {
        // The mock's authored-user view filters ContextInstruction; inspect the full provider prompt.
        let scheduled_history: Vec<_> = request
            .messages
            .iter()
            .filter(|m| {
                [
                    "scheduled prior user",
                    "scheduled prior assistant",
                    "scheduled caller context",
                    "report",
                ]
                .contains(&m.text.as_str())
            })
            .map(|m| (m.role.as_str(), m.text.as_str()))
            .collect();
        let has_report_context = scheduled_history
            == [
                ("user", "scheduled prior user"),
                ("assistant", "scheduled prior assistant"),
                ("user", "scheduled caller context"),
                ("user", "report"),
            ]
            && request
                .messages
                .iter()
                .any(|message| message.role == "user" && message.text == "report")
            && request.messages.iter().any(|message| {
                message.role == "user" && message.text.contains("scheduled caller context")
            });
        if request.last_user_message.as_deref() == Some("__verify_imported_history__") {
            let selected: Vec<_> = request
                .messages
                .iter()
                .filter(|m| {
                    [
                        "seed-user",
                        "seed-assistant",
                        "seed-context",
                        "later-user",
                        "__verify_imported_history__",
                    ]
                    .contains(&m.text.as_str())
                })
                .map(|m| (m.role.as_str(), m.text.as_str()))
                .collect();
            let expected = [
                ("user", "seed-user"),
                ("assistant", "seed-assistant"),
                ("user", "seed-context"),
                ("user", "__verify_imported_history__"),
            ];
            let later = [
                ("user", "seed-user"),
                ("assistant", "seed-assistant"),
                ("user", "seed-context"),
                ("user", "__verify_imported_history__"),
                ("user", "later-user"),
                ("user", "__verify_imported_history__"),
            ];
            return MockModelResponse::from(if selected == expected || selected == later {
                "native-history-verified"
            } else {
                "native-history-mismatch"
            });
        }
        if request.last_user_message.as_deref() == Some("__native_missing_output__") {
            return MockModelResponse::from("A plain reply cannot fulfill the requested schema.");
        }
        if request.tools.iter().any(|tool| tool.name == "final_output") {
            return MockModelResponse {
                text: None,
                tool_calls: vec![MockModelToolCall {
                    name: "final_output".into(),
                    input: Some(
                        json!({"count":1,"title":if has_report_context {"context-verified-output"} else {"structured-output"}}),
                    ),
                    id: None,
                }],
                usage: None,
            };
        }
        MockModelResponse::from(format!(
            "You said: {}",
            request.last_user_message.unwrap_or_default()
        ))
    })
}

/// Preserve typed errors at the real provider boundary instead of MockModel's opaque responder-error boundary.
struct FixtureModel(MockModel);
impl adam_model::LanguageModel for FixtureModel {
    fn provider(&self) -> &str {
        adam_model::LanguageModel::provider(&self.0)
    }
    fn model_id(&self) -> &str {
        adam_model::LanguageModel::model_id(&self.0)
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn stream(
        &self,
        request: adam_model::ModelRequest,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::ModelStream>> {
        Box::pin(async move {
            let mock = adam_model::mock::create_mock_request(&request);
            if mock
                .user_messages
                .iter()
                .any(|message| message == "__native_model_hold__")
            {
                return futures::future::pending().await;
            }
            if mock
                .user_messages
                .iter()
                .any(|message| message == "__native_model_failure__")
                && mock.last_user_message.as_deref() != Some("healthy after failed turn")
            {
                return Err(adam_model::ModelError::ApiCall {
                    retryable: Some(false),
                    provider: "mock".into(),
                    status: 400,
                    message: "Deterministic native contract failure".into(),
                    body: String::new(),
                    data: None,
                });
            }
            if mock
                .user_messages
                .iter()
                .any(|message| message == "__native_retry_failure__")
            {
                static CALLS: std::sync::atomic::AtomicUsize =
                    std::sync::atomic::AtomicUsize::new(0);
                let first = CALLS.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0;
                if first {
                    return Err(adam_model::ModelError::ApiCall {
                        retryable: Some(true),
                        provider: "mock".into(),
                        status: 503,
                        message: "Native retry fixture".into(),
                        body: String::new(),
                        data: None,
                    });
                }
                let model = MockModel::respond(|_| MockModelResponse::from("retry recovered"));
                return adam_model::LanguageModel::stream(&model, request).await;
            }
            adam_model::LanguageModel::stream(&self.0, request).await
        })
    }
}

struct MockResolver(MockModel);

impl ModelResolver for MockResolver {
    fn resolve(
        &self,
        _reference: &adam_context::keys::RuntimeModelReference,
        _instance: Option<&ModelInstance>,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(Arc::new(FixtureModel(model)) as adam_model::SharedModel) })
    }
    fn resolve_id(
        &self,
        _id: &str,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(Arc::new(FixtureModel(model)) as adam_model::SharedModel) })
    }
}

/// Installs a single-agent bundle once per process and resolves it before any session starts
/// (see `session_runtime.rs`'s `install_bundle` for why both halves matter).
async fn install_bundle() {
    static INSTALLED: std::sync::Once = std::sync::Once::new();
    INSTALLED.call_once(|| {
        adapted_consumption::register_adapter();
        let config = CompiledAgentDefinition {
            has_approval: false,
            build: None,
            compaction: CompiledAgentCompactionDefinition::default(),
            default_tools: Some(false),
            description: None,
            experimental: None,
            name: "workflow-entry".into(),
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
        let manifest = create_compiled_agent_manifest(
            CreateCompiledAgentResourcesInput {
                agent_root: "/app/agent".into(),
                app_root: "/app".into(),
                bindings,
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
        let mut modules = indexmap::IndexMap::new();
        modules.insert(
            "sandbox".to_string(),
            adam_compiler::namespace::ModuleNamespace::default_export(
                adam_definitions::Export::Sandbox(Arc::new(
                    adam_definitions::sandbox::SandboxDefinition::Own(
                        adam_definitions::sandbox::OwnSandboxDefinition {
                            backend: None,
                            description: None,
                            on_session: None,
                            bootstrap: None,
                            revalidation_key: None,
                        },
                    ),
                )),
            ),
        );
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

async fn harness() -> Harness {
    install_bundle().await;
    install_default_model_resolver(Arc::new(MockResolver(test_model())));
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

fn run_input(message: &str, continuation_token: &str) -> RunInput {
    RunInput {
        continuation_token: Some(continuation_token.into()),
        ..RunInput::new(
            ChannelAdapter::bare("http"),
            None,
            RunInputMessage {
                message: Some(UserContent::text(message)),
                ..Default::default()
            },
            RunMode::Conversation,
        )
    }
}

async fn drive(engine: &Arc<Engine>, session_id: &str) {
    // Keep the generic native driver future off this fixture's default test stack.
    Box::pin(engine.drive(session_id)).await.expect("drive");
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

fn said(turn: &[Value], text: &str) -> bool {
    turn.iter().any(|event| {
        event["type"] == "message.completed"
            && event["data"]["message"]
                .as_str()
                .is_some_and(|message| message.contains(text))
    })
}

async fn owner_of(engine: &Arc<Engine>, token: &str) -> Option<String> {
    engine
        .get_hook_by_token(&session_inbox_hook_token(token))
        .await
        .ok()
        .map(|hook| hook.run_id)
}

#[tokio::test]
async fn parks_in_conversation_mode_and_resumes_via_runtime_delivery() {
    let harness = harness().await;
    let continuation_token = "http:workflow-entry-conversation";
    let handle = harness
        .runtime
        .create_session(run_input("hello there", continuation_token))
        .await
        .expect("create session");
    drive(&harness.engine, &handle.session_id).await;
    assert_eq!(
        owner_of(&harness.engine, continuation_token).await,
        Some(handle.session_id.clone())
    );

    let first = recorded_events(&harness.runtime, &handle.session_id).await;
    let waiting = first.last().expect("events");
    assert_eq!(waiting["type"], "session.waiting");
    assert_eq!(
        waiting["data"]["continuationToken"],
        json!("workflow-entry-conversation"),
        "{waiting}"
    );
    assert!(first.iter().all(|event| event["meta"]["at"].is_string()));
    assert!(said(&first, "hello there"));

    let result = harness
        .runtime
        .dispatch_continuation(
            continuation_token,
            SessionCommand::Send(SendCommand {
                delivery: Some(ChannelDeliveryMetadata {
                    accepted_deployment_id: None,
                    channel_kind: "http".into(),
                    channel_name: "test".into(),
                    delivery_id: "delivery-followup".into(),
                    request_id: None,
                    request_trace_context: None,
                }),
                payload: DeliverPayload {
                    message: Some(UserContent::text("follow up")),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await
        .expect("dispatch");
    assert!(
        matches!(
            &result,
            SessionCommandResult::Send(SessionSendCommandResult::Accepted { session_id, .. })
                if *session_id == handle.session_id
        ),
        "{result:?}"
    );
    drive(&harness.engine, &handle.session_id).await;
    let all = recorded_events(&harness.runtime, &handle.session_id).await;
    let second = &all[first.len()..];
    assert_eq!(
        second.last().map(|event| event["type"].clone()),
        Some(json!("session.waiting"))
    );
    assert!(second.iter().all(|event| event["meta"]["at"].is_string()));
    assert!(
        second.iter().all(|event| event["meta"]["deliveryIds"]
            .as_array()
            .is_some_and(|ids| ids.contains(&json!("delivery-followup")))),
        "{second:?}"
    );
    assert!(said(second, "follow up"));

    // A reset answers once the retiring session released its inbox, so the session has to run
    // while the dispatch is pending.
    let dispatch = tokio::spawn({
        let runtime = harness.runtime.clone();
        let session_id = handle.session_id.clone();
        async move {
            runtime
                .dispatch_session(
                    &session_id,
                    SessionCommand::Reset(ResetCommand {
                        reason: Some("Test step inventory".into()),
                    }),
                )
                .await
        }
    });
    for _ in 0..200 {
        if dispatch.is_finished() {
            break;
        }
        drive(&harness.engine, &handle.session_id).await;
        // The harness engine runs on the wall clock.
        #[allow(clippy::disallowed_methods)]
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    dispatch.await.expect("join").expect("reset");
    let run = harness
        .engine
        .store()
        .get_run_metadata(&handle.session_id)
        .await
        .expect("retained run metadata");
    assert_eq!(run.status, adam_workflow::RunStatus::Completed);
    assert!(run.expired_at.is_some());
    assert!(matches!(
        harness.engine.store().get_run(&handle.session_id).await,
        Err(adam_workflow::WorldError::RunExpired(id)) if id == handle.session_id
    ));
}

#[tokio::test]
async fn exits_a_competing_continuation_owner_before_its_first_turn() {
    let harness = harness().await;
    let continuation_token = "http:workflow-entry-hook-owner";
    let owner = harness
        .runtime
        .create_session(run_input("owner message", continuation_token))
        .await
        .expect("owner");
    drive(&harness.engine, &owner.session_id).await;
    let first = recorded_events(&harness.runtime, &owner.session_id).await;
    assert_eq!(
        first.last().map(|event| event["type"].clone()),
        Some(json!("session.waiting"))
    );

    let mut contender_input = run_input("contending message", continuation_token);
    contender_input.continuation_conflict_command = Some(SendCommand {
        payload: DeliverPayload {
            message: Some(UserContent::text("contending message")),
            ..Default::default()
        },
        ..Default::default()
    });
    // The runtime may route the contender straight to the owner; either way the owner answers.
    let contender = harness
        .runtime
        .create_session(contender_input)
        .await
        .expect("contender");
    if contender.session_id != owner.session_id {
        drive(&harness.engine, &contender.session_id).await;
        let run = harness
            .engine
            .store()
            .get_run(&contender.session_id)
            .await
            .expect("contender run");
        assert_eq!(run.status, adam_workflow::RunStatus::Completed);
        assert_eq!(run.output, Some(json!({ "output": "" })));
    }
    drive(&harness.engine, &owner.session_id).await;
    let all = recorded_events(&harness.runtime, &owner.session_id).await;
    let follow_up = &all[first.len()..];
    assert_eq!(
        follow_up.last().map(|event| event["type"].clone()),
        Some(json!("session.waiting"))
    );
    assert!(said(follow_up, "contending message"), "{follow_up:?}");
    assert_eq!(
        owner_of(&harness.engine, continuation_token).await,
        Some(owner.session_id.clone())
    );
}

#[tokio::test]
async fn emits_completed_structured_results_for_a_conversation_turn_output_schema() {
    let harness = harness().await;
    let continuation_token = "http:workflow-entry-output-schema";
    let mut input = run_input("summarize this", continuation_token);
    input.input.output_schema = Some(
        serde_json::from_value(json!({
            "properties": {
                "count": { "type": "integer" },
                "title": { "type": "string" },
            },
            "required": ["title", "count"],
            "type": "object",
        }))
        .unwrap(),
    );
    let handle = harness
        .runtime
        .create_session(input)
        .await
        .expect("create session");
    drive(&harness.engine, &handle.session_id).await;
    let first = recorded_events(&harness.runtime, &handle.session_id).await;
    let results: Vec<&Value> = first
        .iter()
        .filter(|event| event["type"] == "result.completed")
        .collect();
    assert_eq!(results.len(), 1, "{first:?}");
    assert_eq!(
        results[0]["data"]["result"],
        json!({ "count": 1, "title": "structured-output" })
    );
    assert_eq!(
        first.last().map(|event| event["type"].clone()),
        Some(json!("session.waiting"))
    );

    harness
        .engine
        .resume_hook(
            &session_inbox_hook_token(continuation_token),
            json!({
                "kind": "send",
                "payload": { "message": "follow up without structured output" },
            }),
        )
        .await
        .expect("follow up");
    drive(&harness.engine, &handle.session_id).await;
    let all = recorded_events(&harness.runtime, &handle.session_id).await;
    let second = &all[first.len()..];
    assert!(
        !second
            .iter()
            .any(|event| event["type"] == "result.completed"),
        "{second:?}"
    );
    assert_eq!(
        second.last().map(|event| event["type"].clone()),
        Some(json!("session.waiting"))
    );
}

#[tokio::test]
async fn emits_parent_lineage_onto_a_subagent_workflow_run() {
    let harness = harness().await;
    let mut input = RunInput {
        continuation_token: Some("subagent:parent-session:call-subagent-1".into()),
        parent: Some(SessionParent {
            call_id: "call-subagent-1".into(),
            root_session_id: "root-session".into(),
            session_id: "parent-session".into(),
            turn: SessionTurn {
                id: "turn-parent".into(),
                sequence: 2,
            },
        }),
        // The `subagent` adapter itself is registered by `adam-subagents`; the run's channel
        // identity comes from the inherited conversation context.
        ..RunInput::new(
            ChannelAdapter::bare("http"),
            None,
            RunInputMessage {
                message: Some(UserContent::text("subagent tag round-trip")),
                ..Default::default()
            },
            RunMode::Task,
        )
    };
    input.audience_auth = Some(None);
    input.inherited_conversation = Some(adam_protocol::ConversationContext {
        channel: adam_protocol::ConversationChannel {
            kind: adam_protocol::InstrumentationChannelKind::normalize(Some("subagent")),
            name: None,
        },
        audience: adam_protocol::ChannelAudience::Public,
        mode: RunMode::Task,
        environment: adam_protocol::ConversationEnvironment::Production,
        principal_type: "anonymous".into(),
    });
    let handle = harness
        .runtime
        .create_session(input)
        .await
        .expect("create session");
    drive(&harness.engine, &handle.session_id).await;
    let run = harness
        .engine
        .store()
        .get_run(&handle.session_id)
        .await
        .expect("run");
    let events = recorded_events(&harness.runtime, &handle.session_id).await;
    assert_eq!(
        run.status,
        adam_workflow::RunStatus::Completed,
        "{:?}",
        events.last()
    );
    assert!(
        run.output
            .as_ref()
            .and_then(|output| output["output"].as_str())
            .is_some_and(|output| output.contains("subagent tag round-trip")),
        "{:?}",
        run.output
    );
    let attributes = run.attributes;
    let attribute = |key: &str| attributes.get(key).map(String::as_str);
    assert_eq!(attribute("$eve.type"), Some("subagent"), "{attributes:?}");
    assert_eq!(attribute("$eve.is_trace_content_visible"), Some("true"));
    assert_eq!(attribute("$eve.parent"), Some("parent-session"));
    assert_eq!(attribute("$eve.parent_call"), Some("call-subagent-1"));
    assert_eq!(attribute("$eve.parent_turn"), Some("turn-parent"));
    assert_eq!(attribute("$eve.root"), Some("root-session"));
    // `$eve.trigger` is the run's adapter kind; eve's run uses the `subagent` adapter, which
    // `adam-subagents` registers (and this crate cannot depend on), so this run triggers as
    // `http`; `adam-test-runtime/tests/session_entry.rs` asserts the `subagent` trigger.
    assert_eq!(attribute("$eve.trigger"), Some("http"));
}
