//! Actual Queue admission before and after native prompt publication, through SQLite reopen.
use adam_channel::adapter::ChannelAdapter;
use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use adam_compiler::manifest::{
    CompiledAgentCompactionDefinition, CompiledAgentDefinition, CompiledRuntimeModelReference,
    CompiledToolDefinition, CreateCompiledAgentResourcesInput, create_compiled_agent_manifest,
};
use adam_compiler::module_map::{CompiledModuleMap, CompiledModuleNodeScope};
use adam_definitions::agent::{ModelInstance, ModelRouting};
use adam_definitions::approval::{Approval, ApprovalResponseDecision};
use adam_definitions::hook::{HookDefinition, HookEventKey};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_definitions::tool::{ToolDefinition, ToolOutcome};
use adam_model::mock::{MockModel, MockModelRequest, MockModelResponse, MockModelToolCall};
use adam_model::resolve::ModelResolver;
use adam_protocol::{
    AcceptedDeliveryReceipt, ChannelDeliveryMetadata, DeliverPayload, InputResponse, RunMode,
    SendCommand, SessionAuthContext, SessionCapabilities, SessionCommand, SessionCommandResult,
    SessionSendCommandResult, TurnPolicy, UserContent,
};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_session::BundledCompiledArtifacts;
use adam_session::node_step::install_default_model_resolver;
use adam_session::workflow_registry::register_session_workflows;
use adam_session::workflow_runtime::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::{
    Engine, EngineConfig, ExecutionOutcome, SqliteStore, WorkflowRegistry, WorldStore,
};
use futures::StreamExt;
use serde_json::{Value, json};
use std::path::Path;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::sync::Notify;

#[path = "held_request_admission/changed_sign_in.rs"]
mod changed_sign_in;
#[path = "held_request_admission/current_calls.rs"]
mod current_calls;
#[path = "support/drive_limit.rs"]
mod drive_limit;
#[path = "held_request_admission/earlier_speakers.rs"]
mod earlier_speakers;
#[path = "held_request_admission/speakers.rs"]
mod speakers;

const TOKEN: &str = "http:held-request-admission";
#[derive(Default)]
struct Audit {
    models: AtomicUsize,
    effects: Mutex<Vec<Value>>,
    policies: Mutex<Vec<Value>>,
    requests: Mutex<Vec<MockModelRequest>>,
    effect_history: Mutex<Option<(std::sync::Weak<SessionRuntime>, String)>>,
    current_at_effect: Mutex<Vec<Value>>,
    turns: Mutex<Vec<Value>>,
}
#[derive(Default)]
struct Gates {
    /// The first model call asks the person a question instead of calling the guarded tool.
    ask: AtomicBool,
    /// The second model call calls the guarded tool too.
    guard_again: AtomicBool,
    block_model: AtomicBool,
    block_hook: AtomicBool,
    model_entered: Notify,
    model_release: Notify,
    hook_entered: Notify,
    hook_release: Notify,
}
fn actor(id: &str) -> SessionAuthContext {
    serde_json::from_value(json!({"attributes":{"tenant":"held-admission"},"authenticator":"verified-fixture","issuer":"https://issuer.test","principalId":id,"principalType":"user","subject":format!("subject-{id}")})).unwrap()
}
fn schema() -> adam_protocol::JsonObject {
    json!({"type":"object","properties":{},"additionalProperties":false})
        .as_object()
        .unwrap()
        .clone()
}
fn guarded_tool(audit: Arc<Audit>) -> ToolDefinition {
    let effects = audit.clone();
    let mut tool = ToolDefinition::new(
        "Guarded effect",
        schema(),
        Arc::new(move |_, ctx| {
            let effects = effects.clone();
            Box::pin(async move {
                let observe = effects.effect_history.lock().unwrap().clone();
                if let Some((runtime, id)) = observe {
                    let runtime = runtime
                        .upgrade()
                        .expect("effect fixture runtime remains live");
                    let facts = current_calls::facts(&runtime, &id).await;
                    *effects.current_at_effect.lock().unwrap() = facts;
                }
                effects
                    .effects
                    .lock()
                    .unwrap()
                    .push(json!({"caller":ctx.session().auth.current,"call":ctx.call_id()}));
                Ok(ToolOutcome::Value(json!("effect-completed")))
            })
        }),
    );
    tool.approval = Some(Approval::Configured {
        request: Approval::always().request_policy().clone(),
        response: Some(Arc::new(move |ctx| {
            audit.policies.lock().unwrap().push(json!({"requester":ctx.request.principal,"responder":ctx.responder,"requestId":ctx.request.request_id}));
            Box::pin(async move {
                Ok(
                    if ctx.responder.principal_id == "bob" || ctx.responder.principal_id == "alice"
                    {
                        ApprovalResponseDecision::Allowed
                    } else {
                        ApprovalResponseDecision::Rejected {
                            reason: "Use the original reviewer".into(),
                        }
                    },
                )
            })
        })),
    });
    tool
}
fn prompt_hook(audit: Arc<Audit>, gates: Arc<Gates>) -> HookDefinition {
    let mut hook = HookDefinition::default();
    hook.events.insert(
        HookEventKey::Event("turn.started"),
        Arc::new(move |_, ctx| {
            let caller = json!(ctx.session.session().auth.current);
            audit.turns.lock().unwrap().push(caller);
            Box::pin(async { Ok(()) })
        }),
    );
    hook.events.insert(
        HookEventKey::Event("input.requested"),
        Arc::new(move |_, _| {
            let gates = gates.clone();
            Box::pin(async move {
                if gates.block_hook.load(Ordering::SeqCst) {
                    gates.hook_entered.notify_one();
                    gates.hook_release.notified().await;
                }
                Ok(())
            })
        }),
    );
    hook
}
struct MockResolver(MockModel);
impl ModelResolver for MockResolver {
    fn resolve(
        &self,
        _: &adam_context::keys::RuntimeModelReference,
        _: Option<&ModelInstance>,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let m = self.0.clone();
        Box::pin(async move { Ok(Arc::new(m) as adam_model::SharedModel) })
    }
    fn resolve_id(
        &self,
        _: &str,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let m = self.0.clone();
        Box::pin(async move { Ok(Arc::new(m) as adam_model::SharedModel) })
    }
}
fn model(audit: Arc<Audit>, gates: Arc<Gates>) -> MockModel {
    MockModel::respond_async(move |request| {
        let audit = audit.clone();
        let gates = gates.clone();
        Box::pin(async move {
            let index = audit.models.fetch_add(1, Ordering::SeqCst);
            audit.requests.lock().unwrap().push(request);
            if index == 0 || (index == 1 && gates.guard_again.load(Ordering::SeqCst)) {
                if index == 0 && gates.block_model.load(Ordering::SeqCst) {
                    gates.model_entered.notify_one();
                    gates.model_release.notified().await;
                }
                let call = if gates.ask.load(Ordering::SeqCst) {
                    MockModelToolCall::new(
                        "ask_question",
                        json!({"prompt":"Go on?","options":[{"id":"yes","label":"Yes"},{"id":"no","label":"No"}]}),
                    )
                } else {
                    MockModelToolCall::new("guarded", json!({}))
                };
                Ok(MockModelResponse {
                    tool_calls: vec![MockModelToolCall {
                        id: Some(
                            if index == 0 {
                                "call-guarded"
                            } else {
                                "call-guarded-again"
                            }
                            .into(),
                        ),
                        ..call
                    }],
                    ..Default::default()
                })
            } else {
                Ok(MockModelResponse::from("continued safely"))
            }
        })
    })
}
async fn install_bundle(audit: Arc<Audit>, gates: Arc<Gates>) {
    {
        let config = CompiledAgentDefinition {
            has_approval: false,
            build: None,
            compaction: CompiledAgentCompactionDefinition::default(),
            default_tools: Some(false),
            description: None,
            experimental: None,
            name: "held-request-admission".into(),
            output_schema: None,
            reasoning: None,
            limits: None,
            source: ModuleSourceRef::new("agent", "agent.rs"),
            tool: None,
            model: Some(CompiledRuntimeModelReference {
                id: "approval-caller-mock".into(),
                routing: ModelRouting::Gateway {
                    target: "fixture".into(),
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
        let mut tools = Vec::new();
        let mut tool_modules = indexmap::IndexMap::new();
        {
            let name = "guarded";
            let logical_path = format!("tools/{name}.rs");
            bindings.insert(name.into(), binding(&logical_path, true));
            tools.push(CompiledToolDefinition {
                available_in_subagents: None,
                behavior: None,
                description: name.into(),
                execution: None,
                export_name: None,
                has_execute: true,
                has_model_output_projection: false,
                input_schema: Some(schema()),
                logical_path,
                name: name.into(),
                output_schema: None,
                requires_approval: true,
                source_id: name.into(),
                workflow_program: None,
                web_search_layout: false,
            });
            tool_modules.insert(
                name.into(),
                adam_compiler::namespace::ModuleNamespace::default_export(
                    adam_definitions::Export::Tool(Arc::new(guarded_tool(audit.clone()))),
                ),
            );
        }
        {
            let question = adam_tools::tools::ask_question();
            let logical_path = "tools/ask_question.rs";
            bindings.insert("ask_question".into(), binding(logical_path, true));
            tools.push(CompiledToolDefinition {
                available_in_subagents: None,
                behavior: question.behavior.clone(),
                description: question.description.clone(),
                execution: None,
                export_name: None,
                has_execute: false,
                has_model_output_projection: false,
                input_schema: Some(adam_tools::tools::ask_question_input_schema()),
                logical_path: logical_path.into(),
                name: "ask_question".into(),
                output_schema: None,
                requires_approval: false,
                source_id: "ask_question".into(),
                workflow_program: None,
                web_search_layout: false,
            });
            tool_modules.insert(
                "ask_question".into(),
                adam_compiler::namespace::ModuleNamespace::default_export(
                    adam_definitions::Export::Tool(Arc::new(question)),
                ),
            );
        }
        bindings.insert("held-hook".into(), binding("hooks/held.rs", true));
        tool_modules.insert(
            "held-hook".into(),
            adam_compiler::namespace::ModuleNamespace::default_export(
                adam_definitions::Export::Hook(Arc::new(prompt_hook(audit, gates))),
            ),
        );
        let manifest = create_compiled_agent_manifest(
            CreateCompiledAgentResourcesInput {
                agent_root: "/app/agent".into(),
                app_root: "/app".into(),
                bindings,
                tools,
                hooks: vec![adam_compiler::manifest::CompiledHookDefinition {
                    event_names: vec!["input.requested".into(), "turn.started".into()],
                    export_name: None,
                    logical_path: "hooks/held.rs".into(),
                    slug: "held".into(),
                    source_id: "held-hook".into(),
                    source_kind: Default::default(),
                }],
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
        let mut modules = tool_modules;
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
    }
    adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &RuntimeCompiledArtifactsSource::bundled(),
        None,
    )
    .await
    .expect("the bundled agent resolves");
}

struct Fixture {
    runtime: Arc<SessionRuntime>,
    engine: Arc<Engine>,
    store: Arc<SqliteStore>,
}
impl Fixture {
    async fn open(path: &Path) -> Self {
        let store = Arc::new(SqliteStore::open(path).await.unwrap());
        Self::over(store.clone(), store)
    }
    /// Runs on `world`, which wraps `store`.
    fn over(store: Arc<SqliteStore>, world: Arc<dyn WorldStore>) -> Self {
        let registry = WorkflowRegistry::new();
        register_session_workflows(&registry);
        let engine = Engine::new(
            world,
            registry,
            EngineConfig {
                park_after: Duration::from_millis(20),
                poll_interval: Duration::from_millis(10),
                ..EngineConfig::for_deployment("held-request-admission")
            },
        );
        let runtime = SessionRuntime::new(
            engine.clone(),
            SessionRuntimeConfig {
                compiled_artifacts_source: RuntimeCompiledArtifactsSource::bundled(),
                ..Default::default()
            },
        );
        Self {
            runtime,
            engine,
            store,
        }
    }
    async fn close(self) {
        let Self {
            runtime,
            engine,
            store,
        } = self;
        drop(runtime);
        drop(engine);
        store.pool().close().await;
    }
    async fn start(&self) -> String {
        self.runtime
            .create_session(RunInput {
                continuation_token: Some(TOKEN.into()),
                capabilities: Some(SessionCapabilities {
                    request_input: Some(true),
                }),
                ..RunInput::new(
                    ChannelAdapter::bare("http"),
                    Some(actor("alice")),
                    RunInputMessage {
                        message: Some(UserContent::text("Start protected work")),
                        ..Default::default()
                    },
                    RunMode::Conversation,
                )
            })
            .await
            .unwrap()
            .session_id
    }
    async fn send(
        &self,
        id: &str,
        who: &str,
        source: &str,
        payload: DeliverPayload,
    ) -> AcceptedDeliveryReceipt {
        self.send_signed(id, actor(who), source, payload).await
    }
    async fn send_signed(
        &self,
        id: &str,
        auth: SessionAuthContext,
        source: &str,
        payload: DeliverPayload,
    ) -> AcceptedDeliveryReceipt {
        self.send_as(id, auth, source, Some(TurnPolicy::Queue), payload)
            .await
    }
    async fn send_as(
        &self,
        id: &str,
        auth: SessionAuthContext,
        source: &str,
        turn_policy: Option<TurnPolicy>,
        mut payload: DeliverPayload,
    ) -> AcceptedDeliveryReceipt {
        if let Some(UserContent::Text(text)) = &payload.message {
            adam_protocol::attach_input_text(&mut payload.extra, Some(text));
        }
        let ack = self
            .runtime
            .dispatch_session(
                id,
                SessionCommand::Send(SendCommand {
                    auth: Some(Some(auth)),
                    delivery_id: Some(source.into()),
                    idempotency_key: Some(source.into()),
                    turn_policy,
                    delivery: Some(ChannelDeliveryMetadata {
                        accepted_deployment_id: Some("fixture:held-admission".into()),
                        channel_kind: "http".into(),
                        channel_name: "fixture".into(),
                        delivery_id: source.into(),
                        request_id: Some(format!("request-{source}")),
                        request_trace_context: None,
                    }),
                    payload,
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
        let SessionCommandResult::Send(SessionSendCommandResult::Accepted {
            session_id,
            receipt: Some(receipt),
            ..
        }) = ack
        else {
            panic!("actual native inbox must ACK delivery: {ack:?}")
        };
        assert_eq!(session_id, id);
        assert!(receipt.belongs_to(id));
        receipt
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "bounded host-side stream wait outside durable workflow bodies"
    )]
    async fn events(&self, id: &str) -> Vec<Value> {
        tokio::time::timeout(Duration::from_secs(5), async {
            self.runtime
                .get_event_snapshot(id, Default::default())
                .await
                .unwrap()
                .map(|event| serde_json::to_value(event.unwrap()).unwrap())
                .collect()
                .await
        })
        .await
        .expect("bounded native snapshot")
    }
}
#[expect(
    clippy::disallowed_methods,
    reason = "bounded host-side drive wait outside durable workflow bodies"
)]
async fn drive(engine: Arc<Engine>, id: String) {
    let outcome = tokio::time::timeout(crate::drive_limit::DRIVE_LIMIT, engine.drive(&id))
        .await
        .expect("bounded owning drive")
        .unwrap();
    assert!(
        matches!(outcome, ExecutionOutcome::Parked { .. }),
        "conversation remains usable: {outcome:?}"
    );
}
#[expect(
    clippy::disallowed_methods,
    reason = "bounded host-side gate wait outside durable workflow bodies"
)]
async fn reached(gate: &Notify) {
    tokio::time::timeout(crate::drive_limit::DRIVE_LIMIT, gate.notified())
        .await
        .expect("native gate reached");
}
#[expect(
    clippy::disallowed_methods,
    reason = "bounded host-side task join outside durable workflow bodies"
)]
async fn joined(owner: tokio::task::JoinHandle<()>) {
    tokio::time::timeout(crate::drive_limit::DRIVE_LIMIT, owner)
        .await
        .expect("owning drive released")
        .unwrap();
}
fn prompt(events: &[Value]) -> String {
    let requests: Vec<_> = events
        .iter()
        .filter(|e| e["type"] == "input.requested")
        .flat_map(|e| e["data"]["requests"].as_array().unwrap())
        .collect();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0]["action"]["callId"], "call-guarded");
    requests[0]["requestId"].as_str().unwrap().into()
}
fn assert_untouched(audit: &Audit) {
    assert_eq!(audit.models.load(Ordering::SeqCst), 1);
    assert!(audit.effects.lock().unwrap().is_empty());
    assert!(audit.policies.lock().unwrap().is_empty());
}
fn assert_decision(
    audit: &Audit,
    events: &[Value],
    who: &str,
    receipt: Option<&AcceptedDeliveryReceipt>,
) {
    let policies = audit.policies.lock().unwrap();
    assert_eq!(
        policies.len(),
        1,
        "native event types: {:?}",
        events
            .iter()
            .map(|event| &event["type"])
            .collect::<Vec<_>>()
    );
    assert_eq!(policies[0]["requester"], json!(actor("alice")));
    assert_eq!(policies[0]["responder"], json!(actor(who)));
    drop(policies);
    let effects = audit.effects.lock().unwrap();
    assert_eq!(effects.len(), 1);
    assert_eq!(effects[0]["caller"], json!(actor("alice")));
    drop(effects);
    let settled: Vec<_> = events
        .iter()
        .filter(|e| e["type"] == "approval.settled")
        .collect();
    assert_eq!(settled.len(), 1);
    match receipt {
        Some(receipt) => assert_eq!(settled[0]["data"]["decidingReceiptId"], receipt.receipt_id),
        // The inbox ACK establishes timing. Raw local matching does not grant the separate
        // optional structured-answer receipt capability from that acknowledgement.
        None => assert!(settled[0]["data"]["decidingReceiptId"].is_null()),
    }
}

#[tokio::test]
async fn actual_queue_admissions_distinguish_unpublished_and_visible_held_requests_across_sqlite() {
    let audit = Arc::new(Audit::default());
    let gates = Arc::new(Gates::default());
    install_default_model_resolver(Arc::new(MockResolver(model(audit.clone(), gates.clone()))));
    install_bundle(audit.clone(), gates.clone()).await;
    current_calls::check(audit.clone(), gates.clone()).await;
    speakers::check(audit.clone(), gates.clone()).await;
    earlier_speakers::check(audit.clone(), gates.clone()).await;
    changed_sign_in::check(audit.clone(), gates.clone()).await;
    for scenario in ["before-prompt-cold", "published-steer", "published-approve"] {
        eprintln!("held admission scenario: {scenario}");
        audit.models.store(0, Ordering::SeqCst);
        audit.effects.lock().unwrap().clear();
        audit.policies.lock().unwrap().clear();
        audit.requests.lock().unwrap().clear();
        gates
            .block_model
            .store(scenario == "before-prompt-cold", Ordering::SeqCst);
        gates
            .block_hook
            .store(scenario != "before-prompt-cold", Ordering::SeqCst);
        let directory = tempfile::tempdir().unwrap();
        let database = directory.path().join("held.sqlite");
        let fixture = Fixture::open(&database).await;
        let id = fixture.start().await;
        let owner = tokio::spawn(drive(fixture.engine.clone(), id.clone()));
        if scenario == "before-prompt-cold" {
            reached(&gates.model_entered).await;
            assert!(
                !fixture
                    .events(&id)
                    .await
                    .iter()
                    .any(|e| e["type"] == "input.requested")
            );
            let early_receipt = fixture
                .send(
                    &id,
                    "alice",
                    "before-display",
                    DeliverPayload {
                        message: Some("approve".into()),
                        context: Some(vec!["before-display-context".into()]),
                        ..Default::default()
                    },
                )
                .await;
            assert!(early_receipt.belongs_to(&id));
            assert_untouched(&audit);
            assert!(
                !fixture
                    .events(&id)
                    .await
                    .iter()
                    .any(|e| e["type"] == "input.requested")
            );
            gates.model_release.notify_one();
            joined(owner).await;
            let before = fixture.events(&id).await;
            let request = prompt(&before);
            assert_untouched(&audit);
            fixture.close().await;
            let fixture = Fixture::open(&database).await;
            assert_eq!(
                fixture.events(&id).await,
                before,
                "cold reopen neither replays nor hides publication"
            );
            assert_untouched(&audit);
            let payload = DeliverPayload {
                input_responses: Some(vec![InputResponse {
                    request_id: request,
                    option_id: Some("approve".into()),
                    text: None,
                }]),
                ..Default::default()
            };
            let deciding = fixture
                .send(&id, "bob", "bob-decides", payload.clone())
                .await;
            drive(fixture.engine.clone(), id.clone()).await;
            let after = fixture.events(&id).await;
            assert_decision(&audit, &after, "bob", Some(&deciding));
            {
                let requests = audit.requests.lock().unwrap();
                assert_eq!(
                    requests
                        .iter()
                        .filter(|r| r.last_user_message.as_deref() == Some("approve"))
                        .count(),
                    1,
                    "earlier Queue text is a later ordinary turn exactly once"
                );
                let ordinary = requests
                    .iter()
                    .find(|r| r.last_user_message.as_deref() == Some("approve"))
                    .unwrap();
                assert_eq!(
                    ordinary
                        .messages
                        .iter()
                        .map(|m| m.text.matches("before-display-context").count())
                        .sum::<usize>(),
                    1
                );
            }
            assert_eq!(
                after
                    .iter()
                    .filter(|e| e["type"] == "turn.started"
                        && e["meta"]["deliveryIds"]
                            .as_array()
                            .is_some_and(|ids| ids.contains(&json!("before-display"))))
                    .count(),
                1,
                "ordinary delivery keeps original source metadata"
            );
            let model_requests = audit.requests.lock().unwrap().len();
            let replay = fixture.send(&id, "bob", "bob-decides", payload).await;
            assert!(replay.belongs_to(&id));
            assert_eq!(
                replay.receipt_id, deciding.receipt_id,
                "the same idempotency key reuses its original native acceptance"
            );
            drive(fixture.engine.clone(), id.clone()).await;
            assert_decision(&audit, &fixture.events(&id).await, "bob", Some(&deciding));
            assert_eq!(audit.requests.lock().unwrap().len(), model_requests);
            fixture.close().await;
        } else {
            reached(&gates.hook_entered).await;
            let visible = fixture.events(&id).await;
            let _request = prompt(&visible);
            assert_untouched(&audit);
            let text = if scenario == "published-steer" {
                "Drop the pending tool and answer this correction"
            } else {
                "approve"
            };
            let _receipt = fixture
                .send(
                    &id,
                    "alice",
                    scenario,
                    DeliverPayload {
                        message: Some(text.into()),
                        ..Default::default()
                    },
                )
                .await;
            assert_untouched(&audit);
            assert!(
                !fixture
                    .events(&id)
                    .await
                    .iter()
                    .any(|e| e["type"] == "approval.settled")
            );
            gates.hook_release.notify_one();
            joined(owner).await;
            drive(fixture.engine.clone(), id.clone()).await;
            let after = fixture.events(&id).await;
            if scenario == "published-approve" {
                assert_decision(&audit, &after, "alice", None);
            } else {
                assert!(audit.effects.lock().unwrap().is_empty());
                assert!(audit.policies.lock().unwrap().is_empty());
                assert!(after.iter().any(|e| {
                    e["type"] == "input.resolved"
                        && e["data"]["resolutions"]
                            .as_array()
                            .is_some_and(|rs| rs.iter().any(|r| r["outcome"] == "ignored"))
                }));
                assert_eq!(
                    audit
                        .requests
                        .lock()
                        .unwrap()
                        .iter()
                        .filter(|r| r.last_user_message.as_deref() == Some(text))
                        .count(),
                    1,
                    "accepted correction reaches one actual model call"
                );
            }
            assert_eq!(
                after
                    .iter()
                    .filter(|e| e["type"] == "input.requested")
                    .count(),
                1
            );
            fixture.close().await;
        }
    }
}
