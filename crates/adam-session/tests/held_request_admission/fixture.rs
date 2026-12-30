//! One agent with a guarded tool and a question, its gates and its audit, over a SQLite database.
#![allow(dead_code)]

pub(crate) use adam_channel::adapter::ChannelAdapter;
pub(crate) use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
pub(crate) use adam_compiler::manifest::{
    CompiledAgentCompactionDefinition, CompiledAgentDefinition, CompiledRuntimeModelReference,
    CompiledToolDefinition, CreateCompiledAgentResourcesInput, create_compiled_agent_manifest,
};
pub(crate) use adam_compiler::module_map::{CompiledModuleMap, CompiledModuleNodeScope};
pub(crate) use adam_definitions::agent::{ModelInstance, ModelRouting};
pub(crate) use adam_definitions::approval::{Approval, ApprovalResponseDecision};
pub(crate) use adam_definitions::hook::{HookDefinition, HookEventKey};
pub(crate) use adam_definitions::source_ref::ModuleSourceRef;
pub(crate) use adam_definitions::tool::{ToolDefinition, ToolOutcome};
pub(crate) use adam_model::mock::{
    MockModel, MockModelRequest, MockModelResponse, MockModelToolCall,
};
pub(crate) use adam_model::resolve::ModelResolver;
pub(crate) use adam_protocol::{
    AcceptedDeliveryReceipt, ChannelDeliveryMetadata, DeliverPayload, InputResponse, RunMode,
    SendCommand, SessionAuthContext, SessionCapabilities, SessionCommand, SessionCommandResult,
    SessionSendCommandResult, TurnPolicy, UserContent,
};
pub(crate) use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
pub(crate) use adam_runtime::runtime_session::BundledCompiledArtifacts;
pub(crate) use adam_session::node_step::install_default_model_resolver;
pub(crate) use adam_session::workflow_registry::register_session_workflows;
pub(crate) use adam_session::workflow_runtime::{SessionRuntime, SessionRuntimeConfig};
pub(crate) use adam_workflow::{
    Engine, EngineConfig, ExecutionOutcome, SqliteStore, WorkflowRegistry, WorldStore,
};
pub(crate) use futures::StreamExt;
pub(crate) use serde_json::{Value, json};
pub(crate) use std::path::Path;
pub(crate) use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
pub(crate) use std::time::Duration;
pub(crate) use tokio::sync::Notify;

use adam_workflow::EventData;
use adam_workflow::testing::{ChaosMode, ChaosStore};

#[path = "../support/drive_limit.rs"]
mod drive_limit;

pub(crate) const TOKEN: &str = "http:held-request-admission";
#[derive(Default)]
pub(crate) struct Audit {
    pub(crate) models: AtomicUsize,
    pub(crate) effects: Mutex<Vec<Value>>,
    pub(crate) policies: Mutex<Vec<Value>>,
    pub(crate) requests: Mutex<Vec<MockModelRequest>>,
    pub(crate) effect_history: Mutex<Option<(std::sync::Weak<SessionRuntime>, String)>>,
    pub(crate) current_at_effect: Mutex<Vec<Value>>,
    pub(crate) turns: Mutex<Vec<Value>>,
}
#[derive(Default)]
pub(crate) struct Gates {
    /// The first model call asks the person a question instead of calling the guarded tool.
    pub(crate) ask: AtomicBool,
    /// The second model call calls the guarded tool too.
    pub(crate) guard_again: AtomicBool,
    /// The first model call makes its request twice, so the person has two prompts to answer.
    pub(crate) twice: AtomicBool,
    pub(crate) block_model: AtomicBool,
    pub(crate) block_hook: AtomicBool,
    pub(crate) model_entered: Notify,
    pub(crate) model_release: Notify,
    pub(crate) hook_entered: Notify,
    pub(crate) hook_release: Notify,
}
pub(crate) fn actor(id: &str) -> SessionAuthContext {
    serde_json::from_value(json!({"attributes":{"tenant":"held-admission"},"authenticator":"verified-fixture","issuer":"https://issuer.test","principalId":id,"principalType":"user","subject":format!("subject-{id}")})).unwrap()
}
pub(crate) fn schema() -> adam_protocol::JsonObject {
    json!({"type":"object","properties":{},"additionalProperties":false})
        .as_object()
        .unwrap()
        .clone()
}
pub(crate) fn guarded_tool(audit: Arc<Audit>) -> ToolDefinition {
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
                    let facts = facts(&runtime, &id).await;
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
pub(crate) fn prompt_hook(audit: Arc<Audit>, gates: Arc<Gates>) -> HookDefinition {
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
pub(crate) struct MockResolver(pub(crate) MockModel);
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
pub(crate) fn model(audit: Arc<Audit>, gates: Arc<Gates>) -> MockModel {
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
                let mut tool_calls = vec![MockModelToolCall {
                    id: Some(
                        if index == 0 {
                            "call-guarded"
                        } else {
                            "call-guarded-again"
                        }
                        .into(),
                    ),
                    ..call.clone()
                }];
                if index == 0 && gates.twice.load(Ordering::SeqCst) {
                    tool_calls.push(MockModelToolCall {
                        id: Some("call-second".into()),
                        ..call
                    });
                }
                Ok(MockModelResponse {
                    tool_calls,
                    ..Default::default()
                })
            } else {
                Ok(MockModelResponse::from("continued safely"))
            }
        })
    })
}
pub(crate) async fn install_bundle(audit: Arc<Audit>, gates: Arc<Gates>) {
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

pub(crate) struct Fixture {
    pub(crate) runtime: Arc<SessionRuntime>,
    pub(crate) engine: Arc<Engine>,
    pub(crate) store: Arc<SqliteStore>,
}
impl Fixture {
    pub(crate) async fn open(path: &Path) -> Self {
        let store = Arc::new(SqliteStore::open(path).await.unwrap());
        Self::over(store.clone(), store)
    }
    /// Runs on `world`, which wraps `store`.
    pub(crate) fn over(store: Arc<SqliteStore>, world: Arc<dyn WorldStore>) -> Self {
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
    pub(crate) async fn close(self) {
        let Self {
            runtime,
            engine,
            store,
        } = self;
        drop(runtime);
        drop(engine);
        store.pool().close().await;
    }
    pub(crate) async fn start(&self) -> String {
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
    pub(crate) async fn send(
        &self,
        id: &str,
        who: &str,
        source: &str,
        payload: DeliverPayload,
    ) -> AcceptedDeliveryReceipt {
        self.send_signed(id, actor(who), source, payload).await
    }
    pub(crate) async fn send_signed(
        &self,
        id: &str,
        auth: SessionAuthContext,
        source: &str,
        payload: DeliverPayload,
    ) -> AcceptedDeliveryReceipt {
        self.send_as(id, auth, source, Some(TurnPolicy::Queue), payload)
            .await
    }
    pub(crate) async fn send_as(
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
    pub(crate) async fn events(&self, id: &str) -> Vec<Value> {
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
pub(crate) async fn drive(engine: Arc<Engine>, id: String) {
    let outcome = tokio::time::timeout(drive_limit::DRIVE_LIMIT, engine.drive(&id))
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
pub(crate) async fn reached(gate: &Notify) {
    tokio::time::timeout(drive_limit::DRIVE_LIMIT, gate.notified())
        .await
        .expect("native gate reached");
}
#[expect(
    clippy::disallowed_methods,
    reason = "bounded host-side task join outside durable workflow bodies"
)]
pub(crate) async fn joined(owner: tokio::task::JoinHandle<()>) {
    tokio::time::timeout(drive_limit::DRIVE_LIMIT, owner)
        .await
        .expect("owning drive released")
        .unwrap();
}
pub(crate) fn prompt(events: &[Value]) -> String {
    let requests: Vec<_> = events
        .iter()
        .filter(|e| e["type"] == "input.requested")
        .flat_map(|e| e["data"]["requests"].as_array().unwrap())
        .collect();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0]["action"]["callId"], "call-guarded");
    requests[0]["requestId"].as_str().unwrap().into()
}
pub(crate) fn assert_untouched(audit: &Audit) {
    assert_eq!(audit.models.load(Ordering::SeqCst), 1);
    assert!(audit.effects.lock().unwrap().is_empty());
    assert!(audit.policies.lock().unwrap().is_empty());
}
pub(crate) fn assert_decision(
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

pub(crate) async fn facts(runtime: &Arc<SessionRuntime>, id: &str) -> Vec<Value> {
    let tail = runtime.get_session_line_tail(id).await.unwrap();
    let mut reader = runtime
        .get_session_lines(id, Default::default())
        .await
        .unwrap();
    let mut facts = Vec::new();
    for _ in 0..=tail {
        let line: Value = serde_json::from_slice(&reader.next().await.unwrap().unwrap()).unwrap();
        facts.extend(line["facts"].as_array().unwrap().iter().cloned());
    }
    facts
}

/// The conversation's principal, spoken for by a teammate; its owner is sent without a speaker.
pub(crate) fn spoken(speaker: &str) -> SessionAuthContext {
    let mut auth = actor("alice");
    auth.attributes.insert(
        "studio_speaker_id".into(),
        adam_protocol::AuthAttributeValue::One(speaker.into()),
    );
    auth
}

pub(crate) fn text(message: &str) -> DeliverPayload {
    DeliverPayload {
        message: Some(message.into()),
        ..Default::default()
    }
}

/// A host whose store saves no session position, over the database at `path`.
pub(crate) async fn without_position(path: &Path) -> (Fixture, Arc<ChaosStore>) {
    let store = Arc::new(SqliteStore::open(path).await.unwrap());
    let world = Arc::new(ChaosStore::new(
        store.clone(),
        usize::MAX,
        ChaosMode::BeforeCommit,
    ));
    (Fixture::over(store, world.clone()), world)
}

pub(crate) async fn completed_steps(fixture: &Fixture, id: &str) -> Vec<String> {
    let events = fixture.store.list_events(id, 0, usize::MAX).await.unwrap();
    events
        .into_iter()
        .filter_map(|event| match event.data {
            EventData::StepCompleted { step_name, .. } => step_name,
            _ => None,
        })
        .collect()
}

/// Installs the agent and its model for the whole program.
pub(crate) async fn installed() -> (Arc<Audit>, Arc<Gates>) {
    let audit = Arc::new(Audit::default());
    let gates = Arc::new(Gates::default());
    install_default_model_resolver(Arc::new(MockResolver(model(audit.clone(), gates.clone()))));
    install_bundle(audit.clone(), gates.clone()).await;
    (audit, gates)
}

/// Copies the database a host has open, so that several hosts can go on from the same history.
pub(crate) async fn save_copy(store: &SqliteStore, to: &Path) {
    sqlx::query("VACUUM INTO ?")
        .bind(to.to_str().unwrap())
        .execute(store.pool())
        .await
        .unwrap();
}
