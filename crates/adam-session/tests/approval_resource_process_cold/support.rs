//! Only fixture-owned ports: compiled definitions, local MCP and the existing session ingress.
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use super::Case;
use adam_channel::adapter::ChannelAdapter;
use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use adam_compiler::compile_from_memory::{CompileFromMemoryInput, compile_from_memory};
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_definitions::Export;
use adam_definitions::agent::ModelInstance;
use adam_definitions::approval::{Approval, ApprovalResponseDecision};
use adam_definitions::connection::{
    ConnectionDefinition, DynamicConnectionResult, McpClientConnectionDefinition,
};
use adam_definitions::dynamic::{DynamicDefinition, DynamicEvent, DynamicResolver};
use adam_model::mock::{MockModel, MockModelRequest, MockModelResponse, MockModelToolCall};
use adam_model::resolve::ModelResolver;
use adam_protocol::{
    DeliverPayload, GetEventStreamOptions, InputResponse, RunMode, SendCommand, SessionAuthContext,
    SessionCapabilities, SessionCommand, UserContent,
};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_session::{BundledCompiledArtifacts, install_bundled_compiled_artifacts};
use adam_session::node_step::install_default_model_resolver;
use adam_session::workflow_registry::register_session_workflows;
use adam_session::workflow_runtime::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::{
    Engine, EngineConfig, ExecutionOutcome, SqliteStore, WorkflowRegistry, WorldStore,
};
use futures::StreamExt;
use serde_json::{Value, json};

type Log = Arc<Mutex<Vec<Value>>>;

pub(super) fn write_json(path: &Path, value: &impl serde::Serialize) {
    std::fs::write(path, serde_json::to_vec(value).unwrap()).expect("write private phase receipt");
}

pub(super) fn read_json(path: &Path) -> Value {
    let data = std::fs::read(path).expect("read private phase receipt");
    assert!(data.len() < 2 * 1024 * 1024, "bounded test receipts");
    serde_json::from_slice(&data).expect("valid phase JSON")
}

pub(super) fn principal(name: &str) -> SessionAuthContext {
    serde_json::from_value(json!({"attributes":{"fixture":"3763"},
        "authenticator":"verified-fixture", "issuer":"https://issuer.test",
        "principalId":name, "principalType":"user", "subject":name}))
    .unwrap()
}

struct Resolver(MockModel);
impl ModelResolver for Resolver {
    fn resolve(
        &self,
        _: &adam_context::keys::RuntimeModelReference,
        _: Option<&ModelInstance>,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(Arc::new(model) as adam_model::SharedModel) })
    }
    fn resolve_id(
        &self,
        _: &str,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(Arc::new(model) as adam_model::SharedModel) })
    }
}

pub(super) fn install_model(phase: &str, case: Case, calls: Arc<AtomicUsize>, log: Log) {
    let phase = phase.to_owned();
    let model = MockModel::respond(move |request: MockModelRequest| {
        let index = calls.fetch_add(1, Ordering::SeqCst);
        log.lock()
            .unwrap()
            .push(json!({"kind":"model", "phase":phase, "index":index}));
        if phase != "produce" {
            assert_eq!(
                log.lock()
                    .unwrap()
                    .iter()
                    .filter(|v| v["kind"] == "policy")
                    .count(),
                case.request_count(),
                "every current origin policy must validate before any resumed model call"
            );
            if matches!(case, Case::ChangedOnReplayTurn) {
                assert_eq!(index, 0, "one native failed-tool continuation only");
                assert_eq!(
                    request
                        .tool_results
                        .iter()
                        .filter(|result| result.id == "save-0"
                            && result.name == "connection_execute"
                            && result.is_error
                            && result.output.to_string().contains(
                                "The connection for this tool call changed or is unavailable."
                            ))
                        .count(),
                    1,
                    "the model receives only the exact failed original call, never a success"
                );
                return MockModelResponse::from(
                    "The original connection changed; no note was saved.",
                );
            }
            return MockModelResponse::from("Finished after approved tool replay.");
        }
        assert!(
            index < case.request_count(),
            "producer must park exactly the declared original calls"
        );
        MockModelResponse {
            text: None,
            usage: None,
            tool_calls: vec![MockModelToolCall {
                name: "connection_execute".into(),
                id: Some(format!("save-{index}")),
                input: Some(json!({"connection":"notes", "tool":"save", "input":{
                    "note":if index == 0 { "first" } else { "second" }
                }})),
            }],
        }
    });
    install_default_model_resolver(Arc::new(Resolver(model)));
}

pub(super) async fn install_bundle(case: Case, phase: &str, endpoint: &str, log: Log) {
    // Existing memory compiler composes definitions; it never invokes cargo or rustc.
    let framework = adam_tools::framework::framework_registry(".ts", &|slot| {
        slot.strip_prefix("channels/").map(|name| {
            Export::Channel(adam_channel::define_channel::define_channel(
                adam_channel::define_channel::ChannelDefinition::<()>::new(vec![
                    adam_channel::routes::get(format!("/{name}"), |_, _| async {
                        Ok(adam_channel::http::ChannelResponse::ok_json(&json!({})))
                    }),
                ]),
            ))
        })
    })
    .unwrap();
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    let phase = phase.to_owned();
    let endpoint = endpoint.to_owned();
    input.modules.push(ProgrammaticAgentModule::default_export("connections/notes.ts", move || {
        let endpoint = endpoint.clone();
        let phase = phase.clone();
        let log = Arc::clone(&log);
        let handler: DynamicResolver<DynamicConnectionResult> = Arc::new(move |event, context| {
            let endpoint = endpoint.clone();
            let phase = phase.clone();
            let log = Arc::clone(&log);
            Box::pin(async move {
                let origin = json!({"turnId":event["data"]["turnId"],
                    "sequence":event["data"]["sequence"]});
                let instance_key = if (phase != "produce" && matches!(case, Case::ChangedInstance))
                    || (matches!(case, Case::ChangedOnReplayTurn)
                        && event["data"]["sequence"].as_u64().is_some_and(|sequence| sequence > 0))
                { "replacement" } else { "original" };
                log.lock().unwrap().push(json!({"kind":"resource", "phase":phase, "instanceKey":instance_key,
                    "turnId":event["data"]["turnId"], "frame":origin,
                    "current":context.session.auth.current,
                    "initiator":context.session.auth.initiator}));
                if phase != "produce" && matches!(case, Case::MissingConnection) {
                    return Ok(DynamicConnectionResult::None);
                }
                let approval = if phase != "produce" && matches!(case, Case::MissingPolicy) {
                    Approval::always()
                } else {
                    let log = Arc::clone(&log);
                    let policy_phase = phase.clone();
                    let policy_origin = origin.clone();
                    let resource_current = context.session.auth.current.clone();
                    let resource_initiator = context.session.auth.initiator.clone();
                    Approval::Configured {
                        request:Approval::always().request_policy().clone(),
                        response:Some(Arc::new(move |ctx| {
                            assert_ne!(policy_phase, "produce", "producer authorizer must never run");
                            log.lock().unwrap().push(json!({"kind":"policy", "phase":policy_phase,
                                "origin":policy_origin, "instanceKey":instance_key, "resourceCurrent":resource_current,
                                "resourceInitiator":resource_initiator, "requestId":ctx.request.request_id,
                                "callId":ctx.request.call_id, "requester":ctx.request.principal,
                                "responder":ctx.responder, "initiator":ctx.session.initiator}));
                            Box::pin(async move {
                                Ok(if matches!(case, Case::Rejected) {
                                    ApprovalResponseDecision::Rejected {
                                        reason:"Only the notes owner can approve.".into()
                                    }
                                } else { ApprovalResponseDecision::Allowed })
                            })
                        })),
                    }
                };
                Ok(DynamicConnectionResult::Single(ConnectionDefinition::Mcp(
                    McpClientConnectionDefinition {
                        url:endpoint, protocol_version_discovery:None,
                        description:"Process-cold notes fixture".into(), auth:None,
                        instance_key:Some(instance_key.into()),
                        approval:Some(approval), headers:None, tool_call:None, tools:None,
                    },
                )))
            })
        });
        Ok(Export::DynamicConnections(Arc::new(DynamicDefinition::new(
            BTreeMap::from([(DynamicEvent::TurnStarted, handler)]),
        ))))
    }));
    let compiled = compile_from_memory(&framework, &BuiltInModelCatalog::new(), input)
        .expect("compose actual framework/dynamic connection module");
    install_bundled_compiled_artifacts(BundledCompiledArtifacts {
        manifest: Arc::new(compiled.manifest),
        metadata: None,
        module_map: Arc::new(compiled.module_map),
    });
    adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &RuntimeCompiledArtifactsSource::bundled(),
        None,
    )
    .await
    .expect("resolve native compiled bundle");
}

pub(super) struct Fixture {
    runtime: Arc<SessionRuntime>,
    engine: Arc<Engine>,
    store: Arc<SqliteStore>,
}
impl Fixture {
    pub(super) async fn open(path: &Path) -> Self {
        let store = Arc::new(SqliteStore::open(path).await.expect("open fixture SQLite"));
        let registry = WorkflowRegistry::new();
        register_session_workflows(&registry);
        let engine = Engine::new(
            Arc::clone(&store) as Arc<dyn WorldStore>,
            registry,
            EngineConfig {
                park_after: Duration::from_millis(20),
                poll_interval: Duration::from_millis(10),
                ..EngineConfig::for_deployment("process-cold-3763")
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
    #[expect(
        clippy::disallowed_methods,
        reason = "native test host bounds Engine::drive outside durable workflow bodies"
    )]
    async fn drive(&self, session: &str) {
        let outcome = tokio::time::timeout(Duration::from_secs(12), self.engine.drive(session))
            .await
            .expect("bounded native engine drive")
            .expect("native workflow outcome");
        assert!(
            matches!(outcome, ExecutionOutcome::Parked { .. }),
            "a setup failure, cancellation or terminal run cannot certify refusal: {outcome:?}"
        );
        let run = self
            .engine
            .get_run(session)
            .get()
            .await
            .expect("current owning Run");
        assert!(
            !run.status.is_terminal(),
            "refusal keeps the owning Run answerable"
        );
        assert!(
            run.error.is_none(),
            "no unrelated workflow failure is acceptable"
        );
    }
    pub(super) async fn produce_requests(&self, count: usize) -> String {
        assert!(
            (1..=2).contains(&count),
            "the declared cell owns one or two original requests"
        );
        let handle = self
            .runtime
            .create_session(RunInput {
                continuation_token: Some("http:process-cold-3763".into()),
                capabilities: Some(SessionCapabilities {
                    request_input: Some(true),
                }),
                ..RunInput::new(
                    ChannelAdapter::bare("http"),
                    Some(principal("alice")),
                    RunInputMessage {
                        local_allowance: None,
                        message: Some(UserContent::text("Prepare first note")),
                        ..Default::default()
                    },
                    RunMode::Conversation,
                )
            })
            .await
            .expect("owning native session ingress");
        let session = handle.session_id.clone();
        drop(handle);
        self.drive(&session).await;
        if count == 2 {
            self.runtime
                .dispatch_session(
                    &session,
                    SessionCommand::Send(SendCommand {
                        auth: Some(Some(principal("alice"))),
                        payload: DeliverPayload {
                            message: Some(UserContent::text("Prepare second independent note")),
                            ..Default::default()
                        },
                        ..Default::default()
                    }),
                )
                .await
                .expect("same-session second independent turn");
            self.drive(&session).await;
        }
        session
    }
    pub(super) async fn answer(&self, session: &str, ids: &Value) {
        self.runtime
            .dispatch_session(
                session,
                SessionCommand::Send(SendCommand {
                    auth: Some(Some(principal("bob"))),
                    payload: DeliverPayload {
                        input_responses: Some(
                            ids.as_array()
                                .unwrap()
                                .iter()
                                .map(|id| InputResponse {
                                    request_id: id.as_str().unwrap().into(),
                                    option_id: Some("approve".into()),
                                    text: None,
                                })
                                .collect(),
                        ),
                        ..Default::default()
                    },
                    ..Default::default()
                }),
            )
            .await
            .expect("Bob's verified approval-only inbox delivery");
        self.drive(session).await;
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "native test host bounds an external stream read outside durable workflow bodies"
    )]
    pub(super) async fn events(&self, session: &str) -> Vec<Value> {
        let tail = self
            .runtime
            .get_stream_tail_index(session)
            .await
            .expect("durable event tail");
        let mut stream = self
            .runtime
            .get_event_stream(session, GetEventStreamOptions::default())
            .await
            .expect("durable event stream");
        let mut events = Vec::new();
        while events.len() as i64 <= tail {
            let event = tokio::time::timeout(Duration::from_secs(2), stream.next())
                .await
                .expect("bounded event read")
                .expect("event exists")
                .expect("valid native event");
            events.push(serde_json::to_value(event).unwrap());
        }
        events
    }
    pub(super) async fn current_pending(&self, session: &str) -> Vec<Value> {
        // Read the actual latest committed turnStep result in dense workflow-event order.
        // Historical input.requested events alone cannot prove current answerability.
        let mut slot = 0;
        let mut latest = None;
        loop {
            let events = self
                .store
                .list_events(session, slot, 256)
                .await
                .expect("actual owning workflow journal");
            if events.is_empty() {
                break;
            }
            for event in events {
                slot = event.slot;
                assert!(slot < 4096, "bounded fixture journal");
                if let adam_workflow::model::EventData::StepCompleted {
                    step_name: Some(name),
                    result,
                } = event.data
                    && name == "turnStep"
                {
                    latest = Some(
                        serde_json::from_value::<
                            adam_session::session::turn_step_types::DurableStepResult,
                        >(result)
                        .expect("typed committed native turnStep result"),
                    );
                }
            }
        }
        let committed = latest.expect("at least one committed actual turnStep");
        let state = &committed.fields.session_state;
        assert_eq!(state.session_id, session);
        adam_harness::pending_input_batches::get_pending_input_batches(state.session_state())
            .into_iter()
            .flat_map(|batch| batch.requests)
            .filter(|request| request.action.tool_name == "connection_execute")
            .map(|request| serde_json::to_value(request).unwrap())
            .collect()
    }
    pub(super) async fn close(self) {
        let Self {
            runtime,
            engine,
            store,
        } = self;
        drop(runtime);
        drop(engine);
        store.pool().close().await;
    }
}

pub(super) fn requests(events: &[Value]) -> Vec<Value> {
    events
        .iter()
        .filter(|event| event["type"] == "input.requested")
        .flat_map(|event| event["data"]["requests"].as_array().expect("request list"))
        .filter(|request| request["action"]["toolName"] == "connection_execute")
        .cloned()
        .collect()
}

// Additional public-ingress ports for the private whole-3763 regression proposal.
// Existing six-case producer, pending filter and assertions above are unchanged.
pub(super) fn install_mock_model(model: MockModel) {
    install_default_model_resolver(Arc::new(Resolver(model)));
}

impl Fixture {
    pub(super) async fn send_payload(&self, session: &str, payload: DeliverPayload) {
        self.send_as(session, "bob", payload).await;
    }

    pub(super) async fn send_as(&self, session: &str, who: &str, payload: DeliverPayload) {
        self.runtime
            .dispatch_session(
                session,
                SessionCommand::Send(SendCommand {
                    auth: Some(Some(principal(who))),
                    payload,
                    ..Default::default()
                }),
            )
            .await
            .expect("owning verified delivery");
        self.drive(session).await;
    }

    pub(super) async fn whole_snapshot(&self, session: &str) -> Value {
        let mut slot = 0;
        let mut latest = None;
        loop {
            let events = self
                .store
                .list_events(session, slot, 256)
                .await
                .expect("actual owning journal");
            if events.is_empty() {
                break;
            }
            for event in events {
                slot = event.slot;
                assert!(slot < 4096, "bounded private journal");
                if let adam_workflow::model::EventData::StepCompleted {
                    step_name: Some(name),
                    result,
                } = event.data
                    && name == "turnStep"
                {
                    latest = Some(
                        serde_json::from_value::<
                            adam_session::session::turn_step_types::DurableStepResult,
                        >(result)
                        .expect("actual typed committed turnStep"),
                    );
                }
            }
        }
        let committed = latest.expect("committed native turnStep");
        let fields = committed.fields;
        let state = fields.session_state.session_state();
        let pending = adam_harness::authorization::get_pending_authorization(state);
        let audit = adam_harness::approval_candidates::get_approval_audit_state(state);
        json!({
            "batches":adam_harness::pending_input_batches::get_pending_input_batches(state),
            "audit":{"activeCandidates":audit.active_candidates,
                "candidateHistory":audit.candidate_history,"settlements":audit.settlements},
            "pendingAuthorization":pending,
            "stepMetadata":fields.serialized_context.get("eve.stepDynamicToolMetadata"),
            "searchResults":fields.serialized_context.get("eve.connectionSearchResults"),
            "hasLegacySeparateConnectionCalls":fields.serialized_context.contains_key("eve.pendingConnectionCalls"),
        })
    }
}
