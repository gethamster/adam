//! Native ingress qualification of eve #4825's attributed null -> Alice Approve chain.
//! Uses the owning session workflow and SQLite reopen, not a serialized harness fixture.

use std::path::Path;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use adam_channel::adapter::ChannelAdapter;
use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use adam_compiler::manifest::{
    CompiledAgentCompactionDefinition, CompiledAgentDefinition, CompiledRuntimeModelReference,
    CompiledToolDefinition, CreateCompiledAgentResourcesInput, create_compiled_agent_manifest,
};
use adam_compiler::module_map::{CompiledModuleMap, CompiledModuleNodeScope};
use adam_definitions::agent::{ModelInstance, ModelRouting};
use adam_definitions::approval::{Approval, ApprovalResponseDecision};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_definitions::tool::{ToolDefinition, ToolOutcome};
use adam_model::mock::{MockModel, MockModelRequest, MockModelResponse, MockModelToolCall};
use adam_model::resolve::ModelResolver;
use adam_protocol::inbox::session_inbox_hook_token;
use adam_protocol::{
    DeliverPayload, GetEventStreamOptions, InputResponse, JsonObject, RunMode, SendCommand,
    SessionAuthContext, SessionCapabilities, SessionCommand, SessionCommandResult,
    SessionSendCommandResult, StreamEventBody, UserContent,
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

type Observations = Arc<Mutex<Vec<Value>>>;
#[path = "support/drive_limit.rs"]
mod drive_limit;
#[path = "approval_caller_ingress/typed_channel_answers.rs"]
mod typed_channel_answers;
const TOKEN: &str = "http:approval-caller-ingress";

fn alice() -> SessionAuthContext {
    serde_json::from_value(json!({
        "attributes": {"tenant": "approval-ingress-fixture"},
        "authenticator": "verified-fixture", "issuer": "https://issuer.test",
        "principalId": "alice", "principalType": "user", "subject": "alice-subject"
    }))
    .expect("fixture principal")
}

fn schema() -> JsonObject {
    json!({"type": "object", "properties": {}, "additionalProperties": false})
        .as_object()
        .expect("object schema")
        .clone()
}

fn approved_tool(
    name: &'static str,
    executions: Observations,
    policies: Observations,
) -> ToolDefinition {
    let mut tool = ToolDefinition::new(
        name,
        schema(),
        Arc::new(move |input, ctx| {
            let executions = Arc::clone(&executions);
            Box::pin(async move {
                executions
                    .lock()
                    .expect("execution observations")
                    .push(json!({
                        "tool": name, "callId": ctx.call_id(), "input": input,
                        "sessionId": ctx.session().id,
                        "current": ctx.session().auth.current,
                        "initiator": ctx.session().auth.initiator,
                    }));
                Ok(ToolOutcome::Value(json!({"executed": name})))
            })
        }),
    );
    tool.approval = Some(if name == "publish_change" {
        Approval::Configured {
            request: Approval::always().request_policy().clone(),
            response: Some(Arc::new(move |ctx| {
                policies.lock().expect("policy observations").push(json!({
                    "requester": ctx.request.principal,
                    "responder": ctx.responder,
                    "requestId": ctx.request.request_id,
                    "callId": ctx.request.call_id,
                    "tool": ctx.request.tool_name,
                    "input": ctx.request.tool_input,
                    "sessionId": ctx.session.id,
                    "initiator": ctx.session.initiator,
                    "decision": ctx.response.decision,
                }));
                Box::pin(async { Ok(ApprovalResponseDecision::Allowed) })
            })),
        }
    } else {
        Approval::always()
    });
    tool
}

fn model(calls: Arc<AtomicUsize>) -> MockModel {
    MockModel::respond(move |request: MockModelRequest| {
        calls.fetch_add(1, Ordering::SeqCst);
        if request
            .tool_results
            .iter()
            .any(|result| result.name == "publish_change")
        {
            return MockModelResponse::from("APPROVAL_CHAIN_FINISHED");
        }
        let name = if request
            .tool_results
            .iter()
            .any(|result| result.name == "deploy_change")
        {
            "publish_change"
        } else {
            "deploy_change"
        };
        MockModelResponse {
            text: None,
            tool_calls: vec![MockModelToolCall {
                name: name.into(),
                input: Some(json!({})),
                id: Some(format!("call-{name}")),
            }],
            usage: None,
        }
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

async fn install_bundle(executions: Observations, policies: Observations) {
    {
        let config = CompiledAgentDefinition {
            has_approval: false,
            build: None,
            compaction: CompiledAgentCompactionDefinition::default(),
            default_tools: Some(false),
            description: None,
            experimental: None,
            name: "approval-caller-ingress".into(),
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
        for name in ["deploy_change", "publish_change"] {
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
                    adam_definitions::Export::Tool(Arc::new(approved_tool(
                        name,
                        Arc::clone(&executions),
                        Arc::clone(&policies),
                    ))),
                ),
            );
        }
        let manifest = create_compiled_agent_manifest(
            CreateCompiledAgentResourcesInput {
                agent_root: "/app/agent".into(),
                app_root: "/app".into(),
                bindings,
                tools,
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
        let store = Arc::new(
            SqliteStore::open(path)
                .await
                .expect("open actual SQLite store"),
        );
        let registry = WorkflowRegistry::new();
        register_session_workflows(&registry);
        let engine = Engine::new(
            Arc::clone(&store) as Arc<dyn WorldStore>,
            registry,
            EngineConfig {
                park_after: Duration::from_millis(20),
                poll_interval: Duration::from_millis(10),
                ..EngineConfig::for_deployment("approval-caller-ingress-fixture")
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
        // No worker is spawned: drive() has returned at a durable park before each close.
        let Self {
            runtime,
            engine,
            store,
        } = self;
        drop(runtime);
        drop(engine);
        store.pool().close().await;
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "native test host bounds Engine drive and failure reads outside durable workflow bodies"
    )]
    async fn drive(&self, session_id: &str) {
        // Preserve failure evidence for this test's bounded diagnostic if the run terminates.
        sqlx::query("UPDATE runs SET retention = '\"default\"' WHERE run_id = ?")
            .bind(session_id)
            .execute(self.store.pool())
            .await
            .unwrap();
        let outcome = tokio::time::timeout(
            crate::drive_limit::DRIVE_LIMIT,
            self.engine.drive(session_id),
        )
        .await
        .expect("bounded session drive")
        .expect("owning workflow drive");
        let diagnostic = if matches!(outcome, ExecutionOutcome::Parked { .. }) {
            None
        } else {
            let run = tokio::time::timeout(
                Duration::from_secs(2),
                self.engine.get_run(session_id).get(),
            )
            .await
            .ok()
            .and_then(Result::ok);
            let event_diagnostics = tokio::time::timeout(Duration::from_secs(2), async {
                let events = self.runtime.get_event_snapshot(session_id, Default::default()).await?;
                Ok::<_, adam_channel::BoxError>(
                    events
                        .take(32)
                        .map(|event| {
                            event
                                .map(|event| {
                                    let failure = match &event.body {
                                        StreamEventBody::SessionFailed(data) => Some(json!({
                                            "message": data.message.chars().take(1024).collect::<String>(),
                                            "code": data.code.chars().take(64).collect::<String>(),
                                        })),
                                        _ => None,
                                    };
                                    (event.event_type().to_string(), failure)
                                })
                                .unwrap_or_else(|_| ("stream-decode-error".into(), None))
                        })
                        .collect::<Vec<_>>()
                        .await,
                )
            })
            .await
            .ok()
            .and_then(Result::ok);
            let error = run.as_ref().and_then(|run| run.error.as_ref()).map(|error| json!({
                "message": error.message.chars().take(1024).collect::<String>(),
                "code": error.code.as_ref().map(|value| value.chars().take(64).collect::<String>()),
                "name": error.name.as_ref().map(|value| value.chars().take(64).collect::<String>()),
            }));
            Some(json!({
                "outcome": format!("{outcome:?}"),
                "runError": error,
                "runErrorCode": run.as_ref().and_then(|run| run.error_code.as_ref())
                    .map(|value| value.chars().take(64).collect::<String>()),
                "nativeEventTypesFirst32": event_diagnostics.as_ref()
                    .map(|events| events.iter().map(|(kind, _)| kind).collect::<Vec<_>>()),
                "nativeSessionFailuresFirst32": event_diagnostics.as_ref()
                    .map(|events| events.iter().filter_map(|(_, failure)| failure.as_ref()).collect::<Vec<_>>()),
            }))
        };
        assert!(
            matches!(outcome, ExecutionOutcome::Parked { .. }),
            "real workflow is parked; bounded native diagnostic: {diagnostic:?}"
        );
        let owner = self
            .engine
            .get_hook_by_token(&session_inbox_hook_token(TOKEN))
            .await
            .expect("parked continuation inbox");
        assert_eq!(
            owner.run_id, session_id,
            "same native Run owns the continuation"
        );
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "native test host bounds an external event stream read outside durable workflow bodies"
    )]
    async fn events(&self, session_id: &str) -> Vec<Value> {
        let tail = self
            .runtime
            .get_stream_tail_index(session_id)
            .await
            .expect("event tail");
        let mut stream = self
            .runtime
            .get_event_stream(session_id, GetEventStreamOptions::default())
            .await
            .expect("owning native event stream");
        let mut events = Vec::new();
        while (events.len() as i64) <= tail {
            let event = tokio::time::timeout(Duration::from_secs(2), stream.next())
                .await
                .expect("bounded event read")
                .expect("retained event")
                .expect("valid event");
            events.push(serde_json::to_value(event).expect("event JSON"));
        }
        events
    }

    async fn approve(
        &self,
        session_id: &str,
        request_id: &str,
        caller: Option<SessionAuthContext>,
    ) {
        let result = self
            .runtime
            .dispatch_session(
                session_id,
                SessionCommand::Send(SendCommand {
                    // Some(None) deliberately represents attributed null, not omitted auth.
                    auth: Some(caller),
                    payload: DeliverPayload {
                        input_responses: Some(vec![InputResponse {
                            request_id: request_id.into(),
                            option_id: Some("approve".into()),
                            text: None,
                        }]),
                        ..Default::default()
                    },
                    ..Default::default()
                }),
            )
            .await
            .expect("native inbox accepts the answer delivery");
        assert!(matches!(result,
            SessionCommandResult::Send(SessionSendCommandResult::Accepted { session_id: id, .. })
                if id == session_id));
        self.drive(session_id).await;
    }
}

fn request(events: &[Value], tool: &str) -> Value {
    let requests: Vec<_> = events
        .iter()
        .filter(|event| event["type"] == "input.requested")
        .flat_map(|event| event["data"]["requests"].as_array().expect("requests"))
        .filter(|request| request["action"]["toolName"] == tool)
        .collect();
    assert_eq!(requests.len(), 1, "one original request for {tool}");
    let request = requests[0];
    assert_eq!(request["action"]["callId"], format!("call-{tool}"));
    assert_eq!(request["action"]["input"], json!({}));
    assert_eq!(request["kind"], "tool-approval");
    request.clone()
}

fn assert_refused(before: &[Value], after: &[Value]) {
    assert_eq!(
        &after[..before.len()],
        before,
        "native history is append-only"
    );
    let delta = &after[before.len()..];
    assert!(!delta.is_empty(), "the refusal was actually driven");
    assert!(delta.iter().all(|event| !matches!(
        event["type"].as_str(),
        Some("input.resolved" | "approval.settled" | "action.result" | "input.requested")
    )));
    // #4825 owns authentication/settlement; a new waiting event belongs to #3762.
    assert!(
        delta
            .iter()
            .any(|event| event["type"] == "message.completed"
                && event["data"]["message"]
                    == "Authentication is required to respond to this approval.")
    );
}

fn assert_approved(events: &[Value], pending: &Value) {
    let id = pending["requestId"].as_str().expect("stable request ID");
    let requested = events
        .iter()
        .position(|event| {
            event["type"] == "input.requested"
                && event["data"]["requests"]
                    .as_array()
                    .expect("requests")
                    .contains(pending)
        })
        .expect("original request");
    let settled: Vec<_> = events
        .iter()
        .enumerate()
        .filter(|(_, event)| {
            event["type"] == "approval.settled" && event["data"]["requestId"] == id
        })
        .collect();
    assert_eq!(settled.len(), 1, "one settlement for the same request");
    assert_eq!(settled[0].1["data"]["outcome"], "approved");
    assert_eq!(settled[0].1["data"]["responderPrincipalId"], "alice");
    let resolved: Vec<_> = events
        .iter()
        .enumerate()
        .filter_map(|(index, event)| {
            if event["type"] != "input.resolved" {
                return None;
            }
            event["data"]["resolutions"]
                .as_array()
                .expect("resolutions")
                .iter()
                .find(|resolution| resolution["requestId"] == id)
                .map(|value| (index, value))
        })
        .collect();
    assert_eq!(resolved.len(), 1, "same request is consumed exactly once");
    assert_eq!(resolved[0].1["outcome"], "approved");
    assert_eq!(resolved[0].1["response"]["optionId"], "approve");
    let results: Vec<_> = events
        .iter()
        .enumerate()
        .filter(|(_, event)| {
            event["type"] == "action.result"
                && event["data"]["result"]["callId"] == pending["action"]["callId"]
        })
        .collect();
    assert_eq!(results.len(), 1, "original tool body completes once");
    assert_eq!(
        results[0].1["data"]["result"]["output"],
        json!({"executed": pending["action"]["toolName"]})
    );
    assert!(
        requested < settled[0].0 && settled[0].0 < resolved[0].0 && resolved[0].0 < results[0].0,
        "native request -> settlement -> resolution -> body result order"
    );
}

#[tokio::test]
async fn attributed_null_then_alice_approve_survives_sqlite_native_ingress() {
    typed_channel_answers::install_adapter();
    let executions: Observations = Arc::new(Mutex::new(Vec::new()));
    let policies: Observations = Arc::new(Mutex::new(Vec::new()));
    let model_calls = Arc::new(AtomicUsize::new(0));
    install_default_model_resolver(Arc::new(MockResolver(model(Arc::clone(&model_calls)))));
    install_bundle(Arc::clone(&executions), Arc::clone(&policies)).await;
    let directory = tempfile::tempdir().expect("private SQLite fixture");
    let database = directory.path().join("approval-caller.sqlite");
    let fixture = Fixture::open(&database).await;
    let handle = fixture
        .runtime
        .create_session(RunInput {
            continuation_token: Some(TOKEN.into()),
            capabilities: Some(SessionCapabilities {
                request_input: Some(true),
            }),
            ..RunInput::new(
                ChannelAdapter::bare("http"),
                Some(alice()),
                RunInputMessage {
                    message: Some(UserContent::text(
                        "Deploy, then publish, after my approvals.",
                    )),
                    ..Default::default()
                },
                RunMode::Conversation,
            )
        })
        .await
        .expect("create real attributed session");
    let session_id = handle.session_id.clone();
    drop(handle);
    fixture.drive(&session_id).await;
    let initial = fixture.events(&session_id).await;
    let direct = request(&initial, "deploy_change");
    assert!(executions.lock().expect("executions").is_empty());
    fixture.close().await;

    let fixture = Fixture::open(&database).await;
    assert_eq!(
        fixture.events(&session_id).await,
        initial,
        "SQLite reload preserves the actual native stream"
    );
    let calls_before = model_calls.load(Ordering::SeqCst);
    fixture
        .approve(&session_id, direct["requestId"].as_str().expect("ID"), None)
        .await;
    let refused_direct = fixture.events(&session_id).await;
    assert_refused(&initial, &refused_direct);
    assert_eq!(request(&refused_direct, "deploy_change"), direct);
    assert!(executions.lock().expect("executions").is_empty());
    assert!(policies.lock().expect("policies").is_empty());
    assert_eq!(model_calls.load(Ordering::SeqCst), calls_before);
    fixture.close().await;

    let fixture = Fixture::open(&database).await;
    assert_eq!(fixture.events(&session_id).await, refused_direct);
    fixture
        .approve(
            &session_id,
            direct["requestId"].as_str().expect("ID"),
            Some(alice()),
        )
        .await;
    let after_direct = fixture.events(&session_id).await;
    assert_approved(&after_direct, &direct);
    let policy = request(&after_direct, "publish_change");
    assert_eq!(executions.lock().expect("executions").len(), 1);
    assert!(policies.lock().expect("policies").is_empty());
    fixture.close().await;

    let fixture = Fixture::open(&database).await;
    assert_eq!(fixture.events(&session_id).await, after_direct);
    let calls_before = model_calls.load(Ordering::SeqCst);
    fixture
        .approve(&session_id, policy["requestId"].as_str().expect("ID"), None)
        .await;
    let refused_policy = fixture.events(&session_id).await;
    assert_refused(&after_direct, &refused_policy);
    assert_eq!(request(&refused_policy, "publish_change"), policy);
    assert_eq!(executions.lock().expect("executions").len(), 1);
    assert!(
        policies.lock().expect("policies").is_empty(),
        "null never enters an authenticated response policy"
    );
    assert_eq!(model_calls.load(Ordering::SeqCst), calls_before);
    fixture.close().await;

    let fixture = Fixture::open(&database).await;
    assert_eq!(fixture.events(&session_id).await, refused_policy);
    fixture
        .approve(
            &session_id,
            policy["requestId"].as_str().expect("ID"),
            Some(alice()),
        )
        .await;
    let completed = fixture.events(&session_id).await;
    assert_approved(&completed, &direct);
    assert_approved(&completed, &policy);
    assert_eq!(
        completed
            .iter()
            .filter(|event| event["type"] == "approval.settled")
            .count(),
        2
    );
    let bodies = executions.lock().expect("executions").clone();
    assert_eq!(bodies.len(), 2);
    for (body, pending) in bodies.iter().zip([&direct, &policy]) {
        assert_eq!(body["tool"], pending["action"]["toolName"]);
        assert_eq!(body["callId"], pending["action"]["callId"]);
        assert_eq!(body["input"], pending["action"]["input"]);
        assert_eq!(body["sessionId"], session_id);
        assert_eq!(body["current"], json!(alice()));
        assert_eq!(body["initiator"], json!(alice()));
    }
    assert_eq!(
        *policies.lock().expect("policies"),
        vec![json!({
            "requester": alice(), "responder": alice(), "initiator": alice(),
            "requestId": policy["requestId"], "callId": policy["action"]["callId"],
            "tool": "publish_change", "input": {}, "sessionId": session_id, "decision": "approve"
        })]
    );
    assert!(
        completed
            .iter()
            .any(|event| event["type"] == "message.completed"
                && event["data"]["message"] == "APPROVAL_CHAIN_FINISHED")
    );
    fixture.close().await;
    let fixture = Fixture::open(&database).await;
    assert_eq!(
        fixture.events(&session_id).await,
        completed,
        "both settlements and their actor stamps survive another real reload"
    );
    assert_eq!(
        *executions.lock().expect("executions"),
        bodies,
        "reload does not replay either tool body"
    );
    fixture.close().await;
    typed_channel_answers::qualify(executions, policies).await;
}
