//! The actual SessionInbox retires a parked native sign-in across SQLite reopen.
use adam_channel::{
    adapter::ChannelAdapter,
    runtime::{RunInput, RunInputMessage, Runtime},
};
use adam_compiler::{
    manifest::{
        CompiledAgentCompactionDefinition, CompiledAgentDefinition, CompiledRuntimeModelReference,
        CompiledToolDefinition, CreateCompiledAgentResourcesInput, create_compiled_agent_manifest,
    },
    module_map::{CompiledModuleMap, CompiledModuleNodeScope},
};
use adam_definitions::{
    agent::{ModelInstance, ModelRouting},
    connection::{
        Authorization, ConnectionAuthError, InteractiveAuthorizationDefinition,
        StartedAuthorization, TokenResult, ToolAuthOptions, define_interactive_authorization,
    },
    source_ref::ModuleSourceRef,
    tool::{ToolDefinition, ToolError, ToolOutcome},
};
use adam_harness::authorization::get_pending_authorization;
use adam_model::{
    mock::{MockModel, MockModelResponse, MockModelToolCall},
    resolve::ModelResolver,
};
use adam_protocol::{
    CancelCommand, CancelTurnResult, DeliverPayload, JsonObject, RunMode, SendCommand,
    SessionAuthContext, SessionCapabilities, SessionCommand, SessionCommandResult, UserContent,
};
use adam_runtime::{
    artifacts_source::RuntimeCompiledArtifactsSource, runtime_session::BundledCompiledArtifacts,
};
use adam_session::{
    durable_session_store::DurableSessionState,
    node_step::install_default_model_resolver,
    workflow_registry::register_session_workflows,
    workflow_runtime::{SessionRuntime, SessionRuntimeConfig},
};
use adam_workflow::{
    Engine, EngineConfig, ExecutionOutcome, SqliteStore, WorkflowRegistry, WorldStore,
};
use futures::StreamExt;
use serde_json::{Value, json};
use std::{
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
#[path = "support/drive_limit.rs"]
mod drive_limit;
#[path = "held_signin_cancel/held_turn.rs"]
mod held_turn;
const TOKEN: &str = "http:held-signin-cancel";
#[derive(Default)]
struct Audit {
    models: AtomicUsize,
    model_inputs: Mutex<Vec<Vec<String>>>,
    channel_events: Mutex<Vec<adam_protocol::StreamEventBody>>,
    starts: AtomicUsize,
    completions: AtomicUsize,
    effects: AtomicUsize,
    two_calls: AtomicBool,
    started: Mutex<Vec<String>>,
    completed: Mutex<Vec<String>>,
    executed: Mutex<Vec<String>>,
}
struct ObservedChannel(Arc<Audit>);
impl adam_channel::adapter::AdapterBehavior for ObservedChannel {
    fn event_types(&self) -> Vec<&'static str> {
        vec![
            "authorization.required",
            "authorization.completed",
            "action.result",
            "turn.started",
            "turn.completed",
            "turn.cancelled",
        ]
    }
    fn on_event<'a>(
        &'a self,
        event: &'a adam_protocol::StreamEventBody,
        _: &'a adam_channel::adapter_context::AdapterContext,
    ) -> adam_channel::BoxFuture<'a, Result<(), adam_channel::BoxError>> {
        Box::pin(async move {
            self.0.channel_events.lock().unwrap().push(event.clone());
            Ok(())
        })
    }
}
fn observed_channel(audit: Arc<Audit>) -> ChannelAdapter {
    ChannelAdapter {
        behavior: Arc::new(ObservedChannel(audit)),
        ..ChannelAdapter::bare("held-signin-fixture")
    }
}

fn actor(id: &str) -> SessionAuthContext {
    serde_json::from_value(json!({"attributes":{},"authenticator":"verified-fixture","issuer":"https://issuer.test","principalId":id,"principalType":"user","subject":format!("subject-{id}")})).unwrap()
}
fn schema() -> JsonObject {
    json!({"type":"object","properties":{},"additionalProperties":false})
        .as_object()
        .unwrap()
        .clone()
}
fn provider(audit: Arc<Audit>, key: &'static str) -> Arc<dyn Authorization> {
    let started = audit.clone();
    let token_store = audit.clone();
    define_interactive_authorization(InteractiveAuthorizationDefinition {
        display_name: Some(key.into()),
        connector: Some(key.into()),
        evict: None,
        get_token: Arc::new(move |_| {
            // The provider's synthetic token store lives outside the reopened Session DB.
            let authorized = token_store
                .completed
                .lock()
                .unwrap()
                .iter()
                .any(|name| name == key);
            Box::pin(async move {
                if authorized {
                    Ok(TokenResult {
                        token: "synthetic-private-token".into(),
                        expires_at: None,
                        provider_subject: None,
                    })
                } else {
                    Err(ConnectionAuthError::required(key))
                }
            })
        }),
        start_authorization: Arc::new(move |_, _| {
            started.starts.fetch_add(1, Ordering::SeqCst);
            started.started.lock().unwrap().push(key.into());
            Box::pin(async move {
                Ok(StartedAuthorization {
                    challenge: serde_json::from_value(
                        json!({"url":format!("https://idp.example/{key}")}),
                    )
                    .unwrap(),
                    resume: Some(json!({"fixture":key})),
                })
            })
        }),
        complete_authorization: Arc::new(move |_| {
            audit.completions.fetch_add(1, Ordering::SeqCst);
            audit.completed.lock().unwrap().push(key.into());
            Box::pin(async {
                Ok(TokenResult {
                    token: "synthetic-private-token".into(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        }),
    })
}
fn signin_tool(audit: Arc<Audit>, name: &'static str) -> ToolDefinition {
    let key = if name == "sibling" {
        "unrelated"
    } else {
        "example"
    };
    let authorization = provider(audit.clone(), key);
    let followup = provider(audit.clone(), "followup");
    ToolDefinition::new(
        "Protected work",
        schema(),
        Arc::new(move |_, ctx| {
            let (audit, authorization, followup) =
                (audit.clone(), authorization.clone(), followup.clone());
            Box::pin(async move {
                ctx.get_token(
                    authorization,
                    Some(ToolAuthOptions {
                        auth_key: Some(key.into()),
                        ..Default::default()
                    }),
                )
                .await
                .map_err(ToolError::Authorization)?;
                if name == "guarded" && audit.two_calls.load(Ordering::SeqCst) {
                    ctx.get_token(
                        followup,
                        Some(ToolAuthOptions {
                            auth_key: Some("followup".into()),
                            ..Default::default()
                        }),
                    )
                    .await
                    .map_err(ToolError::Authorization)?;
                }
                audit.effects.fetch_add(1, Ordering::SeqCst);
                audit.executed.lock().unwrap().push(name.into());
                Ok(ToolOutcome::Value(json!("protected effect")))
            })
        }),
    )
}
struct MockResolver(MockModel);
impl ModelResolver for MockResolver {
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
fn model(audit: Arc<Audit>) -> MockModel {
    MockModel::respond(move |request| {
        audit
            .model_inputs
            .lock()
            .unwrap()
            .push(request.user_messages.clone());
        if audit.models.fetch_add(1, Ordering::SeqCst) == 0 {
            let names: &[&str] = if audit.two_calls.load(Ordering::SeqCst) {
                &["guarded", "sibling"]
            } else {
                &["guarded"]
            };
            MockModelResponse {
                tool_calls: names
                    .iter()
                    .map(|name| MockModelToolCall {
                        id: Some(format!("held-{name}")),
                        ..MockModelToolCall::new(*name, json!({}))
                    })
                    .collect(),
                ..Default::default()
            }
        } else {
            MockModelResponse::from("finished")
        }
    })
}
async fn install_bundle(audit: Arc<Audit>) {
    adam_runtime::compiled_agent_cache::register_framework_adapter(observed_channel(audit.clone()));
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
        for name in if audit.two_calls.load(Ordering::SeqCst) {
            vec!["guarded", "sibling"]
        } else {
            vec!["guarded"]
        } {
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
                requires_approval: false,
                source_id: name.into(),
                workflow_program: None,
                web_search_layout: false,
            });
            tool_modules.insert(
                name.into(),
                adam_compiler::namespace::ModuleNamespace::default_export(
                    adam_definitions::Export::Tool(Arc::new(signin_tool(audit.clone(), name))),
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
    audit: Arc<Audit>,
    runtime: Arc<SessionRuntime>,
    engine: Arc<Engine>,
    store: Arc<SqliteStore>,
}
impl Fixture {
    async fn open(path: &Path, audit: Arc<Audit>) -> Self {
        let store = Arc::new(SqliteStore::open(path).await.unwrap());
        let registry = WorkflowRegistry::new();
        register_session_workflows(&registry);
        let engine = Engine::new(
            store.clone() as Arc<dyn WorldStore>,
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
            audit,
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
            ..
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
                    observed_channel(self.audit.clone()),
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
}

#[expect(
    clippy::disallowed_methods,
    reason = "bounds the native host drive outside a durable workflow body"
)]
async fn drive(fixture: &Fixture, id: &str) {
    assert!(matches!(
        tokio::time::timeout(
            crate::drive_limit::DRIVE_LIMIT,
            Box::pin(fixture.engine.drive(id))
        )
        .await
        .expect("bounded native owner")
        .unwrap(),
        ExecutionOutcome::Parked { .. }
    ));
}
async fn events(fixture: &Fixture, id: &str) -> Vec<Value> {
    fixture
        .runtime
        .get_event_snapshot(id, Default::default())
        .await
        .unwrap()
        .map(|event| serde_json::to_value(event.unwrap()).unwrap())
        .collect()
        .await
}
async fn settled_checkpoint(fixture: &Fixture, id: &str) -> DurableSessionState {
    fixture
        .store
        .list_steps(id)
        .await
        .unwrap()
        .into_iter()
        .filter(|step| step.step_name == "settleCancelledTurn")
        .filter_map(|step| step.output)
        .filter_map(|value| value.get("sessionState").cloned())
        .filter_map(|value| serde_json::from_value::<DurableSessionState>(value).ok())
        .rfind(|state| {
            get_pending_authorization(state.session_state()).is_none()
                && !state
                    .session_state()
                    .is_some_and(|state| state.contains_key("eve.runtime.signInCalls"))
        })
        .expect("actual journaled settlement checkpoint retires caller and challenge")
}
async fn exact_held_signin_cancel_through_session_inbox_survives_sqlite_reopen_and_late_callback() {
    let audit = Arc::new(Audit::default());
    adam_session::workflow_callback_url::install_deployment_origin("https://fixture.example");
    install_bundle(audit.clone()).await;
    install_default_model_resolver(Arc::new(MockResolver(model(audit.clone()))));
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("held-signin.sqlite");
    let fixture = Fixture::open(&path, audit.clone()).await;
    let id = fixture.start().await;
    drive(&fixture, &id).await;
    let before = events(&fixture, &id).await;
    assert!(
        !before.iter().any(|event| event["type"] == "turn.completed"),
        "a live sign-in must keep its original owning turn"
    );
    let required = before
        .iter()
        .find(|event| event["type"] == "authorization.required")
        .expect("real authored tool starts sign-in")["data"]
        .clone();
    let turn = required["turnId"].as_str().unwrap().to_owned();
    let attempt = required["attemptId"].as_str().unwrap().to_owned();
    assert_eq!(audit.models.load(Ordering::SeqCst), 1);
    assert_eq!(audit.starts.load(Ordering::SeqCst), 1);
    assert_eq!(audit.effects.load(Ordering::SeqCst), 0);
    // Dispatch Accepted alone cannot establish that the held call was abandoned.
    fixture
        .runtime
        .dispatch_continuation(
            TOKEN,
            SessionCommand::Cancel(CancelCommand {
                turn_id: Some("foreign-turn".into()),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    drive(&fixture, &id).await;
    assert!(
        !events(&fixture, &id)
            .await
            .iter()
            .any(|event| event["type"] == "authorization.completed")
    );
    let result = fixture
        .runtime
        .dispatch_continuation(
            TOKEN,
            SessionCommand::Cancel(CancelCommand {
                turn_id: Some(turn.clone()),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    assert!(matches!(
        result,
        SessionCommandResult::Cancel(CancelTurnResult::Accepted { .. })
    ));
    drive(&fixture, &id).await;
    let checkpoint = settled_checkpoint(&fixture, &id).await;
    assert!(get_pending_authorization(checkpoint.session_state()).is_none());
    let after = events(&fixture, &id).await;
    let completed: Vec<_> = after
        .iter()
        .filter(|event| {
            event["type"] == "authorization.completed" && event["data"]["attemptId"] == attempt
        })
        .collect();
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0]["data"]["turnId"], turn);
    assert_eq!(completed[0]["data"]["outcome"], "failed");
    assert_eq!(
        after
            .iter()
            .filter(|event| event["type"] == "action.result"
                && event["data"]["result"]["output"]["tool"]["result"] == "not_run")
            .count(),
        1,
        "cancellation settles the exact captured call as not_run"
    );
    assert_eq!(
        after
            .iter()
            .filter(|event| event["type"] == "turn.completed")
            .count(),
        before
            .iter()
            .filter(|event| event["type"] == "turn.completed")
            .count()
    );
    assert_eq!(audit.completions.load(Ordering::SeqCst), 0);
    assert_eq!(audit.effects.load(Ordering::SeqCst), 0);
    fixture.close().await;
    let reopened = Fixture::open(&path, audit.clone()).await;
    reopened.runtime.dispatch_continuation(TOKEN,SessionCommand::Send(SendCommand {payload:serde_json::from_value::<DeliverPayload>(json!({"authorizationCallback":{"attemptId":attempt,"connectionName":required["name"],"callback":{"method":"GET","params":{"code":"synthetic-late-code"}}}} )).unwrap(),..Default::default()})).await.unwrap();
    drive(&reopened, &id).await;
    assert_eq!(
        audit.completions.load(Ordering::SeqCst),
        0,
        "retired attempt cannot release a token"
    );
    assert_eq!(
        audit.effects.load(Ordering::SeqCst),
        0,
        "captured call stays retired after reopen"
    );
    assert_eq!(
        audit.models.load(Ordering::SeqCst),
        1,
        "late callback does not re-enter model"
    );
    assert_eq!(
        events(&reopened, &id)
            .await
            .iter()
            .filter(|event| event["type"] == "authorization.completed"
                && event["data"]["attemptId"] == attempt)
            .count(),
        1
    );
    reopened.close().await;
}

async fn deliver_callback(fixture: &Fixture, required: &Value) {
    fixture
        .runtime
        .dispatch_continuation(
            TOKEN,
            SessionCommand::Send(SendCommand {
                payload: serde_json::from_value::<DeliverPayload>(json!({"authorizationCallback":{
                    "attemptId":required["attemptId"],"connectionName":required["name"],
                    "callback":{"method":"GET","params":{"code":"synthetic-callback"}}
                }}))
                .unwrap(),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
}
async fn cancelling_one_held_turn_retires_followup_and_sibling_callbacks_across_sqlite_reopen() {
    let audit = Arc::new(Audit::default());
    audit.two_calls.store(true, Ordering::SeqCst);
    adam_session::workflow_callback_url::install_deployment_origin("https://fixture.example");
    install_bundle(audit.clone()).await;
    install_default_model_resolver(Arc::new(MockResolver(model(audit.clone()))));
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sibling-held-signin.sqlite");
    let fixture = Fixture::open(&path, audit.clone()).await;
    let id = fixture.start().await;
    drive(&fixture, &id).await;
    let initial = events(&fixture, &id).await;
    let challenge = |name: &str| {
        initial
            .iter()
            .find(|event| {
                event["type"] == "authorization.required" && event["data"]["name"] == name
            })
            .unwrap()["data"]
            .clone()
    };
    let original = challenge("example");
    let sibling = challenge("unrelated");
    deliver_callback(&fixture, &original).await;
    drive(&fixture, &id).await;
    let resumed = events(&fixture, &id).await;
    let followup = resumed
        .iter()
        .find(|event| {
            event["type"] == "authorization.required" && event["data"]["name"] == "followup"
        })
        .expect("first call resumes into a new held sign-in")["data"]
        .clone();
    assert_eq!(
        followup["turnId"], sibling["turnId"],
        "callbacks retain their one original turn"
    );
    assert_eq!(audit.models.load(Ordering::SeqCst), 1);
    fixture
        .runtime
        .dispatch_continuation(
            TOKEN,
            SessionCommand::Cancel(CancelCommand {
                turn_id: Some(followup["turnId"].as_str().unwrap().into()),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    drive(&fixture, &id).await;
    let rows = fixture.store.list_steps(&id).await.unwrap();
    let state = rows
        .into_iter()
        .filter(|step| step.step_name == "settleCancelledTurn")
        .filter_map(|step| step.output)
        .filter_map(|value| value.get("sessionState").cloned())
        .filter_map(|value| serde_json::from_value::<DurableSessionState>(value).ok())
        .next_back()
        .unwrap();
    assert!(
        get_pending_authorization(state.session_state()).is_none(),
        "all pending callbacks belong to the cancelled turn"
    );
    let cancelled_events = events(&fixture, &id).await;
    assert_eq!(
        cancelled_events
            .iter()
            .filter(|event| event["type"] == "action.result"
                && event["data"]["result"]["output"]["tool"]["result"] == "not_run")
            .count(),
        2
    );
    fixture.close().await;
    let reopened = Fixture::open(&path, audit.clone()).await;
    deliver_callback(&reopened, &followup).await;
    drive(&reopened, &id).await;
    assert_eq!(
        audit.completed.lock().unwrap().as_slice(),
        &["example".to_string()]
    );
    assert!(
        audit.executed.lock().unwrap().is_empty(),
        "late canceled-owner callback has no effect"
    );
    deliver_callback(&reopened, &sibling).await;
    drive(&reopened, &id).await;
    assert_eq!(
        audit.completed.lock().unwrap().as_slice(),
        &["example".to_string()]
    );
    assert!(audit.executed.lock().unwrap().is_empty());
    assert_eq!(audit.models.load(Ordering::SeqCst), 1);
    let completed = events(&reopened, &id).await;
    assert_eq!(
        completed
            .iter()
            .filter(|event| event["type"] == "authorization.completed"
                && event["data"]["attemptId"] == followup["attemptId"])
            .count(),
        1
    );
    assert_eq!(
        completed
            .iter()
            .filter(|event| event["type"] == "authorization.completed"
                && event["data"]["attemptId"] == sibling["attemptId"]
                && event["data"]["outcome"] == "failed")
            .count(),
        1
    );
    reopened.close().await;
}

#[tokio::test]
async fn held_signin_cancellation_and_sibling_callbacks_use_one_sequential_native_fixture() {
    Box::pin(
        exact_held_signin_cancel_through_session_inbox_survives_sqlite_reopen_and_late_callback(),
    )
    .await;
    Box::pin(
        held_turn::partial_callbacks_and_followup_signin_complete_once_inside_one_turn_after_reopen(
        ),
    )
    .await;
    Box::pin(
        cancelling_one_held_turn_retires_followup_and_sibling_callbacks_across_sqlite_reopen(),
    )
    .await;
    Box::pin(held_turn::foreign_text_waits_for_signin_owner()).await;
    Box::pin(held_turn::steering_and_reset_retire_the_signin_and_captured_call()).await;
}
