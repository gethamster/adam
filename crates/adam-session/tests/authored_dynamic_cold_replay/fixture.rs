use super::*;
use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use adam_compiler::compile_from_memory::{CompileFromMemoryInput, compile_from_memory};
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_context::keys::RuntimeModelReference;
use adam_definitions::agent::ModelInstance;
use adam_definitions::approval::Approval;
use adam_definitions::dynamic::{DynamicDefinition, DynamicResolver};
use adam_definitions::tool::{DynamicToolResult, ToolDefinition, ToolOutcome};
use adam_definitions::{BoxFuture, Export};
use adam_model::mock::{MockModel, MockModelResponse, MockModelToolCall};
use adam_model::resolve::ModelResolver;
use adam_protocol::{
    GetEventStreamOptions, RunMode, SessionAuthContext, SessionCapabilities, UserContent,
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
use std::collections::BTreeMap;

pub(super) type Log = Arc<Mutex<Vec<Value>>>;
struct Model(MockModel);
impl ModelResolver for Model {
    fn resolve(
        &self,
        _: &RuntimeModelReference,
        _: Option<&ModelInstance>,
    ) -> BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(Arc::new(model) as adam_model::SharedModel) })
    }
    fn resolve_id(
        &self,
        _: &str,
    ) -> BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(Arc::new(model) as adam_model::SharedModel) })
    }
}
fn principal() -> SessionAuthContext {
    serde_json::from_value(json!({"attributes":{},"authenticator":"fixture","issuer":"fixture","principalType":"user","principalId":"alice"})).unwrap()
}

pub(super) async fn install(case: &str, phase: &str, log: Log) {
    let model_phase = phase.to_string();
    let model_case = case.to_string();
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = calls.clone();
    let observations = log.clone();
    install_default_model_resolver(Arc::new(Model(MockModel::respond(move |request| {
        let index = count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        observations
            .lock()
            .unwrap()
            .push(json!({"kind":"model","phase":model_phase,"index":index}));
        if model_phase == "produce" {
            if model_case == "between" && index == 1 {
                return MockModelResponse::from("Original turn finished.");
            }
            assert_eq!(index, 0);
            return MockModelResponse {
                text: None,
                usage: None,
                tool_calls: vec![MockModelToolCall {
                    name: "saved".into(),
                    input: Some(json!({})),
                    id: Some("original-saved-call".into()),
                }],
            };
        }
        if model_phase == "resume" && model_case != "between" && index == 0 {
            let original = request
                .tool_results
                .iter()
                .find(|result| result.id == "original-saved-call")
                .expect("original call settles before continuation model");
            if model_case == "restored" || model_case == "conversation" {
                assert!(!original.is_error, "captured authored tool must execute");
                assert_eq!(original.output, json!({"captured":"original"}));
            } else {
                assert!(
                    original.is_error,
                    "missing authored callback fails its own call"
                );
                assert!(original.output.to_string().contains("cannot replay"));
            }
            if model_case == "conversation" {
                assert_eq!(
                    request
                        .tools
                        .iter()
                        .find(|tool| tool.name == "saved")
                        .and_then(|tool| tool.description.as_deref()),
                    // The approval resumes its owning turn, whose memoized resolution stands.
                    Some("Captured authored original"),
                    "the owning turn's model call keeps that turn's authored definition"
                );
            } else if model_case == "conversation-missing" {
                assert!(
                    !request.tools.iter().any(|tool| tool.name == "saved"),
                    "missing old call binding is private, not advertised as a current tool"
                );
            }
            return MockModelResponse {
                text: None,
                usage: None,
                tool_calls: vec![MockModelToolCall {
                    name: "safe".into(),
                    input: Some(json!({})),
                    id: Some("independent-safe-call".into()),
                }],
            };
        }
        MockModelResponse::from("Continuation and next message work.")
    }))));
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
    let resolver_phase = phase.to_string();
    let resolver_case = case.to_string();
    let observations = log.clone();
    input.modules.push(ProgrammaticAgentModule::default_export("tools/authored.ts",move || {
        let phase=resolver_phase.clone();let case=resolver_case.clone();let log=observations.clone();
        let handler: DynamicResolver<DynamicToolResult> = Arc::new(move |context| {
            let phase=phase.clone();let case=case.clone();let log=log.clone();
            Box::pin(async move {
                log.lock().unwrap().push(json!({"kind":"resolver","phase":phase,"turnId":context.turn.as_ref().map(|turn|turn.id.clone()),"sequence":context.turn.as_ref().map(|turn|turn.sequence)}));
                if phase=="resume" && case.ends_with("error") {return Err("authored resolver unavailable".into());}
                if phase=="resume" && case.ends_with("missing") {return Ok(DynamicToolResult::None);}
                let observed=context.memo.get_or_init(json!(["captured",context.turn.as_ref().map(|t|t.id.clone())]),move |_|async move{Ok(json!(if phase=="produce" {"original"} else {"replacement"}))}).await?;
                let captured=observed.as_str().ok_or("invalid captured observation")?;
                let observations=log.clone();
                let mut tool=ToolDefinition::new_durable(format!("Captured authored {captured}"),json!({"type":"object"}).as_object().unwrap().clone(),json!({"captured":captured}).as_object().unwrap().clone(),Arc::new(move |closure,_,_| {
                    observations.lock().unwrap().push(json!({"kind":"execute","closure":closure}));
                    Box::pin(async move {Ok(ToolOutcome::Value(Value::Object(closure)))})
                }));
                if case != "between" { tool.approval=Some(Approval::always()); }
                Ok(DynamicToolResult::Map(BTreeMap::from([("saved".into(),Arc::new(tool))])))
            })
        });
        let definition=DynamicDefinition::new(handler);
        assert!(!definition.rebind_missing_callbacks,"ordinary authored definition has no framework opt-in");
        Ok(Export::DynamicTools(Arc::new(definition)))
    }));
    let observations = log.clone();
    input.modules.push(ProgrammaticAgentModule::default_export(
        "tools/safe.ts",
        move || {
            let log = observations.clone();
            Ok(Export::Tool(Arc::new(ToolDefinition::new(
                "Independent safe tool",
                json!({"type":"object"}).as_object().unwrap().clone(),
                Arc::new(move |_, _| {
                    log.lock().unwrap().push(json!({"kind":"safe"}));
                    Box::pin(async { Ok(ToolOutcome::Value(json!({"safe":true}))) })
                }),
            ))))
        },
    ));
    let compiled = compile_from_memory(&framework, &BuiltInModelCatalog::new(), input).unwrap();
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
    .unwrap();
}

pub(super) struct Fixture {
    runtime: Arc<SessionRuntime>,
    engine: Arc<Engine>,
    store: Arc<SqliteStore>,
}
impl Fixture {
    pub(super) async fn open(path: &Path) -> Self {
        let store = Arc::new(SqliteStore::open(path).await.unwrap());
        let registry = WorkflowRegistry::new();
        register_session_workflows(&registry);
        let engine = Engine::new(
            store.clone() as Arc<dyn WorldStore>,
            registry,
            EngineConfig {
                park_after: Duration::from_millis(20),
                poll_interval: Duration::from_millis(10),
                ..EngineConfig::for_deployment("authored-cold-replay")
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
        reason = "test host bounds owned native engine drive outside workflow bodies"
    )]
    async fn drive(&self, id: &str) {
        let outcome = tokio::time::timeout(crate::drive_limit::DRIVE_LIMIT, self.engine.drive(id))
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(
                outcome,
                ExecutionOutcome::Parked { .. }
                    | ExecutionOutcome::Terminal(adam_workflow::model::RunStatus::Completed)
            ),
            "native session remains healthy: {outcome:?}"
        );
        // A completed native run is purged at its terminal commit, so read only its metadata.
        if matches!(outcome, ExecutionOutcome::Parked { .. }) {
            let run = self.engine.get_run(id).get().await.unwrap();
            assert!(run.error.is_none());
        }
    }
    /// The run's status, and whether its terminal commit purged its events and steps.
    pub(super) async fn status(&self, id: &str) -> (String, bool) {
        let metadata = self.store.get_run_metadata(id).await.unwrap();
        (
            format!("{:?}", metadata.status),
            metadata.expired_at.is_some(),
        )
    }
    pub(super) async fn produce(&self, case: &str) -> String {
        let handle = self
            .runtime
            .create_session(RunInput {
                continuation_token: Some("http:authored-cold".into()),
                capabilities: Some(SessionCapabilities {
                    request_input: Some(true),
                }),
                ..RunInput::new(
                    adam_channel::ChannelAdapter::bare("http"),
                    Some(principal()),
                    RunInputMessage {
                        message: Some(UserContent::text("Run the captured authored tool")),
                        ..Default::default()
                    },
                    if case == "between" || case.starts_with("conversation") {
                        RunMode::Conversation
                    } else {
                        RunMode::Task
                    },
                )
            })
            .await
            .unwrap();
        let id = handle.session_id.clone();
        drop(handle);
        self.drive(&id).await;
        id
    }
    pub(super) async fn send(&self, id: &str, payload: adam_protocol::DeliverPayload) {
        self.runtime
            .dispatch_session(
                id,
                adam_protocol::SessionCommand::Send(adam_protocol::SendCommand {
                    auth: Some(Some(principal())),
                    payload,
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
        self.drive(id).await;
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "test host bounds native stream reads outside workflow bodies"
    )]
    pub(super) async fn events(&self, id: &str) -> Vec<Value> {
        let tail = self.runtime.get_stream_tail_index(id).await.unwrap();
        let mut stream = self
            .runtime
            .get_event_stream(id, GetEventStreamOptions::default())
            .await
            .unwrap();
        let mut events = Vec::new();
        while events.len() as i64 <= tail {
            events.push(
                serde_json::to_value(
                    tokio::time::timeout(Duration::from_secs(2), stream.next())
                        .await
                        .unwrap()
                        .unwrap()
                        .unwrap(),
                )
                .unwrap(),
            );
        }
        events
    }
    pub(super) async fn snapshot(&self, id: &str) -> Value {
        let mut slot = 0;
        let mut latest = None;
        loop {
            let events = self.store.list_events(id, slot, 256).await.unwrap();
            if events.is_empty() {
                break;
            }
            for event in events {
                slot = event.slot;
                assert!(slot < 4096);
                if let adam_workflow::model::EventData::StepCompleted {
                    step_name: Some(name),
                    result,
                } = event.data
                    && name == "turnStep"
                {
                    latest = Some(result);
                }
            }
        }
        latest.expect("actual native committed turnStep")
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
