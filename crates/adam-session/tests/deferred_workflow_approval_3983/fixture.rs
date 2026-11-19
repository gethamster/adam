//! Test-specific Engine/SQLite and mock-input helpers for the parent #3983 regressions.
use super::*;

const DRIVER: &str = "workflow//3983-fixture//dispatch";
const SINK: &str = "workflow//3983-fixture//owner";
const CHECKPOINT: &str = "workflow//3983-fixture//checkpoint";

pub(super) fn actor() -> SessionAuthContext {
    serde_json::from_value(json!({"attributes":{},"authenticator":"fixture",
        "issuer":"fixture","principalId":"alice","principalType":"user"}))
    .unwrap()
}

pub(super) fn context(session: &str) -> adam_context::SharedContext {
    let mut c = adam_context::ContextContainer::new();
    c.set(&AUTH_KEY, Some(actor()));
    c.set(&adam_context::keys::INITIATOR_AUTH_KEY, Some(actor()));
    c.set(&SESSION_ID_KEY, session.to_string());
    c.set_virtual_context(
        &SESSION_KEY,
        Session {
            auth: SessionAuth {
                current: Some(actor()),
                initiator: Some(actor()),
            },
            parent: None,
            session_id: session.into(),
            turn: SessionTurn {
                id: "origin".into(),
                sequence: 0,
            },
        },
    );
    adam_context::share(c)
}

pub(super) fn turn_agent(names: &[&str]) -> RuntimeTurnAgent {
    RuntimeTurnAgent {
        available_skills: vec![],
        id: "approval-3983".into(),
        instructions: vec!["Respect workflow approval.".into()],
        initial_messages: vec![],
        compaction_model: None,
        node_id: None,
        output_schema: None,
        reasoning: None,
        tools: names
            .iter()
            .map(|name| {
                serde_json::from_value::<PreparedRuntimeTool>(json!({
            "kind":"authored-tool","name":name,"description":name,
            "inputSchema":{"type":"object"},"logicalPath":format!("tools/{name}"),
            "sourceId":"3983-fixture"}))
                .unwrap()
            })
            .collect(),
        workspace_spec: WorkspaceRuntimeSpec::default(),
        model: RuntimeTurnAgentModel::Static(CompiledRuntimeModelReference {
            id: "3983-mock".into(),
            routing: ModelRouting::External {
                provider: "fixture".into(),
            },
            context_window_tokens: Some(200_000),
            max_output_tokens: None,
            provider_options: None,
            prompt_cache_ttl: None,
            source: None,
        }),
    }
}

#[derive(Default)]
pub(super) struct Model {
    pub(super) first: Mutex<Option<Vec<ModelStreamPart>>>,
    pub(super) prompts: Mutex<Vec<Vec<adam_protocol::ModelMessage>>>,
}

impl LanguageModel for Model {
    fn provider(&self) -> &str {
        "fixture"
    }
    fn model_id(&self) -> &str {
        "3983-mock"
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn stream(
        &self,
        request: ModelRequest,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<ModelStream>> {
        self.prompts.lock().unwrap().push(request.messages);
        let parts = self.first.lock().unwrap().take().unwrap_or_else(|| {
            vec![
                ModelStreamPart::TextStart {
                    id: "answer".into(),
                    provider_metadata: None,
                },
                ModelStreamPart::TextDelta {
                    id: "answer".into(),
                    delta: "Finished.".into(),
                },
                ModelStreamPart::TextEnd {
                    id: "answer".into(),
                    provider_metadata: None,
                },
                finish(FinishReason::Stop),
            ]
        });
        Box::pin(async move {
            Ok(Box::pin(futures::stream::iter(parts.into_iter().map(Ok))) as ModelStream)
        })
    }
}

pub(super) fn finish(reason: FinishReason) -> ModelStreamPart {
    ModelStreamPart::Finish {
        finish_reason: reason,
        usage: Default::default(),
        provider_metadata: None,
    }
}

pub(super) fn call(name: &str, provider_executed: bool) -> ModelStreamPart {
    ModelStreamPart::ToolCall {
        tool_call_id: format!("call-{name}"),
        tool_name: name.into(),
        input: json!({"service":name}),
        raw_input: json!({"service":name}).to_string(),
        provider_executed,
        invalid: None,
        provider_metadata: None,
    }
}

/// Real SQLite, shared across harness checkpoints, actual dispatch, and real tool runs.
pub(super) struct World {
    pub(super) _directory: tempfile::TempDir,
    pub(super) database: std::path::PathBuf,
    pub(super) store: Arc<SqliteStore>,
    pub(super) engine: Arc<Engine>,
    pub(super) sequence: usize,
    pub(super) owner: String,
    pub(super) effects: Arc<Mutex<Vec<String>>>,
}

pub(super) fn registry() -> WorkflowRegistry {
    let r = WorkflowRegistry::new();
    r.register_fn(workflow_tool_run_workflow_id(), |ctx, input| {
        Box::pin(workflow_tool_run_workflow(ctx, input))
    });
    r.register_fn(SINK, |ctx, input| {
        Box::pin(async move {
            let hook = ctx.create_hook(HookOptions {
                token: Some(input["token"].as_str().unwrap().into()),
                ..Default::default()
            });
            hook.get_conflict().await?;
            loop {
                hook.next().await?;
            }
        })
    });
    r.register_fn(CHECKPOINT, |ctx, input| {
        Box::pin(async move {
            ctx.step("checkpoint", input, |_step, input| async move { Ok(input) })
                .await
        })
    });
    r.register_fn(DRIVER, |ctx, input| {
        Box::pin(async move {
            let state: DurableSessionState = serde_json::from_value(input["state"].clone())
                .map_err(|e| WorkflowError::failed(e.to_string()))?;
            let inbox = SessionInbox::new(ctx.clone(), state.session().session_id.clone());
            let serialized_context: JsonObject =
                serde_json::from_value(input["context"].clone())
                    .map_err(|error| WorkflowError::failed(error.to_string()))?;
            let mut cursor =
                SessionStateCursor::new(inbox, ctx.writable(None), serialized_context, state);
            let results = dispatch_coordination(
                &ctx,
                &mut cursor,
                &RootOnlyChildSessionRuntime,
                &serde_json::from_value(json!({"inbox":input["owner"]})).unwrap(),
                &TurnStepDependencies::new(ctx.writable(None)),
                &Default::default(),
            )
            .await
            .map_err(|e| WorkflowError::failed(e.to_string()))?;
            assert!(
                results.is_empty(),
                "fixture workflow start must not fail: {results:?}"
            );
            Ok(serde_json::to_value(cursor.session_state()).unwrap())
        })
    });
    r
}

pub(super) fn engine(store: &Arc<SqliteStore>) -> Arc<Engine> {
    Engine::new(
        Arc::clone(store) as Arc<dyn WorldStore>,
        registry(),
        EngineConfig {
            park_after: std::time::Duration::ZERO,
            ..EngineConfig::for_deployment("3983-fixture")
        },
    )
}

impl World {
    pub(super) async fn new(id: &str) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let database = directory.path().join("3983.sqlite");
        let store = Arc::new(SqliteStore::open(&database).await.unwrap());
        let engine = engine(&store);
        let owner = format!("3983-{id}-owner");
        engine
            .start(
                SINK,
                json!({"token":owner}),
                StartOptions {
                    run_id: Some("owner-sink".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let world = Self {
            _directory: directory,
            database,
            store,
            engine,
            sequence: 0,
            owner,
            effects: Arc::default(),
        };
        world.drive().await;
        world
    }

    pub(super) async fn drive(&self) {
        for _ in 0..100 {
            let page = self
                .store
                .list_runs(adam_workflow::ListRunsParams {
                    limit: 1_000,
                    ..Default::default()
                })
                .await
                .unwrap();
            assert!(!page.has_more, "fixture bound exceeded");
            let before: u64 = page.data.iter().map(|run| run.event_count).sum();
            for run in page.data.iter().filter(|run| !run.status.is_terminal()) {
                self.engine.execute_once(&run.run_id).await.unwrap();
            }
            let after = self
                .store
                .list_runs(adam_workflow::ListRunsParams {
                    limit: 1_000,
                    ..Default::default()
                })
                .await
                .unwrap();
            if after.data.iter().map(|run| run.event_count).sum::<u64>() == before {
                return;
            }
        }
        panic!("fixture did not quiesce in 100 sweeps");
    }

    pub(super) async fn run(&mut self, workflow: &str, value: JsonValue) -> JsonValue {
        self.sequence += 1;
        let id = format!("fixture-{}", self.sequence);
        let run = self
            .engine
            .start(
                workflow,
                value,
                StartOptions {
                    run_id: Some(id),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        self.drive().await;
        let status = run.status().await.unwrap();
        let record = self.store.get_run(run.run_id()).await.unwrap();
        let message = record
            .error
            .as_ref()
            .map(|error| error.message.chars().take(240).collect::<String>());
        let code = record
            .error
            .as_ref()
            .and_then(|error| error.code.as_deref())
            .or(record.error_code.as_deref())
            .map(|code| code.chars().take(64).collect::<String>());
        assert_eq!(
            status,
            RunStatus::Completed,
            "actual workflow status={status:?}, error.code={code:?}, error.message={message:?}"
        );
        run.return_value().await.unwrap()
    }

    pub(super) async fn reopen(
        &mut self,
        session: &HarnessSession,
        names: &[&str],
    ) -> HarnessSession {
        let value = self
            .run(
                CHECKPOINT,
                serde_json::to_value(create_durable_session_state(session)).unwrap(),
            )
            .await;
        let checkpoint_id = format!("fixture-{}", self.sequence);
        // No execute_once is in flight. Close the real pool and replace both engine/store;
        // reread the checkpoint through the reopened SQLite-backed handle below.
        self.store.pool().close().await;
        self.store = Arc::new(SqliteStore::open(&self.database).await.unwrap());
        self.engine = engine(&self.store);
        let persisted = self
            .engine
            .get_run(&checkpoint_id)
            .return_value()
            .await
            .unwrap();
        assert_eq!(persisted, value);
        let steps = self.store.list_steps(&checkpoint_id).await.unwrap();
        assert_eq!(steps.len(), 1);
        assert_eq!(steps[0].step_name, "checkpoint");
        let state: DurableSessionState = serde_json::from_value(value).unwrap();
        hydrate_durable_session(
            &read_durable_session(&state).unwrap(),
            &turn_agent(names),
            None,
        )
        .unwrap()
    }

    pub(super) async fn dispatch(
        &mut self,
        session: &HarnessSession,
        names: &[&str],
    ) -> HarnessSession {
        let serialized_context =
            adam_context::serialize_context(&context(&session.session_id).lock()).unwrap();
        let state = self
            .run(
                DRIVER,
                json!({"state":create_durable_session_state(session),
            "context":serialized_context, "owner":self.owner}),
            )
            .await;
        let state: DurableSessionState = serde_json::from_value(state).unwrap();
        hydrate_durable_session(
            &read_durable_session(&state).unwrap(),
            &turn_agent(names),
            None,
        )
        .unwrap()
    }

    pub(super) async fn admissions(&self, name: &str) -> usize {
        let page = self
            .store
            .list_runs(adam_workflow::ListRunsParams {
                workflow_name: Some(workflow_tool_run_workflow_id()),
                limit: 1_000,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(!page.has_more);
        page.data
            .iter()
            .filter(|run| run.input["toolName"] == name)
            .count()
    }

    pub(super) fn bodies(&self, name: &str) -> usize {
        self.effects
            .lock()
            .unwrap()
            .iter()
            .filter(|entry| entry.as_str() == name)
            .count()
    }

    pub(super) async fn outcomes(&self) -> Vec<RuntimeActionResult> {
        load_all_events(&*self.store, "owner-sink")
            .await
            .unwrap()
            .into_iter()
            .filter_map(|event| match event.data {
                EventData::HookReceived { payload, .. } => {
                    match serde_json::from_value::<WorkflowToolRunMessage>(payload).unwrap() {
                        WorkflowToolRunMessage::Outcome(outcome) => {
                            Some(RuntimeActionResult::ToolResult(
                                workflow_tool_run_outcome_to_tool_result(&outcome),
                            ))
                        }
                        _ => None,
                    }
                }
                _ => None,
            })
            .collect()
    }

    pub(super) fn workflow(&self, name: &str, approval: Option<Approval>) -> HarnessToolDefinition {
        let workflow = format!("workflow//{}//{name}", self.owner);
        let effects = self.effects.clone();
        let body_name = name.to_string();
        let body: WorkflowToolExecuteFn = Arc::new(move |input, ctx| {
            let effects = effects.clone();
            let body_name = body_name.clone();
            Box::pin(async move {
                let output = ctx
                    .step(
                        "3983-observe-body",
                        input,
                        Arc::new(move |input| {
                            let effects = effects.clone();
                            let body_name = body_name.clone();
                            Box::pin(async move {
                                effects.lock().unwrap().push(body_name);
                                Ok(input)
                            })
                        }),
                    )
                    .await?;
                Ok(ToolOutcome::Stream(Box::pin(futures::stream::iter([
                    Ok(json!("approved deployment started")),
                    Ok(output),
                ]))))
            })
        });
        register_workflow(&workflow, body);
        let mut tool = HarnessToolDefinition::new(
            name,
            name,
            json!({"type":"object"}).as_object().unwrap().clone(),
        );
        tool.workflow_id = Some(workflow);
        tool.approval = approval;
        assert!(
            tool.execute.is_none(),
            "must test the actual deferred execution path"
        );
        tool
    }
}

pub(super) struct Fixture {
    pub(super) world: World,
    pub(super) model: Arc<Model>,
    pub(super) events: Arc<Mutex<Vec<StreamEventBody>>>,
    pub(super) tools: HarnessToolMap,
    pub(super) names: Vec<&'static str>,
    pub(super) session: HarnessSession,
    pub(super) dynamic: Option<adam_harness::types::ResolveStepDynamicToolsFn>,
    pub(super) instructions: bool,
    pub(super) approval_wait_message_policy: adam_harness::types::ApprovalWaitMessagePolicy,
}

impl Fixture {
    pub(super) async fn new(
        id: &str,
        specs: &[(&'static str, Option<Approval>)],
        provider_result: bool,
    ) -> Self {
        let world = World::new(id).await;
        let names: Vec<_> = specs.iter().map(|(name, _)| *name).collect();
        let tools = specs
            .iter()
            .map(|(name, approval)| (name.to_string(), world.workflow(name, approval.clone())))
            .collect();
        let mut first: Vec<_> = names
            .iter()
            .map(|name| call(name, provider_result))
            .collect();
        if provider_result {
            first.push(ModelStreamPart::ToolResult {
                tool_call_id: format!("call-{}", names[0]),
                tool_name: names[0].into(),
                result: json!({"provider":"already done"}),
                is_error: false,
            });
        }
        first.push(finish(FinishReason::ToolCalls));
        let model = Arc::new(Model {
            first: Mutex::new(Some(first)),
            ..Default::default()
        });
        let session = create_session(
            &CreateSessionInput {
                session_id: format!("3983-{id}"),
                continuation_token: format!("http:3983-{id}"),
                ..Default::default()
            },
            &turn_agent(&names),
        )
        .unwrap();
        Self {
            world,
            model,
            events: Arc::default(),
            tools,
            names,
            session,
            dynamic: None,
            instructions: false,
            approval_wait_message_policy: Default::default(),
        }
    }

    pub(super) fn config(&self, _ctx: adam_context::SharedContext) -> ToolLoopHarnessConfig {
        let model = self.model.clone();
        let resolve: ResolveModelFn = Arc::new(move |_, _| {
            let model = model.clone() as adam_model::SharedModel;
            Box::pin(async move { Ok(model) })
        });
        let mut config =
            ToolLoopHarnessConfig::new(RunMode::Conversation, self.tools.clone(), resolve);
        config.resolve_step_dynamic_tools = self.dynamic.clone();
        config.approval_wait_message_policy = self.approval_wait_message_policy;
        config.capabilities = Some(SessionCapabilities {
            request_input: Some(true),
        });
        if self.instructions || self.dynamic.is_some() {
            let dynamic = self.dynamic.clone();
            let instructions = self.instructions;
            config.prepare_dynamic_definitions = Some(Arc::new(move |input| {
                let dynamic = dynamic.clone();
                Box::pin(async move {
                    if let Some(resolve) = dynamic {
                        resolve(adam_harness::types::ResolveStepDynamicToolsInput {
                            ctx: input.ctx.clone(),
                            event: input.step,
                            messages: input.messages.clone(),
                        })
                        .await?;
                    }
                    if instructions {
                        use adam_runtime::lifecycles::dynamic_instruction_lifecycle::{
                            EvaluateDynamicInstructionsInput, evaluate_dynamic_instructions,
                        };
                        evaluate_dynamic_instructions(EvaluateDynamicInstructionsInput {
                            ctx: &input.ctx,
                            resolvers: &[instruction_resolver()],
                            messages: &input.messages,
                            channel_kind: None,
                        })
                        .await
                        .map_err(adam_harness::error::HarnessError::from_box)?;
                    }
                    Ok(())
                })
            }));
        }
        let events = self.events.clone();
        config.handle_event = Some(Arc::new(move |event, _| {
            events.lock().unwrap().push(event);
            Box::pin(async { Ok(()) })
        }));
        config
    }

    pub(super) async fn step(&mut self, input: Option<StepInput>) -> StepResult {
        let ctx = context(&self.session.session_id);
        let config = self.config(ctx.clone());
        let result = adam_context::scoped(
            ctx,
            ToolLoopHarness::new(config).run_step(self.session.clone(), input),
        )
        .await
        .unwrap();
        self.session = result.session.clone();
        result
    }

    pub(super) async fn begin(&mut self) {
        self.step(Some(message("Prepare deployment."))).await;
    }

    pub(super) fn answer(&self, decisions: &[(&str, &str)]) -> StepInput {
        StepInput {
            input_responses: Some(
                get_pending_input_batches(self.session.state.as_ref())
                    .iter()
                    .flat_map(|batch| &batch.requests)
                    .map(|request| InputResponse {
                        request_id: request.request_id.clone(),
                        option_id: Some(
                            decisions
                                .iter()
                                .find(|(tool, _)| *tool == request.action.tool_name)
                                .expect("decision")
                                .1
                                .into(),
                        ),
                        text: None,
                    })
                    .collect(),
            ),
            ..Default::default()
        }
    }

    pub(super) async fn reopen(&mut self) {
        self.session = self.world.reopen(&self.session, &self.names).await;
    }

    pub(super) async fn dispatch(&mut self) {
        self.session = self.world.dispatch(&self.session, &self.names).await;
    }

    pub(super) async fn complete(&mut self) -> StepResult {
        let results = self.world.outcomes().await;
        assert!(!results.is_empty(), "must use real native owner outcomes");
        self.step(Some(StepInput {
            runtime_action_results: Some(results),
            ..Default::default()
        }))
        .await
    }

    pub(super) async fn zero(&self, name: &str) {
        let admissions = self.world.admissions(name).await;
        let body_effects = self.world.bodies(name);
        eprintln!("actual_native_admissions={admissions} actual_body_effects={body_effects}");
        assert_eq!(admissions, 0, "unapproved/resulted workflow was admitted");
        assert_eq!(
            body_effects, 0,
            "unapproved/resulted workflow body performed an effect"
        );
    }
}

pub(super) fn message(value: &str) -> StepInput {
    StepInput {
        message: Some(UserContent::text(value)),
        ..Default::default()
    }
}

pub(super) fn results(session: &HarnessSession, name: &str) -> Vec<JsonValue> {
    serde_json::to_value(&session.history)
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .filter(|part| {
            part["type"] == "tool-result" && part["toolCallId"] == format!("call-{name}")
        })
        .cloned()
        .collect()
}

/// A local sibling must be restored by its real dynamic resolver after volatile callbacks
/// are cleared, rather than falling back to the authored tool or receiving a fake outcome.
pub(super) fn dynamic_notify(f: &mut Fixture) -> Arc<Mutex<Vec<String>>> {
    dynamic_notify_with_execution_frames(f, Arc::default())
}

pub(super) fn dynamic_notify_with_execution_frames(
    f: &mut Fixture,
    executed_frames: Arc<Mutex<Vec<JsonValue>>>,
) -> Arc<Mutex<Vec<String>>> {
    use adam_context::durable_callbacks::{
        DynamicToolCallbackOwner, DynamicToolCallbackScope, register_durable_dynamic_callback,
    };
    use adam_definitions::durable_callbacks::DurableDynamicCallbackPhase;
    use adam_harness::dynamic_tools::{DurableApprovalRequestCallback, DurableExecuteCallback};
    // This scenario selects a dynamic sibling. An authored tool of the same name
    // would win before it could acquire the pending callback capture.
    f.tools.remove("notify");
    let prepared = Arc::new(Mutex::new(Vec::new()));
    let observed = prepared.clone();
    let session = f.session.session_id.clone();
    let effects = f.world.effects.clone();
    f.dynamic = Some(Arc::new(move |input| {
        let owner = DynamicToolCallbackOwner {
            evaluation_id: None,
            session_id: session.clone(),
            scope: DynamicToolCallbackScope::Step,
            resolver_slug: "notifications".into(),
            entry_key: "notify".into(),
            name: "notify".into(),
        };
        observed.lock().unwrap().push(input.event.turn_id.clone());
        let effects = effects.clone();
        let executed_frames = executed_frames.clone();
        let prepared_event = json!({"turnId":input.event.turn_id,
            "sequence":input.event.sequence,"stepIndex":input.event.step_index});
        let execute: DurableExecuteCallback = Arc::new(move |_, _, callback| {
            // Record the resource frame inside the actual restored executor, not its resolver.
            executed_frames.lock().unwrap().push(json!({
                "preparedEvent":prepared_event,"sessionId":callback.session().id,
                "callId":callback.call_id(),"executionTurnId":callback.session().turn.id,
            }));
            effects.lock().unwrap().push("notify".into());
            Box::pin(async { Ok(ToolOutcome::Value(json!("Alice notified"))) })
        });
        let approval: DurableApprovalRequestCallback =
            Arc::new(|_, _| Box::pin(async { Ok(ApprovalStatus::UserApproval) }));
        register_durable_dynamic_callback(
            Arc::new(execute),
            DurableDynamicCallbackPhase::Execute,
            &owner,
        );
        register_durable_dynamic_callback(
            Arc::new(approval),
            DurableDynamicCallbackPhase::ApprovalRequest,
            &owner,
        );
        input.ctx.lock().set(
            &adam_context::keys::STEP_DYNAMIC_TOOL_METADATA_KEY,
            serde_json::from_value::<
                Vec<adam_context::dynamic_tool_metadata::PersistedDynamicToolMetadata>,
            >(json!([{"name":"notify","description":"Notify Alice.",
                    "inputSchema":{"type":"object"},"resolverSlug":"notifications",
                    "entryKey":"notify","callbacks":{"execute":{"closure":{}},
                    "approvalRequest":{"closure":{}}}}]))
            .unwrap(),
        );
        Box::pin(async { Ok(()) })
    }));
    prepared
}

pub(super) fn instruction_resolver() -> adam_runtime::types::ResolvedDynamicInstructionsResolver {
    use adam_definitions::dynamic::{DynamicDefinition, DynamicResolver};
    use adam_definitions::instructions::{
        DynamicInstructionsResult, InstructionsDefinition, InstructionsRole,
    };
    let callback: DynamicResolver<DynamicInstructionsResult> = Arc::new(|_| {
        Box::pin(async {
            Ok(Some(InstructionsDefinition {
                content: "Keep Alice informed.".into(),
                role: Some(InstructionsRole::User),
            }))
        })
    });
    adam_runtime::types::ResolvedDynamicInstructionsResolver {
        slug: "release".into(),
        definition: Arc::new(DynamicDefinition::new(callback)),
        source: adam_definitions::source_ref::ModuleSourceRef::new(
            "3983-instructions",
            "instructions/release.rs",
        ),
    }
}

pub(super) async fn cancellation_context() -> JsonObject {
    support::bundle::install_bundle().await;
    let bundle = adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource::bundled(),
        None,
    )
    .await
    .unwrap();
    let mut c = adam_context::ContextContainer::new();
    c.set(&adam_runtime::runtime_context_keys::BUNDLE_KEY, bundle);
    c.set(
        &adam_runtime::runtime_context_keys::CHANNEL_KEY,
        adam_channel::adapter::ChannelAdapter::bare("http"),
    );
    c.set(&AUTH_KEY, Some(actor()));
    adam_context::serialize_context(&c).unwrap()
}
