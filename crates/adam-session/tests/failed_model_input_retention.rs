//! Human input is journaled before provider entry and survives a failed-session checkpoint.
//! The admission fixture checks the real SQLite step input at provider entry. It does not
//! establish a physical final-history flush before that call starts.

#[path = "failed_model_input_retention/discarded_usage.rs"]
mod discarded_usage;
#[path = "support/drive_limit.rs"]
mod drive_limit;

#[path = "failed_model_input_retention/summary_usage.rs"]
mod summary_usage;

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

use adam_compiler::manifest::CompiledRuntimeModelReference;
use adam_context::keys::{SESSION_KEY, Session};
use adam_definitions::{BoxFuture, agent::ModelRouting, tool::ToolOutcome};
use adam_harness::model_call_recovery::MODEL_CALL_RECOVERY_MAX_FAILURES;
use adam_harness::{
    HarnessClock, HarnessSession, HarnessToolDefinition, HarnessToolMap, ResolveModelFn, StepInput,
    ToolLoopHarness, ToolLoopHarnessConfig,
};
use adam_model::{
    LanguageModel, ModelError, ModelRequest, ModelResult, ModelStream,
    mock::{MockModel, MockModelResponse, MockModelToolCall},
};
use adam_protocol::{
    FailureEffect, ModelMessage, RunMode, SessionTurn, ToolContentPart, UserContent,
    UserMessageContent, UserMessageKind,
};
use adam_runtime::{
    bootstrap::{RuntimeTurnAgent, RuntimeTurnAgentModel},
    turn::PreparedRuntimeTool,
    workspace::WorkspaceRuntimeSpec,
};
use adam_session::{
    durable_session_store::{
        DurableSessionState, create_durable_session_state, read_durable_session,
    },
    session::{CreateSessionInput, create_session, hydrate_durable_session},
};
use adam_workflow::{
    Engine, EngineConfig, RunStatus, SqliteStore, StartOptions, WorkflowRegistry, WorldStore,
    workflow_id,
};
use serde_json::json;

const ORIGINAL: &str = "Keep this admitted human request after model failure 5638.";
const FOLLOW_UP: &str = "Continue the retained request after reopening SQLite 5638.";
const EFFECT_CALL: &str = "completed-before-model-failure";

#[derive(Default)]
struct ImmediateClock {
    sleeps: Mutex<Vec<u64>>,
}

impl HarnessClock for ImmediateClock {
    fn now_ms(&self) -> u64 {
        1_767_225_600_000
    }

    fn sleep(&self, ms: u64) -> BoxFuture<'static, ()> {
        self.sleeps.lock().unwrap().push(ms);
        Box::pin(async {})
    }

    fn random_unit(&self) -> f64 {
        0.5
    }
}

/// Records the actual provider-facing request and fails at the LanguageModel boundary.
struct RecordingModel {
    requests: Mutex<Vec<ModelRequest>>,
    failure: Option<FailureEffect>,
    complete_effect_first: bool,
    admission: Option<Admission>,
}

struct Admission {
    store: Arc<SqliteStore>,
    run_id: String,
    checks: Arc<AtomicUsize>,
}

impl LanguageModel for RecordingModel {
    fn provider(&self) -> &str {
        "fixture"
    }

    fn model_id(&self) -> &str {
        "failed-input-retention"
    }

    fn is_mock(&self) -> bool {
        true
    }

    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<ModelStream>> {
        let index = {
            let mut requests = self.requests.lock().unwrap();
            let index = requests.len();
            requests.push(request.clone());
            index
        };
        Box::pin(async move {
            if let Some(admission) = &self.admission {
                let steps = admission.store.list_steps(&admission.run_id).await.unwrap();
                let step = steps
                    .iter()
                    .find(|step| step.step_name == "admitted-model-turn")
                    .expect("the real step input must be journaled before its provider starts");
                let initial: HarnessSession =
                    serde_json::from_value(step.input["session"].clone()).unwrap();
                let input: StepInput =
                    serde_json::from_value(step.input["stepInput"].clone()).unwrap();
                assert_eq!(step.status, adam_workflow::StepStatus::Running);
                assert!(
                    step.output.is_none(),
                    "the provider precedes the returned checkpoint"
                );
                assert_eq!(human_count(&initial.history, ORIGINAL), 0);
                assert_eq!(input.message, Some(UserContent::text(ORIGINAL)));
                assert_eq!(human_count(&request.messages, ORIGINAL), 1);
                admission.checks.fetch_add(1, Ordering::SeqCst);
            }
            if self.complete_effect_first && index == 0 {
                return MockModel::respond(|_| MockModelResponse {
                    tool_calls: vec![MockModelToolCall {
                        name: "count_once".into(),
                        input: Some(json!({})),
                        id: Some(EFFECT_CALL.into()),
                    }],
                    ..Default::default()
                })
                .stream(request)
                .await;
            }
            if let Some(effect) = self.failure {
                return Err(ModelError::call_failed(
                    "Synthetic model call failure.",
                    effect,
                    effect == FailureEffect::Unknown,
                    None,
                ));
            }
            MockModel::text("The original request is available after recovery.")
                .stream(request)
                .await
        })
    }
}

fn human_count(messages: &[ModelMessage], expected: &str) -> usize {
    messages
        .iter()
        .filter(|message| {
            matches!(message, ModelMessage::User {
                content: UserMessageContent::Text(text),
                kind: Some(UserMessageKind::User), ..
            } if text == expected)
        })
        .count()
}

fn completed_effect_count(messages: &[ModelMessage]) -> usize {
    messages
        .iter()
        .filter_map(|message| match message {
            ModelMessage::Tool { content, .. } => Some(content),
            _ => None,
        })
        .flatten()
        .filter(|part| {
            matches!(part, ToolContentPart::ToolResult { tool_call_id, tool_name, .. }
                if tool_call_id == EFFECT_CALL && tool_name == "count_once")
        })
        .count()
}

fn turn_agent() -> RuntimeTurnAgent {
    let tool: PreparedRuntimeTool = serde_json::from_value(json!({
        "kind":"authored-tool", "name":"count_once", "description":"Count an inline effect.",
        "inputSchema":{"type":"object","properties":{}},
        "logicalPath":"tools/count-once", "sourceId":"failed-input-retention"
    }))
    .unwrap();
    RuntimeTurnAgent {
        available_skills: Vec::new(),
        id: "failed-input-retention".into(),
        instructions: vec!["Keep the user's request and completed work.".into()],
        initial_messages: Vec::new(),
        compaction_model: None,
        node_id: None,
        output_schema: None,
        reasoning: None,
        tools: vec![tool],
        workspace_spec: WorkspaceRuntimeSpec::default(),
        model: RuntimeTurnAgentModel::Static(CompiledRuntimeModelReference {
            id: "failed-input-retention".into(),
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

fn harness(
    model: Arc<RecordingModel>,
    clock: Arc<ImmediateClock>,
    executions: Arc<AtomicUsize>,
) -> ToolLoopHarness {
    let resolve: ResolveModelFn = Arc::new(move |_, _| {
        let model = model.clone() as adam_model::SharedModel;
        Box::pin(async move { Ok(model) })
    });
    let tool = HarnessToolDefinition::new(
        "count_once",
        "Count an inline effect.",
        json!({"type":"object","properties":{}})
            .as_object()
            .unwrap()
            .clone(),
    )
    .with_execute(HarnessToolDefinition::execute_fn(move |_, _| {
        let executions = executions.clone();
        async move {
            executions.fetch_add(1, Ordering::SeqCst);
            Ok(ToolOutcome::Value(json!({"completed":true})))
        }
    }));
    let mut config = ToolLoopHarnessConfig::new(
        RunMode::Conversation,
        HarnessToolMap::from_iter([("count_once".into(), tool)]),
        resolve,
    );
    config.clock = clock;
    config.handle_event = Some(Arc::new(|_, _| Box::pin(async { Ok(()) })));
    ToolLoopHarness::new(config)
}

async fn advance(
    harness: &ToolLoopHarness,
    session: HarnessSession,
    input: Option<StepInput>,
) -> adam_harness::StepResult {
    let mut context = adam_context::ContextContainer::default();
    context.set_virtual_context(
        &SESSION_KEY,
        Session {
            auth: Default::default(),
            parent: None,
            session_id: session.session_id.clone(),
            turn: SessionTurn {
                id: "retention-fixture-turn".into(),
                sequence: 0,
            },
        },
    );
    adam_context::scoped(
        adam_context::share(context),
        harness.run_step(session, input),
    )
    .await
    .unwrap()
}

async fn checkpoint_and_reopen(session: HarnessSession) -> HarnessSession {
    let registry = WorkflowRegistry::new();
    let name = workflow_id("adam", "failedModelInputRetentionCheckpoint");
    registry.register_fn(name.clone(), |ctx, input| {
        Box::pin(async move {
            ctx.step(
                "returned-session-checkpoint",
                input,
                |_, input| async move {
                    let session: HarnessSession = serde_json::from_value(input).unwrap();
                    Ok(serde_json::to_value(create_durable_session_state(&session)).unwrap())
                },
            )
            .await
        })
    });
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("failed-model-input.sqlite");
    let store = Arc::new(SqliteStore::open(&database).await.unwrap());
    let engine = Engine::new(
        store.clone() as Arc<dyn WorldStore>,
        registry,
        EngineConfig::for_deployment("failed-model-input-retention"),
    );
    let run = engine
        .start(
            &name,
            serde_json::to_value(session).unwrap(),
            StartOptions::default(),
        )
        .await
        .unwrap();
    let run_id = run.run_id().to_owned();
    engine.drive(&run_id).await.unwrap();
    assert_eq!(run.status().await.unwrap(), RunStatus::Completed);
    drop(run);
    drop(engine);
    store.pool().close().await;
    drop(store);

    let reopened = Arc::new(SqliteStore::open(&database).await.unwrap());
    let recovered = Engine::new(
        reopened.clone() as Arc<dyn WorldStore>,
        WorkflowRegistry::new(),
        EngineConfig::for_deployment("failed-model-input-retention"),
    );
    let checkpoint = recovered.get_run(&run_id).return_value().await.unwrap();
    let steps = reopened.list_steps(&run_id).await.unwrap();
    assert_eq!(steps.len(), 1);
    assert_eq!(steps[0].step_name, "returned-session-checkpoint");
    assert_eq!(steps[0].output.as_ref(), Some(&checkpoint));
    let state: DurableSessionState = serde_json::from_value(checkpoint).unwrap();
    let durable = read_durable_session(&state).unwrap();
    let hydrated = hydrate_durable_session(&durable, &turn_agent(), None).unwrap();
    assert_eq!(human_count(&hydrated.history, ORIGINAL), 1);
    drop(recovered);
    reopened.pool().close().await;
    hydrated
}

async fn retains_input(effect: FailureEffect, complete_effect_first: bool) {
    let failures = if effect == FailureEffect::Unknown {
        MODEL_CALL_RECOVERY_MAX_FAILURES as usize + 1
    } else {
        1
    };
    let executions = Arc::new(AtomicUsize::new(0));
    let clock = Arc::new(ImmediateClock::default());
    let failed_model = Arc::new(RecordingModel {
        requests: Mutex::new(Vec::new()),
        failure: Some(effect),
        complete_effect_first,
        admission: None,
    });
    let first_harness = harness(failed_model.clone(), clock.clone(), executions.clone());
    let session = create_session(
        &CreateSessionInput {
            continuation_token: "retained-input-continuation".into(),
            session_id: "retained-input-session".into(),
            ..Default::default()
        },
        &turn_agent(),
    )
    .unwrap();
    let mut failed = advance(
        &first_harness,
        session,
        Some(StepInput {
            message: Some(UserContent::text(ORIGINAL)),
            ..Default::default()
        }),
    )
    .await;
    if complete_effect_first {
        assert!(failed.next.is_continue(), "{:?}", failed.next);
        assert_eq!(executions.load(Ordering::SeqCst), 1);
        failed = advance(&first_harness, failed.session, None).await;
    }
    assert!(failed.next.is_park(), "{:?}", failed.next);
    assert_eq!(human_count(&failed.session.history, ORIGINAL), 1);
    assert_eq!(human_count(&failed.session.history, FOLLOW_UP), 0);
    let expected_effects = usize::from(complete_effect_first);
    assert_eq!(executions.load(Ordering::SeqCst), expected_effects);
    assert_eq!(
        completed_effect_count(&failed.session.history),
        expected_effects
    );
    {
        let requests = failed_model.requests.lock().unwrap();
        assert_eq!(requests.len(), failures + expected_effects);
        for request in requests.iter() {
            assert_eq!(human_count(&request.messages, ORIGINAL), 1);
            assert_eq!(human_count(&request.messages, FOLLOW_UP), 0);
        }
    }
    assert_eq!(clock.sleeps.lock().unwrap().len(), failures - 1);
    drop(first_harness);
    drop(failed_model);

    let restored = checkpoint_and_reopen(failed.session).await;
    assert_eq!(restored.session_id, "retained-input-session");
    assert_eq!(restored.continuation_token, "retained-input-continuation");
    assert_eq!(completed_effect_count(&restored.history), expected_effects);
    let resumed_model = Arc::new(RecordingModel {
        requests: Mutex::new(Vec::new()),
        failure: None,
        complete_effect_first: false,
        admission: None,
    });
    let resumed_harness = harness(resumed_model.clone(), clock, executions.clone());
    let resumed = advance(
        &resumed_harness,
        restored,
        Some(StepInput {
            message: Some(UserContent::text(FOLLOW_UP)),
            ..Default::default()
        }),
    )
    .await;
    assert!(resumed.next.is_park(), "{:?}", resumed.next);
    assert_eq!(
        executions.load(Ordering::SeqCst),
        expected_effects,
        "completed effect replayed"
    );
    assert_eq!(human_count(&resumed.session.history, ORIGINAL), 1);
    assert_eq!(human_count(&resumed.session.history, FOLLOW_UP), 1);
    let requests = resumed_model.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(human_count(&requests[0].messages, ORIGINAL), 1);
    assert_eq!(human_count(&requests[0].messages, FOLLOW_UP), 1);
    assert_eq!(
        completed_effect_count(&requests[0].messages),
        expected_effects
    );
}

#[tokio::test]
async fn known_no_effect_decline_retains_human_input_after_sqlite_engine_reopen() {
    retains_input(FailureEffect::None, false).await;
}

#[tokio::test]
async fn unknown_exhaustion_retains_human_input_after_sqlite_engine_reopen() {
    retains_input(FailureEffect::Unknown, false).await;
}

#[tokio::test]
async fn completed_inline_effect_is_not_replayed_after_failed_call_sqlite_recovery() {
    retains_input(FailureEffect::None, true).await;
}

#[tokio::test]
async fn real_step_admission_precedes_provider_and_failed_input_survives_sqlite_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("admitted-model-input.sqlite");
    let store = Arc::new(SqliteStore::open(&database).await.unwrap());
    let checks = Arc::new(AtomicUsize::new(0));
    let registry = WorkflowRegistry::new();
    let name = workflow_id("adam", "admittedModelInputRetention");
    let provider_store = store.clone();
    let provider_checks = checks.clone();
    registry.register_fn(name.clone(), move |ctx, input| {
        let store = provider_store.clone();
        let checks = provider_checks.clone();
        Box::pin(async move {
            let run_id = ctx.run_id();
            ctx.step("admitted-model-turn", input, move |_, input| {
                let store = store.clone();
                let checks = checks.clone();
                let run_id = run_id.clone();
                async move {
                    let session: HarnessSession =
                        serde_json::from_value(input["session"].clone()).unwrap();
                    let step_input: StepInput =
                        serde_json::from_value(input["stepInput"].clone()).unwrap();
                    let model = Arc::new(RecordingModel {
                        requests: Mutex::new(Vec::new()),
                        failure: Some(FailureEffect::None),
                        complete_effect_first: false,
                        admission: Some(Admission {
                            store,
                            run_id,
                            checks,
                        }),
                    });
                    let harness = harness(
                        model.clone(),
                        Arc::new(ImmediateClock::default()),
                        Arc::new(AtomicUsize::new(0)),
                    );
                    let failed = advance(&harness, session, Some(step_input)).await;
                    assert!(failed.next.is_park(), "{:?}", failed.next);
                    assert_eq!(model.requests.lock().unwrap().len(), 1);
                    assert_eq!(human_count(&failed.session.history, ORIGINAL), 1);
                    Ok(
                        serde_json::to_value(create_durable_session_state(&failed.session))
                            .unwrap(),
                    )
                }
            })
            .await
        })
    });
    let engine = Engine::new(
        store.clone() as Arc<dyn WorldStore>,
        registry,
        EngineConfig::for_deployment("admitted-model-input-retention"),
    );
    let initial = create_session(
        &CreateSessionInput {
            continuation_token: "admitted-input-continuation".into(),
            session_id: "admitted-input-session".into(),
            ..Default::default()
        },
        &turn_agent(),
    )
    .unwrap();
    let input = StepInput {
        message: Some(UserContent::text(ORIGINAL)),
        ..Default::default()
    };
    let run = engine
        .start(
            &name,
            json!({"session":initial,"stepInput":input}),
            StartOptions::default(),
        )
        .await
        .unwrap();
    let run_id = run.run_id().to_owned();
    engine.drive(&run_id).await.unwrap();
    assert_eq!(run.status().await.unwrap(), RunStatus::Completed);
    assert_eq!(checks.load(Ordering::SeqCst), 1);
    drop(run);
    drop(engine);
    store.pool().close().await;
    drop(store);

    let reopened = Arc::new(SqliteStore::open(&database).await.unwrap());
    let recovered = Engine::new(
        reopened.clone() as Arc<dyn WorldStore>,
        WorkflowRegistry::new(),
        EngineConfig::for_deployment("admitted-model-input-retention"),
    );
    let checkpoint = recovered.get_run(&run_id).return_value().await.unwrap();
    let steps = reopened.list_steps(&run_id).await.unwrap();
    assert_eq!(steps.len(), 1);
    assert_eq!(steps[0].step_name, "admitted-model-turn");
    assert_eq!(steps[0].output.as_ref(), Some(&checkpoint));
    let state: DurableSessionState = serde_json::from_value(checkpoint).unwrap();
    let durable = read_durable_session(&state).unwrap();
    let restored = hydrate_durable_session(&durable, &turn_agent(), None).unwrap();
    assert_eq!(human_count(&restored.history, ORIGINAL), 1);
    drop(recovered);
    reopened.pool().close().await;

    let model = Arc::new(RecordingModel {
        requests: Mutex::new(Vec::new()),
        failure: None,
        complete_effect_first: false,
        admission: None,
    });
    let harness = harness(
        model.clone(),
        Arc::new(ImmediateClock::default()),
        Arc::new(AtomicUsize::new(0)),
    );
    let resumed = advance(
        &harness,
        restored,
        Some(StepInput {
            message: Some(UserContent::text(FOLLOW_UP)),
            ..Default::default()
        }),
    )
    .await;
    assert!(resumed.next.is_park(), "{:?}", resumed.next);
    let requests = model.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(human_count(&requests[0].messages, ORIGINAL), 1);
    assert_eq!(human_count(&requests[0].messages, FOLLOW_UP), 1);
    assert_eq!(human_count(&resumed.session.history, ORIGINAL), 1);
    assert_eq!(human_count(&resumed.session.history, FOLLOW_UP), 1);
}
