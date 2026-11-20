//! A queued budget prompt survives a real SQLite checkpoint before its fresh answer.
use adam_compiler::manifest::CompiledRuntimeModelReference;
use adam_context::keys::{AUTH_KEY, SESSION_KEY, Session};
use adam_context::{ContextContainer, ContextReaderExt, SharedContext, share};
use adam_definitions::{
    agent::{ModelRouting, SessionUsageLimit},
    tool::ToolOutcome,
};
use adam_harness::pending_input_batches::{get_deferred_step_input, get_pending_input_batches};
use adam_harness::turn_tag_state::{
    TurnUsageState, get_session_token_usage, get_turn_usage_state, set_turn_usage_state,
};
use adam_harness::types::{InputTextPolicy, StepNext};
use adam_harness::{
    HarnessSession, HarnessToolDefinition, HarnessToolMap, StepInput, ToolLoopHarness,
    ToolLoopHarnessConfig,
};
use adam_model::mock::{MockModel, MockModelResponse, MockModelToolCall, MockModelUsage};
use adam_protocol::{
    ModelMessage, RunMode, SessionAuthContext, SessionTurn, UserContent, UserMessageContent,
};
use adam_runtime::bootstrap::{RuntimeTurnAgent, RuntimeTurnAgentModel};
use adam_runtime::{turn::PreparedRuntimeTool, workspace::WorkspaceRuntimeSpec};
use adam_session::durable_session_store::{
    DurableSessionState, create_durable_session_state, read_durable_session,
};
use adam_session::session::{CreateSessionInput, create_session, hydrate_durable_session};
use adam_workflow::{
    Engine, EngineConfig, SqliteStore, StartOptions, WorkflowRegistry, WorldStore, workflow_id,
};
use parking_lot::Mutex;
use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

const INITIAL: &str = "Original limited input";
const QUEUED: &str = "Carol needs the queued review by Friday";
fn actor() -> SessionAuthContext {
    serde_json::from_value(json!({"authenticator":"fixture","principalId":"alice","principalType":"user","attributes":{}})).unwrap()
}
fn context() -> SharedContext {
    let mut ctx = ContextContainer::default();
    ctx.set(&AUTH_KEY, Some(actor()));
    ctx.set_virtual_context(
        &SESSION_KEY,
        Session {
            session_id: "budget-cold".into(),
            auth: adam_protocol::SessionAuth {
                current: Some(actor()),
                initiator: Some(actor()),
            },
            parent: None,
            turn: SessionTurn {
                id: "budget-cold-turn".into(),
                sequence: 0,
            },
        },
    );
    share(ctx)
}
fn turn_agent() -> RuntimeTurnAgent {
    let tool:PreparedRuntimeTool=serde_json::from_value(json!({"kind":"authored-tool","name":"mark","description":"Count one effect","inputSchema":{"type":"object","properties":{}},"logicalPath":"tools/mark","sourceId":"budget-cold"})).unwrap();
    RuntimeTurnAgent {
        available_skills: Vec::new(),
        id: "budget-cold".into(),
        instructions: vec!["Handle queued user work.".into()],
        initial_messages: Vec::new(),
        compaction_model: None,
        node_id: None,
        output_schema: None,
        reasoning: None,
        tools: vec![tool],
        workspace_spec: WorkspaceRuntimeSpec::default(),
        model: RuntimeTurnAgentModel::Static(CompiledRuntimeModelReference {
            id: "fixture/budget-cold".into(),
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
fn text(value: &str) -> StepInput {
    StepInput {
        message: Some(UserContent::text(value)),
        ..Default::default()
    }
}
fn count(messages: &[ModelMessage], value: &str) -> usize {
    messages.iter().filter(|message|matches!(message,ModelMessage::User {content:UserMessageContent::Text(text),..} if text==value)).count()
}

async fn checkpoint_and_reopen(session: HarnessSession) -> HarnessSession {
    let registry = WorkflowRegistry::new();
    let name = workflow_id("adam", "budgetAnswerCheckpoint");
    registry.register_fn(name.clone(), |ctx, input| {
        Box::pin(async move {
            ctx.step("budget-snapshot", input, |_, input| async move {
                let session: HarnessSession = serde_json::from_value(input).unwrap();
                Ok(serde_json::to_value(create_durable_session_state(&session)).unwrap())
            })
            .await
        })
    });
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("budget.sqlite");
    let store = Arc::new(SqliteStore::open(&database).await.unwrap());
    let engine = Engine::new(
        store.clone() as Arc<dyn WorldStore>,
        registry,
        EngineConfig::for_deployment("budget-cold"),
    );
    let run = engine
        .start(
            &name,
            serde_json::to_value(session).unwrap(),
            StartOptions::default(),
        )
        .await
        .unwrap();
    let id = run.run_id().to_owned();
    engine.drive(&id).await.unwrap();
    drop(run);
    drop(engine);
    store.pool().close().await;
    drop(store);
    let store = Arc::new(SqliteStore::open(&database).await.unwrap());
    let engine = Engine::new(
        store.clone() as Arc<dyn WorldStore>,
        WorkflowRegistry::new(),
        EngineConfig::for_deployment("budget-cold"),
    );
    let value = engine.get_run(&id).return_value().await.unwrap();
    let steps = store.list_steps(&id).await.unwrap();
    assert_eq!(steps.len(), 1);
    assert_eq!(steps[0].output.as_ref(), Some(&value));
    let state: DurableSessionState = serde_json::from_value(value).unwrap();
    let durable = read_durable_session(&state).unwrap();
    let hydrated = hydrate_durable_session(&durable, &turn_agent(), None).unwrap();
    drop(engine);
    store.pool().close().await;
    hydrated
}

#[tokio::test]
async fn a_fresh_native_budget_answer_releases_sqlite_reopened_work_once() {
    let requests = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen = requests.clone();
    let model = MockModel::respond(move |request| {
        assert_eq!(
            adam_context::current_context()
                .unwrap()
                .lock()
                .get(&AUTH_KEY)
                .cloned()
                .flatten()
                .unwrap()
                .principal_id,
            "alice"
        );
        let serialized = serde_json::to_string(&request.user_messages).unwrap();
        assert!(serialized.contains(QUEUED));
        assert!(!serialized.contains("DISPLAY budget answer"));
        seen.lock().push(serialized);
        if request.tool_results.is_empty() {
            MockModelResponse {
                text: None,
                tool_calls: vec![MockModelToolCall {
                    name: "mark".into(),
                    id: Some("budget-effect-once".into()),
                    input: Some(json!({})),
                }],
                usage: Some(MockModelUsage {
                    input_tokens: Some(1),
                    output_tokens: Some(0),
                }),
            }
        } else {
            MockModelResponse {
                text: Some("Completed the queued review".into()),
                usage: Some(MockModelUsage {
                    input_tokens: Some(1),
                    output_tokens: Some(0),
                }),
                ..Default::default()
            }
        }
    });
    let effects = Arc::new(AtomicUsize::new(0));
    let performed = effects.clone();
    let tool = HarnessToolDefinition::new(
        "mark",
        "Count one effect",
        json!({"type":"object","properties":{}})
            .as_object()
            .unwrap()
            .clone(),
    )
    .with_execute(HarnessToolDefinition::execute_fn(move |_, _| {
        performed.fetch_add(1, Ordering::SeqCst);
        async { Ok(ToolOutcome::Value(json!("done"))) }
    }));
    let mut cfg = ToolLoopHarnessConfig::new(
        RunMode::Conversation,
        HarnessToolMap::from_iter([("mark".into(), tool)]),
        Arc::new(move |_, _| {
            let model = Arc::new(model.clone()) as adam_model::SharedModel;
            Box::pin(async move { Ok(model) })
        }),
    );
    let resolutions = Arc::new(AtomicUsize::new(0));
    let observed = resolutions.clone();
    cfg.handle_event = Some(Arc::new(move |event, _| {
        if event.event_type() == "input.resolved" {
            observed.fetch_add(1, Ordering::SeqCst);
        }
        Box::pin(async { Ok(()) })
    }));
    cfg.session_usage_limit = Some(SessionUsageLimit::new(|usage| {
        Ok(usage.window.input_tokens >= 12)
    }));
    let mut delegated_cfg = cfg.clone();
    delegated_cfg.input_text_policy = InputTextPolicy::DelegatedMessages;
    let delegated_harness = ToolLoopHarness::new(delegated_cfg);
    let harness = ToolLoopHarness::new(cfg);
    let mut session = create_session(
        &CreateSessionInput {
            continuation_token: "budget-cold".into(),
            session_id: "budget-cold".into(),
            ..Default::default()
        },
        &turn_agent(),
    )
    .unwrap();
    let usage:TurnUsageState=serde_json::from_value(json!({"turnId":"prior-turn","inputTokens":12,"outputTokens":0,"cacheReadTokens":0,"cacheWriteTokens":0,"costUsd":0,"sawCost":false,"session":{"inputTokens":12,"outputTokens":0,"cacheReadTokens":0,"cacheWriteTokens":0,"costUsd":0,"sawCost":false}})).unwrap();
    session = set_turn_usage_state(&session, &usage);
    let ctx = context();
    let parked = adam_context::scoped(ctx.clone(), harness.run_step(session, Some(text(INITIAL))))
        .await
        .unwrap();
    let held = adam_context::scoped(ctx, harness.run_step(parked.session, Some(text(QUEUED))))
        .await
        .unwrap();
    assert!(held.next.is_park());
    assert!(requests.lock().is_empty());
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    let pending = get_pending_input_batches(held.session.state.as_ref());
    assert_eq!(pending[0].requester, Some(actor()));
    let request_id = pending[0].requests[0].request_id.clone();
    let cold = checkpoint_and_reopen(held.session).await;
    assert_eq!(
        get_pending_input_batches(cold.state.as_ref())[0].requests[0].request_id,
        request_id
    );
    assert_eq!(
        get_pending_input_batches(cold.state.as_ref())[0].requester,
        Some(actor())
    );
    assert_eq!(
        get_deferred_step_input(&cold).unwrap().message,
        Some(QUEUED.into())
    );
    // An actual owned pending batch is required. Neither foreign attribution, an unknown
    // request ID, nor framework/delegated text may release the SQLite-restored queued work.
    let bob: SessionAuthContext = serde_json::from_value(json!({"authenticator":"fixture","principalId":"bob","principalType":"user","attributes":{}})).unwrap();
    let mut after_refused = cold.clone();
    for mirrored in [false, true] {
        for (auth, id) in [
            (Some(bob.clone()), request_id.clone()),
            (None, request_id.clone()),
            (Some(actor()), "unowned-old-limit-id".into()),
        ] {
            let known = id == request_id;
            let refused_case = if !known {
                "unknown-request"
            } else if auth.is_none() {
                "anonymous"
            } else {
                "foreign-principal"
            };
            let entry = adam_protocol::AttributedInputResponse {
                auth,
                source_delivery_id: Some("refused-budget-delivery".into()),
                response: adam_protocol::InputResponse {
                    request_id: id,
                    option_id: Some("continue".into()),
                    text: None,
                },
            };
            let refused = StepInput {
                input_responses: mirrored.then(|| vec![entry.response.clone()]),
                attributed_input_responses: Some(vec![entry.clone()]),
                ..Default::default()
            };
            let blocked =
                adam_context::scoped(context(), harness.run_step(cold.clone(), Some(refused)))
                    .await
                    .unwrap();
            assert!(blocked.next.is_park() || blocked.next.is_continue());
            assert!(
                !get_pending_input_batches(blocked.session.state.as_ref()).is_empty(),
                "{refused_case}/mirror={mirrored}: next={:?} usage={:?} resolutions={} models={} effects={}",
                blocked.next,
                get_turn_usage_state(blocked.session.state.as_ref()),
                resolutions.load(Ordering::SeqCst),
                requests.lock().len(),
                effects.load(Ordering::SeqCst)
            );
            assert_eq!(
                get_pending_input_batches(blocked.session.state.as_ref())[0].requests[0].request_id,
                request_id
            );
            assert!(
                get_turn_usage_state(blocked.session.state.as_ref())
                    .unwrap()
                    .usage_window
                    .is_none()
            );
            assert_eq!(get_session_token_usage(&blocked.session).input_tokens, 12);
            if known {
                assert!(
                    get_deferred_step_input(&blocked.session)
                        .unwrap()
                        .attributed_input_responses
                        .unwrap()
                        .contains(&entry),
                    "the original rejected wrapper must survive deferral"
                );
            }
            let retried = checkpoint_and_reopen(blocked.session).await;
            let retried = adam_context::scoped(context(), harness.run_step(retried, None))
                .await
                .unwrap();
            assert!(retried.next.is_park() || retried.next.is_continue());
            assert_eq!(
                get_pending_input_batches(retried.session.state.as_ref())[0].requests[0].request_id,
                request_id
            );
            assert!(
                get_turn_usage_state(retried.session.state.as_ref())
                    .unwrap()
                    .usage_window
                    .is_none()
            );
            assert_eq!(get_session_token_usage(&retried.session).input_tokens, 12);
            if known {
                assert!(
                    get_deferred_step_input(&retried.session)
                        .unwrap()
                        .attributed_input_responses
                        .unwrap()
                        .contains(&entry)
                );
            }
            assert_eq!(requests.lock().len(), 0);
            assert_eq!(effects.load(Ordering::SeqCst), 0);
            if known && mirrored {
                after_refused = retried.session;
            }
        }
    }
    let framework = StepInput {
        framework_message_kind: Some(adam_protocol::UserMessageKind::ExecutionBackgroundTask),
        ..text("continue")
    };
    let blocked = adam_context::scoped(context(), harness.run_step(cold.clone(), Some(framework)))
        .await
        .unwrap();
    assert!(blocked.next.is_park() || blocked.next.is_continue());
    let delegated = adam_context::scoped(
        context(),
        delegated_harness.run_step(cold.clone(), Some(text("continue"))),
    )
    .await
    .unwrap();
    assert!(delegated.next.is_park() || delegated.next.is_continue());
    assert!(
        get_turn_usage_state(delegated.session.state.as_ref())
            .unwrap()
            .usage_window
            .is_none()
    );
    assert_eq!(requests.lock().len(), 0);
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    let refused_resolutions = resolutions.load(Ordering::SeqCst);
    let answer = StepInput {
        message: Some("DISPLAY budget answer".into()),
        input_text: Some("approve".into()),
        message_auth: Some(Some(actor())),
        message_source_delivery_id: Some("fresh-budget-delivery".into()),
        ..Default::default()
    };
    let ctx = context();
    let mut result =
        adam_context::scoped(ctx.clone(), harness.run_step(after_refused, Some(answer)))
            .await
            .unwrap();
    for _ in 0..4 {
        if !result.next.is_continue() {
            break;
        }
        result = adam_context::scoped(ctx.clone(), harness.run_step(result.session, None))
            .await
            .unwrap();
    }
    assert!(matches!(result.next, StepNext::Park));
    assert_eq!(requests.lock().len(), 2);
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert_eq!(count(&result.session.history, QUEUED), 1);
    assert_eq!(count(&result.session.history, "approve"), 0);
    assert_eq!(count(&result.session.history, "DISPLAY budget answer"), 0);
    assert!(get_pending_input_batches(result.session.state.as_ref()).is_empty());
    assert_eq!(resolutions.load(Ordering::SeqCst), refused_resolutions + 1);
    let granted_window = get_turn_usage_state(result.session.state.as_ref())
        .unwrap()
        .usage_window
        .unwrap();
    assert_eq!(granted_window.index, 1);
    assert_eq!(granted_window.start.input_tokens, 12);
    assert_eq!(get_session_token_usage(&result.session).input_tokens, 14);
    let settled_usage = get_session_token_usage(&result.session);
    let settled = checkpoint_and_reopen(result.session).await;
    // Reading the committed durable snapshot hydrates its result without running the provider
    // or tool. This is separate from an explicit new Harness invocation.
    assert_eq!(requests.lock().len(), 2);
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert_eq!(
        get_turn_usage_state(settled.state.as_ref())
            .unwrap()
            .usage_window
            .as_ref(),
        Some(&granted_window)
    );
    assert!(get_deferred_step_input(&settled).is_none());
    assert!(get_pending_input_batches(settled.state.as_ref()).is_empty());
    let duplicate = StepInput {
        attributed_input_responses: Some(vec![adam_protocol::AttributedInputResponse {
            auth: Some(actor()),
            source_delivery_id: Some("fresh-budget-delivery".into()),
            response: adam_protocol::InputResponse {
                request_id,
                option_id: Some("continue".into()),
                text: None,
            },
        }]),
        ..Default::default()
    };
    let repeated = adam_context::scoped(context(), harness.run_step(settled, Some(duplicate)))
        .await
        .unwrap();
    assert!(repeated.next.is_park());
    // With no pending request, this explicit Harness invocation can open an ordinary model
    // call; the stale answer must neither settle a request nor grant another budget window.
    assert_eq!(requests.lock().len(), 3);
    assert_eq!(resolutions.load(Ordering::SeqCst), refused_resolutions + 1);
    assert_eq!(
        get_session_token_usage(&repeated.session).input_tokens,
        settled_usage.input_tokens + 1
    );
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert_eq!(
        get_turn_usage_state(repeated.session.state.as_ref())
            .unwrap()
            .usage_window
            .as_ref(),
        Some(&granted_window)
    );
    assert_eq!(count(&repeated.session.history, QUEUED), 1);
    assert!(get_deferred_step_input(&repeated.session).is_none());
    assert!(get_pending_input_batches(repeated.session.state.as_ref()).is_empty());
}
