//! Actual budget Stop settlement, SQLite checkpoint/reopen, and current-vs-stale answer identity.
use super::*;
use adam_context::keys::{AUTH_KEY, INITIATOR_AUTH_KEY, SESSION_ID_KEY, SESSION_KEY};
use adam_context::{SharedContext, deserialize_context, serialize_context, share};
use adam_harness::pending_input_batches::{PendingInputBatch, get_pending_input_batches};
use adam_harness::session_limit_continuation::create_session_limit_continuation_request;
use adam_harness::turn_tag_state::{
    TokenUsageTotals, TurnUsageState, get_session_runtime_usage_limits, get_session_token_usage,
    set_turn_usage_state,
};
use adam_harness::types::{HarnessEmitFn, HarnessToolMap, SessionLimits, StepInput, StepResult};
use adam_harness::{ToolLoopHarness, ToolLoopHarnessConfig};
use adam_model::mock::{MockModel, MockModelResponse, MockModelUsage};
use adam_protocol::{
    AttributedInputResponse, InputRequestKind, InputResponse, RunMode, SessionAuthContext,
    StreamEventBody, UserContent,
};
use adam_session::durable_session_store::{DurableSessionState, read_durable_session};
use adam_session::effective_agent_config::resolve_effective_agent_runtime;
use adam_session::session::hydrate_durable_session;
use adam_workflow::{
    Engine, EngineConfig, RunStatus, SqliteStore, StartOptions, WorkflowRegistry, WorldStore,
    workflow_id,
};
use parking_lot::Mutex;

fn actor(id: &str) -> SessionAuthContext {
    SessionAuthContext {
        attributes: Default::default(),
        authenticator: "budget-native-fixture".into(),
        issuer: Some("https://issuer.test".into()),
        principal_id: id.into(),
        principal_type: "user".into(),
        subject: None,
    }
}
async fn context() -> SharedContext {
    let mut context = deserialize_context(serialized_context().await)
        .await
        .unwrap();
    context.set(&AUTH_KEY, Some(actor("alice")));
    context.set(&INITIATOR_AUTH_KEY, Some(actor("alice")));
    context.set(&SESSION_ID_KEY, PARENT_SESSION_ID.into());
    let context = share(context);
    bind_virtual_session(&context, None);
    context
}
fn bind_virtual_session(context: &SharedContext, session: Option<&HarnessSession>) {
    let virtual_session = adam_context::session_provider::derive_session(
        context,
        session.and_then(|session| session.state.as_ref()),
    )
    .unwrap();
    context
        .lock()
        .set_virtual_context(&SESSION_KEY, virtual_session);
}
fn hydrate(state: &DurableSessionState, ctx: &SharedContext) -> HarnessSession {
    let durable = read_durable_session(state).unwrap();
    let guard = ctx.lock();
    let bundle = guard.get(&BUNDLE_KEY).unwrap();
    let effective = resolve_effective_agent_runtime(bundle, &*guard).unwrap();
    hydrate_durable_session(&durable, &effective.turn_agent, effective.threshold_percent).unwrap()
}
fn pending(session: &HarnessSession) -> PendingInputBatch {
    let batches = get_pending_input_batches(session.state.as_ref());
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].requests.len(), 1);
    assert_eq!(batches[0].requests[0].kind, InputRequestKind::SessionLimit);
    batches[0].clone()
}
fn answer(id: &str, option: &str) -> StepInput {
    StepInput {
        attributed_input_responses: Some(vec![AttributedInputResponse {
            source_delivery_id: None,
            auth: Some(actor("alice")),
            response: InputResponse {
                request_id: id.into(),
                option_id: Some(option.into()),
                text: None,
            },
        }]),
        ..Default::default()
    }
}
async fn step(
    ctx: &SharedContext,
    session: HarnessSession,
    input: Option<StepInput>,
    model: &MockModel,
    events: &Arc<Mutex<Vec<StreamEventBody>>>,
) -> Result<StepResult, Box<adam_harness::HarnessError>> {
    bind_virtual_session(ctx, Some(&session));
    let model = model.clone();
    let mut config = ToolLoopHarnessConfig::new(
        RunMode::Conversation,
        HarnessToolMap::new(),
        Arc::new(move |_, _| {
            let model = model.clone();
            Box::pin(async move { Ok(Arc::new(model) as adam_model::SharedModel) })
        }),
    );
    let captured = events.clone();
    let emit: HarnessEmitFn = Arc::new(move |event, _| {
        captured.lock().push(event);
        Box::pin(async { Ok(()) })
    });
    config.handle_event = Some(emit);
    adam_context::scoped(
        ctx.clone(),
        ToolLoopHarness::new(config).run_step(session, input),
    )
    .await
    .map_err(Box::new)
}

/// The existing durable session projection is saved in a real named step and read only after
/// closing/reopening both Engine and SQLite pool. The workflow run id is never prompt identity.
async fn checkpoint_and_reopen(
    state: DurableSessionState,
    context: JsonObject,
) -> (DurableSessionState, SharedContext) {
    let registry = WorkflowRegistry::new();
    let name = workflow_id("adam", "budgetPromptIdentityCheckpoint");
    registry.register_fn(name.clone(), |ctx, input| {
        Box::pin(async move {
            ctx.step("budget-prompt-checkpoint", input, |_, input| async move {
                Ok(input)
            })
            .await
        })
    });
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("budget-prompt.sqlite");
    let store = Arc::new(SqliteStore::open(&database).await.unwrap());
    let engine = Engine::new(
        store.clone() as Arc<dyn WorldStore>,
        registry,
        EngineConfig::for_deployment("budget-prompt-identity"),
    );
    let run = engine
        .start(
            &name,
            json!({"sessionState":state,"context":context}),
            StartOptions::default(),
        )
        .await
        .unwrap();
    let id = run.run_id().to_owned();
    engine.drive(&id).await.unwrap();
    assert_eq!(run.status().await.unwrap(), RunStatus::Completed);
    drop(run);
    drop(engine);
    store.pool().close().await;
    drop(store);
    let reopened = Arc::new(SqliteStore::open(&database).await.unwrap());
    let engine = Engine::new(
        reopened.clone() as Arc<dyn WorldStore>,
        WorkflowRegistry::new(),
        EngineConfig::for_deployment("budget-prompt-identity"),
    );
    let value = engine.get_run(&id).return_value().await.unwrap();
    let steps = reopened.list_steps(&id).await.unwrap();
    assert_eq!(steps.len(), 1);
    assert_eq!(steps[0].step_name, "budget-prompt-checkpoint");
    assert_eq!(steps[0].output.as_ref(), Some(&value));
    let state = serde_json::from_value(value["sessionState"].clone()).unwrap();
    let data = serde_json::from_value(value["context"].clone()).unwrap();
    let context = share(deserialize_context(data).await.unwrap());
    drop(engine);
    reopened.pool().close().await;
    drop(reopened);
    (state, context)
}

#[tokio::test]
async fn repeated_budget_prompt_identity_survives_cold_stop_new_turn_and_stale_answers() {
    let ctx = context().await;
    let mut initial = HarnessSession {
        session_id: PARENT_SESSION_ID.into(),
        continuation_token: CONTINUATION_TOKEN.into(),
        limits: Some(SessionLimits {
            max_input_tokens_per_session: Some(12),
            ..Default::default()
        }),
        ..Default::default()
    };
    let totals = TokenUsageTotals {
        input_tokens: 12,
        output_tokens: 3,
        ..Default::default()
    };
    initial = set_turn_usage_state(
        &initial,
        &TurnUsageState {
            session: totals,
            turn: totals,
            turn_id: "previous-turn".into(),
        },
    );
    // Use the current compiled fixture's real turn-agent projection even before any model work.
    initial = hydrate(&create_durable_session_state(&initial), &ctx);
    let model = MockModel::respond(|_| MockModelResponse {
        text: Some("Accepted the current budget prompt once.".into()),
        usage: Some(MockModelUsage {
            input_tokens: Some(1),
            output_tokens: Some(1),
        }),
        ..Default::default()
    });
    let events = Arc::new(Mutex::new(Vec::new()));
    let first = step(
        &ctx,
        initial,
        Some(StepInput {
            message: Some(UserContent::text("first budget turn")),
            ..Default::default()
        }),
        &model,
        &events,
    )
    .await
    .unwrap();
    assert!(first.next.is_park());
    assert!(model.calls().is_empty());
    let batch_a = pending(&first.session);
    let request_a = &batch_a.requests[0];
    assert_eq!(batch_a.requester, Some(actor("alice")));
    let event_a = batch_a.event.as_ref().unwrap();
    assert_eq!(
        request_a.request_id,
        create_session_limit_continuation_request(
            PARENT_SESSION_ID,
            event_a.sequence,
            &adam_harness::session_usage_limits::SessionUsageLimitViolation::Input {
                limit: 12,
                used_tokens: 12
            }
        )
        .request_id
    );
    let original_usage = get_session_token_usage(&first.session);
    let context_data = serialize_context(&ctx.lock()).unwrap();
    let (state, cold) =
        checkpoint_and_reopen(create_durable_session_state(&first.session), context_data).await;
    let reopened = hydrate(&state, &cold);
    assert_eq!(pending(&reopened), batch_a);
    let unchanged = step(&cold, reopened, None, &model, &events).await.unwrap();
    assert!(unchanged.next.is_park());
    assert_eq!(pending(&unchanged.session), batch_a);
    assert!(model.calls().is_empty());
    let stop = answer(&request_a.request_id, "stop");
    let error = step(
        &cold,
        unchanged.session.clone(),
        Some(stop),
        &model,
        &events,
    )
    .await
    .unwrap_err();
    assert!(adam_harness::turn_cancellation::is_session_limit_decline(
        &error
    ));
    assert!(model.calls().is_empty());
    // Settle through the same native cancellation transition as the session workflow.
    let applied = adam_harness::applied_session::read(&cold).unwrap().0;
    let context_data = serialize_context(&cold.lock()).unwrap();
    let settled = settle_cancelled_turn(
        &context_data,
        &create_durable_session_state(&applied),
        &writable(),
    )
    .await
    .unwrap();
    let state = settled.transition.session_state.unwrap();
    let next = hydrate(&state, &cold);
    assert!(get_pending_input_batches(next.state.as_ref()).is_empty());
    assert_eq!(get_session_token_usage(&next), original_usage);
    let second = step(
        &cold,
        next,
        Some(StepInput {
            message: Some(UserContent::text(
                "second budget turn without more model usage",
            )),
            ..Default::default()
        }),
        &model,
        &events,
    )
    .await
    .unwrap();
    assert!(second.next.is_park());
    assert!(model.calls().is_empty());
    let batch_b = pending(&second.session);
    let request_b = &batch_b.requests[0];
    assert_ne!(
        batch_a.event.as_ref().unwrap().sequence,
        batch_b.event.as_ref().unwrap().sequence
    );
    assert_ne!(request_a.request_id, request_b.request_id);
    assert_eq!(request_a.action.input, request_b.action.input);
    assert_eq!(batch_b.requester, Some(actor("alice")));
    let context_data = serialize_context(&cold.lock()).unwrap();
    let (state, cold) =
        checkpoint_and_reopen(create_durable_session_state(&second.session), context_data).await;
    let mut held = hydrate(&state, &cold);
    cold.lock().set(&AUTH_KEY, Some(actor("ambient-bob")));
    for option in ["continue", "stop"] {
        let result = step(
            &cold,
            held,
            Some(answer(&request_a.request_id, option)),
            &model,
            &events,
        )
        .await
        .unwrap();
        assert!(result.next.is_park());
        assert_eq!(pending(&result.session), batch_b);
        assert_eq!(get_session_token_usage(&result.session), original_usage);
        assert!(model.calls().is_empty());
        held = result.session;
    }
    let accepted = step(
        &cold,
        held,
        Some(answer(&request_b.request_id, "continue")),
        &model,
        &events,
    )
    .await
    .unwrap();
    assert!(accepted.next.is_park());
    assert_eq!(model.calls().len(), 1);
    assert!(get_pending_input_batches(accepted.session.state.as_ref()).is_empty());
    let granted = get_session_runtime_usage_limits(&accepted.session);
    assert_eq!(granted.input_tokens, Some(24));
    let before_duplicate_usage = get_session_token_usage(&accepted.session);
    let before_duplicate_events = events.lock().len();
    let duplicate = step(
        &cold,
        accepted.session,
        Some(answer(&request_b.request_id, "continue")),
        &model,
        &events,
    )
    .await
    .unwrap();
    assert!(duplicate.next.is_park());
    // Direct Harness steps may run without new input; Session admission owns whether to run.
    // The stale answer must grant nothing, regardless of that ordinary model invocation.
    assert_eq!(model.calls().len(), 2);
    assert_eq!(
        get_session_runtime_usage_limits(&duplicate.session),
        granted
    );
    assert!(get_pending_input_batches(duplicate.session.state.as_ref()).is_empty());
    let after_duplicate_usage = get_session_token_usage(&duplicate.session);
    assert_eq!(
        after_duplicate_usage.input_tokens,
        before_duplicate_usage.input_tokens + 1
    );
    assert_eq!(
        after_duplicate_usage.output_tokens,
        before_duplicate_usage.output_tokens + 1
    );
    assert!(
        !events.lock()[before_duplicate_events..]
            .iter()
            .any(|event| {
                matches!(
                    event,
                    StreamEventBody::InputResolved(_) | StreamEventBody::InputRequested(_)
                )
            })
    );
    let requested = events
        .lock()
        .iter()
        .filter_map(|event| {
            if let StreamEventBody::InputRequested(data) = event {
                Some(data.clone())
            } else {
                None
            }
        })
        .collect::<Vec<_>>();
    assert_eq!(requested.len(), 2);
    assert_eq!(requested[0].requests[0].request_id, request_a.request_id);
    assert_eq!(requested[1].requests[0].request_id, request_b.request_id);
}
