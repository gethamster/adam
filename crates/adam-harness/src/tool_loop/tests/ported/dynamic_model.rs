//! `tool-loop.test.ts` dynamic model selection cases, ported 1:1 on the scripted model.

use super::*;
use adam_context::keys::{
    LIVE_STEP_DYNAMIC_MODEL_SELECTION_KEY, LiveDynamicModelSelection,
    SESSION_DYNAMIC_MODEL_REFERENCE_KEY,
};
use adam_definitions::agent::{ModelInstance, Reasoning};

type ResolvedWith = StdArc<PlMutex<Vec<(JsonValue, Option<ModelInstance>)>>>;

#[derive(Default)]
struct CancellationErrorRecorder(std::sync::atomic::AtomicUsize);

impl crate::types::HarnessInstrumentation for CancellationErrorRecorder {
    fn record_error(&self, _: &HarnessError) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

#[tokio::test]
async fn propagates_resolver_cancellation_before_failure_reporting_with_a_live_signal() {
    for mode in [RunMode::Conversation, RunMode::Task] {
        for emit in [false, true] {
            for dynamic in [false, true] {
                for wrapped in [false, true] {
                    assert_resolver_cancellation(mode, emit, dynamic, wrapped).await;
                }
            }
        }
    }
}

async fn assert_resolver_cancellation(mode: RunMode, emit: bool, dynamic: bool, wrapped: bool) {
    let (_log_guard, logs) = super::logging::capture_logs();
    let model = ok_model();
    let collector = EventCollector::new();
    let (mut config, _) = dynamic_config(&model, &collector);
    config.mode = mode;
    config.handle_event = emit.then(|| collector.emit_fn());
    let abort = adam_definitions::context::CancelToken::new();
    config.abort = Some(abort.clone());
    let instrumentation = StdArc::new(CancellationErrorRecorder::default());
    config.instrumentation = Some(instrumentation.clone());
    let cancellation = HarnessError::turn_cancelled();
    let expected = if wrapped {
        HarnessError::dynamic_model_selection(cancellation)
    } else {
        cancellation
    };
    let error = expected.clone();
    if dynamic {
        config.dispatch_dynamic_model_event = Some(Arc::new(move |_| {
            let error = error.clone();
            Box::pin(async move { Err(error) })
        }));
    } else {
        config.resolve_model = Arc::new(move |_, _| {
            let error = error.clone();
            Box::pin(async move { Err(error) })
        });
    }
    let result = adam_context::scoped(
        context_with(|_| {}),
        ToolLoopHarness::new(config).run_step(test_session(), Some(user_input("Hi"))),
    )
    .await
    .expect_err("resolver cancellation must propagate");
    assert_eq!(format!("{result:?}"), format!("{expected:?}"));
    assert!(!abort.is_cancelled());
    assert!(super::logging::logged(&logs, "model selection failed terminally").is_empty());
    assert_eq!(
        instrumentation.0.load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    assert!(
        !collector
            .types()
            .iter()
            .any(|kind| kind.ends_with(".failed"))
    );
    assert_eq!(model.calls(), 0);
}

/// A resolver that records the reference (as eve JSON) and live instance it was asked for.
fn recording_resolver(model: &StdArc<ScriptedModel>) -> (ResolveModelFn, ResolvedWith) {
    let calls: ResolvedWith = StdArc::new(PlMutex::new(Vec::new()));
    let log = StdArc::clone(&calls);
    let model: SharedModel = model.clone();
    let resolve: ResolveModelFn = Arc::new(move |reference, instance| {
        log.lock()
            .push((serde_json::to_value(&reference).unwrap(), instance));
        let model = model.clone();
        Box::pin(async move { Ok(model) })
    });
    (resolve, calls)
}

/// eve's plain `{ id, contextWindowTokens, ... }` reference, completed with adam's routing.
fn full(value: JsonValue) -> JsonValue {
    let mut full = serde_json::to_value(model_reference()).unwrap();
    for (key, field) in value.as_object().unwrap() {
        full[key] = field.clone();
    }
    full
}

fn reference(value: JsonValue) -> RuntimeModelReference {
    serde_json::from_value(full(value)).unwrap()
}

fn dynamic_session() -> HarnessSession {
    let mut session = test_session();
    session.agent.dynamic_model = Some(true);
    session.agent.model_reference = None;
    session.agent.system = "You are a test assistant.".into();
    session.compaction.threshold = 90_000;
    session
}

fn dynamic_config(
    model: &StdArc<ScriptedModel>,
    collector: &StdArc<EventCollector>,
) -> (ToolLoopHarnessConfig, ResolvedWith) {
    let (resolve, calls) = recording_resolver(model);
    let mut config = ToolLoopHarnessConfig::new(
        RunMode::Conversation,
        tool_map(vec![inline_tool("add", json!("42"))]),
        resolve,
    );
    config.handle_event = Some(collector.emit_fn());
    config.clock = Arc::new(TestClock);
    config.deployment_host = None;
    (config, calls)
}

async fn uses_dynamic_model_selection_and_reasoning_for_the_model_call(
    reasoning: Option<Reasoning>,
) {
    let model = ok_model();
    let collector = EventCollector::new();
    let (mut config, resolved) = dynamic_config(&model, &collector);
    let mut selected = json!({
        "contextWindowTokens": 200_000,
        "id": "openai/gpt-5",
        "providerOptions": { "openai": { "parallelToolCalls": false } },
    });
    if let Some(reasoning) = reasoning {
        selected["reasoning"] = serde_json::to_value(reasoning).unwrap();
    }
    let dispatched = StdArc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = StdArc::clone(&dispatched);
    let selection = selected.clone();
    config.dispatch_dynamic_model_event = Some(Arc::new(move |input| {
        counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(input.event.event_type(), "step.started");
        assert_eq!(
            serde_json::to_value(input.messages.last().unwrap()).unwrap(),
            json!({ "content": "Hi", "kind": "user", "role": "user" })
        );
        input.ctx.lock().set_virtual_context(
            &LIVE_STEP_DYNAMIC_MODEL_SELECTION_KEY,
            Some(LiveDynamicModelSelection {
                model: Some(
                    serde_json::from_value(json!({ "provider": "openai", "modelId": "gpt-5" }))
                        .unwrap(),
                ),
                reference: reference(selection.clone()),
            }),
        );
        Box::pin(async { Ok(()) })
    }));
    let mut session = dynamic_session();
    session.agent.reasoning = Some(Reasoning::High);

    let result = adam_context::scoped(
        context_with(|_| {}),
        ToolLoopHarness::new(config).run_step(session, Some(user_input("Hi"))),
    )
    .await
    .unwrap();

    let request = last_request(&model);
    assert_eq!(
        request.reasoning,
        Some(reasoning.unwrap_or(Reasoning::High))
    );
    assert_eq!(
        request.provider_namespace("openai").cloned(),
        Some(object(json!({ "parallelToolCalls": false })))
    );
    assert_eq!(dispatched.load(std::sync::atomic::Ordering::SeqCst), 1);
    // Adapted: eve hands the live `LanguageModel` straight to the agent; adam resolves the live
    // instance through `resolve_model`, so the resolver sees the selection with its instance.
    let resolved = resolved.lock();
    assert_eq!(resolved.len(), 1);
    assert_eq!(
        resolved[0].1.as_ref().map(|i| i.model_id.as_str()),
        Some("gpt-5")
    );
    assert_eq!(
        serde_json::to_value(&result.session.agent.model_reference).unwrap(),
        full(selected)
    );
    assert_eq!(result.session.compaction.threshold, 180_000);
}

#[tokio::test]
async fn uses_dynamic_model_selection_and_reasoning_undefined_for_the_model_call() {
    uses_dynamic_model_selection_and_reasoning_for_the_model_call(None).await;
}

#[tokio::test]
async fn uses_dynamic_model_selection_and_reasoning_low_for_the_model_call() {
    uses_dynamic_model_selection_and_reasoning_for_the_model_call(Some(Reasoning::Low)).await;
}

#[tokio::test]
async fn uses_dynamic_model_selection_and_reasoning_provider_default_for_the_model_call() {
    uses_dynamic_model_selection_and_reasoning_for_the_model_call(Some(Reasoning::ProviderDefault))
        .await;
}

fn session_selection(value: JsonValue) -> adam_context::SharedContext {
    context_with(|ctx| {
        ctx.set(&SESSION_DYNAMIC_MODEL_REFERENCE_KEY, Some(reference(value)));
    })
}

#[tokio::test]
async fn uses_session_scoped_dynamic_model_selection_for_the_model_call() {
    let selected = json!({
        "contextWindowTokens": 200_000,
        "id": "selected-model",
        "providerOptions": { "gateway": { "order": ["openai"] } },
    });
    let model = ok_model();
    let collector = EventCollector::new();
    let (config, resolved) = dynamic_config(&model, &collector);

    let result = adam_context::scoped(
        session_selection(selected.clone()),
        ToolLoopHarness::new(config).run_step(dynamic_session(), Some(user_input("Hi"))),
    )
    .await
    .unwrap();

    assert_eq!(model.calls(), 1);
    let resolved = resolved.lock();
    assert_eq!(resolved[0].0, full(selected.clone()));
    assert_eq!(
        serde_json::to_value(&result.session.agent.model_reference).unwrap(),
        full(selected)
    );
    assert_eq!(result.session.compaction.threshold, 180_000);
}

#[tokio::test]
async fn keeps_the_compaction_threshold_stable_and_fails_when_no_dynamic_selection_remains() {
    let model = ok_model();
    let collector = EventCollector::new();
    let (mut config, _) = dynamic_config(&model, &collector);
    // eve's config has no `handleEvent`, so the failure rejects instead of emitting a cascade.
    config.handle_event = None;
    let harness = ToolLoopHarness::new(config);
    let ctx = session_selection(json!({ "contextWindowTokens": 200_000, "id": "selected-model" }));

    let first = adam_context::scoped(
        ctx.clone(),
        harness.run_step(dynamic_session(), Some(user_input("Hi"))),
    )
    .await
    .unwrap();
    assert_eq!(first.session.compaction.threshold, 180_000);

    // Regression: the threshold used to compound (360k) on every extra step.
    let second = adam_context::scoped(
        ctx.clone(),
        harness.run_step(first.session, Some(user_input("Again"))),
    )
    .await
    .unwrap();
    assert_eq!(second.session.compaction.threshold, 180_000);

    ctx.lock().set(&SESSION_DYNAMIC_MODEL_REFERENCE_KEY, None);
    let error = adam_context::scoped(
        ctx,
        harness.run_step(second.session, Some(user_input("Back"))),
    )
    .await
    .expect_err("no dynamic selection remains");
    assert!(
        error
            .to_string()
            .contains("Dynamic model selection is required"),
        "{error}"
    );
}

#[tokio::test]
async fn passes_projected_history_and_incoming_input_to_turn_started_on_every_turn() {
    let model = ScriptedModel::new(|_, _| Ok(reply("ok", FinishReason::Stop)));
    let snapshots: StdArc<PlMutex<Vec<JsonValue>>> = StdArc::new(PlMutex::new(Vec::new()));
    let log = StdArc::clone(&snapshots);
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &EventCollector::new(),
    );
    config.handle_event = Some(Arc::new(move |event, messages| {
        if event.event_type() == "turn.started" {
            log.lock().push(serde_json::to_value(messages).unwrap());
        }
        Box::pin(async { Ok(()) })
    }));
    let hidden = ModelMessage::user_text("Hidden context");
    let hidden_projection = hidden.clone();
    config.history_projector = Some(Arc::new(move |messages, _state| {
        messages
            .iter()
            .filter(|message| **message != hidden_projection)
            .cloned()
            .collect()
    }));
    let harness = ToolLoopHarness::new(config);
    let mut session = test_session();
    session.history = vec![hidden].into();

    let first = harness
        .run_step(session, Some(user_input("Hello")))
        .await
        .unwrap();
    harness
        .run_step(
            first.session,
            Some(StepInput {
                context: Some(vec!["Current context".into()]),
                message: Some(UserContent::Text("Follow up".into())),
                ..StepInput::default()
            }),
        )
        .await
        .unwrap();

    assert_eq!(
        *snapshots.lock(),
        vec![
            json!([{ "content": "Hello", "kind": "user", "role": "user" }]),
            json!([
                { "content": "Hello", "kind": "user", "role": "user" },
                { "content": [{ "type": "text", "text": "ok" }], "role": "assistant" },
                { "content": "Current context", "kind": "context.instruction", "role": "user" },
                { "content": "Follow up", "kind": "user", "role": "user" },
            ]),
        ]
    );
}

fn assert_parked_by_a_failed_model_choice(result: &StepResult, collector: &StdArc<EventCollector>) {
    assert!(matches!(result.next, StepNext::Park), "{:?}", result.next);
    assert_eq!(result.settled_turn.as_ref().unwrap().is_error, Some(true));
    let data = &event_json(collector, "turn.failed")["data"];
    assert_eq!(data["code"], json!("MODEL_SELECTION_FAILED"));
    assert_eq!(data["failure"]["code"], json!("model_choice_failed"));
    assert_eq!(data["failure"]["retryable"], json!(true));
}

/// Adapted: eve ends the session here with `session.failed`. adam fails only the turn, as for a
/// failed model call, because the person can send a message to continue.
#[tokio::test]
async fn parks_the_session_when_no_dynamic_model_selection_is_active() {
    let model = ok_model();
    let collector = EventCollector::new();
    let (config, _) = dynamic_config(&model, &collector);

    let result = adam_context::scoped(
        context_with(|_| {}),
        ToolLoopHarness::new(config).run_step(dynamic_session(), Some(user_input("Hi"))),
    )
    .await
    .unwrap();

    assert_parked_by_a_failed_model_choice(&result, &collector);
    assert_eq!(
        collector.types(),
        vec![
            "session.started",
            "turn.started",
            "message.received",
            "step.failed",
            "turn.failed",
            "session.waiting",
        ]
    );
    assert!(
        event_json(&collector, "turn.failed")["data"]["message"]
            .as_str()
            .unwrap()
            .contains("Dynamic model selection is required")
    );
    assert_eq!(model.calls(), 0);
}

/// eve: "dispatches model selection with the active turn ID when a continuation has no turn
/// input". Found a parity bug: the dispatch used `emission_state.turn_id` directly, which is
/// still empty on a continuation (no step input skips `emit_turn_preamble`, which is what
/// assigns it); fixed to go through `active_turn_id`, which mints `turn_{sequence}` in that case,
/// as eve's `activeTurnId` does.
#[tokio::test]
async fn dispatches_model_selection_with_the_active_turn_id_when_a_continuation_has_no_turn_input()
{
    let model = hello_model();
    let collector = EventCollector::new();
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    let dispatched_turn_id: StdArc<PlMutex<Option<String>>> = StdArc::new(PlMutex::new(None));
    let captured = StdArc::clone(&dispatched_turn_id);
    config.dispatch_dynamic_model_event = Some(Arc::new(move |input| {
        if let StreamEventBody::StepStarted(data) = &input.event {
            *captured.lock() = Some(data.turn_id.clone());
        }
        Box::pin(async { Ok(()) })
    }));

    adam_context::scoped(
        context_with(|_| {}),
        ToolLoopHarness::new(config).run_step(test_session(), None),
    )
    .await
    .unwrap();

    assert_eq!(*dispatched_turn_id.lock(), Some("turn_0".to_string()));
}

/// Adapted: eve ends the session here with `session.failed`. adam fails only the turn, as for a
/// failed model call, because the person can send a message to continue.
#[tokio::test]
async fn parks_the_session_when_a_turn_scoped_dynamic_model_resolver_throws() {
    let model = ok_model();
    let collector = EventCollector::new();
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    config.handle_event = Some(hooked_emit(&collector, |event| {
        if event.event_type() == "turn.started" {
            return Err(HarnessError::dynamic_model_selection(
                HarnessError::message("flag service unavailable"),
            ));
        }
        Ok(())
    }));
    let mut session = test_session();
    session.output_schema = Some(object(json!({ "type": "object" })));

    let result = ToolLoopHarness::new(config)
        .run_step(session, Some(user_input("Hi")))
        .await
        .unwrap();

    assert_parked_by_a_failed_model_choice(&result, &collector);
    assert_eq!(
        collector.types(),
        vec![
            "session.started",
            "turn.started",
            "step.failed",
            "turn.failed",
            "session.waiting",
        ]
    );
    assert_eq!(
        event_json(&collector, "turn.failed")["data"]["message"],
        json!("flag service unavailable")
    );
    assert_eq!(model.calls(), 0);
}

/// A task run and a delegated call have a caller that waits for the result: the failure is it.
#[tokio::test]
async fn a_failed_model_choice_still_ends_a_run_that_has_a_caller() {
    let model = ok_model();
    let collector = EventCollector::new();
    let (mut config, _) = dynamic_config(&model, &collector);
    config.mode = RunMode::Task;
    let result = adam_context::scoped(
        context_with(|_| {}),
        ToolLoopHarness::new(config).run_step(dynamic_session(), Some(user_input("Hi"))),
    )
    .await
    .unwrap();
    let StepNext::Done(done) = &result.next else {
        panic!("expected done, got {:?}", result.next);
    };
    assert_eq!(done.is_error, Some(true));
    assert_eq!(collector.types().last(), Some(&"session.failed"));
}
