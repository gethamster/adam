//! Real driver/harness waits with the production interval and paused monotonic time.
use super::tests::{run, settings, user};
use super::*;
use adam_model::{LanguageModel, ModelResult, ModelStream, mock::MockModel};
use adam_protocol::{FailureCode, FailureEffect, RunMode, StreamEventBody, UserContent};
use parking_lot::Mutex;
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::time::Instant;

#[derive(Default)]
struct Observed {
    calls: AtomicUsize,
    provider_results: AtomicUsize,
    active: AtomicUsize,
    signals: Mutex<Vec<CancelToken>>,
    requests: Mutex<Vec<ModelRequest>>,
}
struct Active(Arc<Observed>);
impl Drop for Active {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::SeqCst);
    }
}

struct SilentModel {
    observed: Arc<Observed>,
    open_after: Option<Duration>,
    parts: Vec<(Duration, ModelStreamPart)>,
    hang: bool,
    recover: bool,
}
impl SilentModel {
    fn quiet() -> Self {
        Self {
            observed: Default::default(),
            open_after: Some(Duration::ZERO),
            parts: vec![],
            hang: true,
            recover: false,
        }
    }
}
impl LanguageModel for SilentModel {
    fn provider(&self) -> &str {
        "watchdog-fixture"
    }
    fn model_id(&self) -> &str {
        "watchdog-native"
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<ModelStream>> {
        let index = self.observed.calls.fetch_add(1, Ordering::SeqCst);
        self.observed
            .signals
            .lock()
            .push(request.abort.clone().unwrap());
        self.observed.requests.lock().push(request.clone());
        let observed = self.observed.clone();
        Box::pin(async move {
            observed.active.fetch_add(1, Ordering::SeqCst);
            let active = Active(observed);
            if self.recover && index > 0 {
                let mut stream = MockModel::text("recovered").stream(request).await?;
                return Ok(Box::pin(async_stream::stream! {
                    let _active = active;
                    while let Some(part) = stream.next().await { yield part; }
                }) as ModelStream);
            }
            match self.open_after {
                Some(delay) => tokio::time::sleep(delay).await,
                None => std::future::pending::<()>().await,
            }
            let parts = self.parts.clone();
            let hang = self.hang;
            Ok(Box::pin(async_stream::stream! {
                let _active = active;
                for (delay, part) in parts {
                    tokio::time::sleep(delay).await;
                    if matches!(&part,ModelStreamPart::ToolResult{..}) { _active.0.provider_results.fetch_add(1,Ordering::SeqCst); }
                    yield Ok(part);
                }
                if hang { std::future::pending::<()>().await; }
            }) as ModelStream)
        })
    }
}
fn configured(model: SilentModel, tools: ModelToolSet) -> (ModelCallSettings, Arc<Observed>) {
    let observed = model.observed.clone();
    let mut options = settings(MockModel::text("unused"), tools);
    options.model = Arc::new(model);
    (options, observed)
}
fn delta(text: &str) -> ModelStreamPart {
    ModelStreamPart::TextDelta {
        id: "answer".into(),
        delta: text.into(),
    }
}
fn finish() -> ModelStreamPart {
    ModelStreamPart::Finish {
        finish_reason: FinishReason::Stop,
        usage: Default::default(),
        provider_metadata: None,
    }
}
async fn bounded_run(
    options: ModelCallSettings,
) -> (Vec<HarnessStreamPart>, HarnessResult<HarnessStepResult>) {
    tokio::time::timeout(
        MODEL_OUTPUT_TIMEOUT * 4,
        Box::pin(run(options, vec![user("Keep this request")])),
    )
    .await
    .expect("driver must settle its bounded output wait")
}
fn assert_stalled(error: &HarnessError) {
    use crate::model_call_error::{
        ModelCallErrorClass, classify_model_call_error, describe_model_call_failure,
    };
    assert!(error.is_model_stream_stalled(), "{error:?}");
    assert_eq!(classify_model_call_error(error), ModelCallErrorClass::Retry);
    let failure = describe_model_call_failure(error);
    assert_eq!(failure.code, FailureCode::ModelCallOutcomeUnknown);
    assert_eq!(failure.effect, FailureEffect::Unknown);
    assert!(failure.retryable);
}
fn assert_released(observed: &Observed) {
    assert_eq!(observed.active.load(Ordering::SeqCst), 0);
    assert_eq!(observed.calls.load(Ordering::SeqCst), 1);
    assert!(observed.signals.lock()[0].is_cancelled());
}

#[tokio::test(start_paused = true)]
async fn never_opening_provider_times_out_and_releases_only_its_attempt() {
    let mut model = SilentModel::quiet();
    model.open_after = None;
    let (options, observed) = configured(model, Default::default());
    let parent = options.abort.clone();
    let start = Instant::now();
    let (_, result) = bounded_run(options).await;
    assert_stalled(&result.unwrap_err());
    assert_eq!(start.elapsed(), MODEL_OUTPUT_TIMEOUT);
    assert!(!parent.is_cancelled());
    assert_released(&observed);
}

#[tokio::test(start_paused = true)]
async fn opening_and_first_provider_part_share_the_same_deadline() {
    let mut model = SilentModel::quiet();
    model.open_after = Some(Duration::from_secs(500));
    model.parts = vec![(Duration::from_secs(150), delta("too late"))];
    let (options, observed) = configured(model, Default::default());
    let start = Instant::now();
    let (parts, result) = bounded_run(options).await;
    assert_stalled(&result.unwrap_err());
    assert_eq!(start.elapsed(), MODEL_OUTPUT_TIMEOUT);
    assert!(
        !parts
            .iter()
            .any(|part| matches!(part, HarnessStreamPart::TextDelta { .. }))
    );
    assert_released(&observed);
}

#[tokio::test(start_paused = true)]
async fn each_provider_part_rearms_the_inactivity_deadline() {
    let mut model = SilentModel::quiet();
    model.hang = false;
    model.parts = vec![
        (Duration::from_secs(590), delta("one")),
        (Duration::from_secs(590), delta("two")),
        (Duration::ZERO, finish()),
    ];
    let (options, observed) = configured(model, Default::default());
    let start = Instant::now();
    let (_, result) = bounded_run(options).await;
    assert_eq!(result.unwrap().text, "onetwo");
    assert_eq!(start.elapsed(), Duration::from_secs(1180));
    assert_eq!(observed.active.load(Ordering::SeqCst), 0);
    assert!(!observed.signals.lock()[0].is_cancelled());
}

#[tokio::test(start_paused = true)]
async fn silence_after_a_provider_part_stalls_without_waiting_for_eof() {
    let mut model = SilentModel::quiet();
    model.parts = vec![(Duration::from_secs(7), delta("partial"))];
    let (options, observed) = configured(model, Default::default());
    let start = Instant::now();
    let (parts, result) = bounded_run(options).await;
    assert_stalled(&result.unwrap_err());
    assert_eq!(
        start.elapsed(),
        MODEL_OUTPUT_TIMEOUT + Duration::from_secs(7)
    );
    assert!(
        parts
            .iter()
            .any(|part| matches!(part,HarnessStreamPart::TextDelta{text} if text=="partial"))
    );
    assert_released(&observed);
}

fn tool_model(hang: bool) -> SilentModel {
    let mut model = SilentModel::quiet();
    model.hang = hang;
    model.parts = vec![(
        Duration::ZERO,
        ModelStreamPart::ToolCall {
            tool_call_id: "one-effect".into(),
            tool_name: "effect".into(),
            input: json!({}),
            raw_input: "{}".into(),
            provider_executed: false,
            invalid: None,
            provider_metadata: None,
        },
    )];
    if !hang {
        model.parts.push((Duration::ZERO, finish()));
    }
    model
}
fn long_tool(effects: Arc<AtomicUsize>, critical: bool) -> ModelToolSet {
    let mut tool = ModelTool::client_side(
        "effect",
        None,
        json!({"type":"object"}).as_object().unwrap().clone(),
    );
    tool.execute = Some(Arc::new(move |_, _| {
        let effects = effects.clone();
        Box::pin(async move {
            effects.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(MODEL_OUTPUT_TIMEOUT * 2).await;
            if critical {
                return Err(ToolError::Other(Box::new(HarnessError::boundary_hook(
                    HarnessError::message("Exact cleanup remains pending."),
                ))));
            }
            Ok(NormalizedToolOutcome::Value(json!({"effect":"kept"})))
        })
    }));
    IndexMap::from([("effect".into(), tool)])
}

#[tokio::test(start_paused = true)]
async fn long_inline_work_is_excluded_and_output_watchdog_resumes_after_completion() {
    let effects = Arc::new(AtomicUsize::new(0));
    let (options, observed) = configured(tool_model(true), long_tool(effects.clone(), false));
    let start = Instant::now();
    let (_, result) = bounded_run(options).await;
    let result = result.unwrap();
    assert_stalled(&result.interrupted.as_ref().unwrap().0);
    assert_eq!(start.elapsed(), MODEL_OUTPUT_TIMEOUT * 3);
    assert_eq!(result.tool_results.len(), 1);
    assert_eq!(result.tool_results[0].output, json!({"effect":"kept"}));
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert_released(&observed);
}

#[tokio::test(start_paused = true)]
async fn poststream_inline_completion_has_no_provider_output_deadline() {
    let effects = Arc::new(AtomicUsize::new(0));
    let (options, observed) = configured(tool_model(false), long_tool(effects.clone(), false));
    let start = Instant::now();
    let (_, result) = bounded_run(options).await;
    let result = result.unwrap();
    assert!(result.interrupted.is_none());
    assert_eq!(result.tool_results.len(), 1);
    assert_eq!(start.elapsed(), MODEL_OUTPUT_TIMEOUT * 2);
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert_eq!(observed.active.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn native_cleanup_boundary_wins_over_a_silent_provider() {
    let effects = Arc::new(AtomicUsize::new(0));
    let (options, observed) = configured(tool_model(true), long_tool(effects, true));
    let (_, result) = bounded_run(options).await;
    assert!(result.unwrap_err().is_boundary_hook());
    assert_released(&observed);
}

#[tokio::test(start_paused = true)]
async fn explicit_cancellation_keeps_its_meaning_instead_of_becoming_a_stall() {
    let (options, observed) = configured(SilentModel::quiet(), Default::default());
    let abort = options.abort.clone();
    let task = tokio::spawn(async move { bounded_run(options).await });
    while observed.calls.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    tokio::time::advance(Duration::from_secs(599)).await;
    abort.cancel();
    let (_, result) = task.await.unwrap();
    let error = result.unwrap_err();
    assert!(
        matches!(
            &error, HarnessError::Model(cause) if matches!(**cause, adam_model::ModelError::Aborted)
        ),
        "{error:?}"
    );
    assert!(!error.is_model_stream_stalled());
    assert_released(&observed);
}

#[test]
fn serialized_stall_name_does_not_grant_the_native_retry_classification() {
    let error = HarnessError::Shape(crate::error::ErrorShape {
        name: Some("ModelStreamStalledError".into()),
        message: "provider text".into(),
        ..Default::default()
    });
    assert!(!error.is_model_stream_stalled());
    assert_eq!(
        crate::model_call_error::classify_model_call_error(&error),
        crate::model_call_error::ModelCallErrorClass::Recoverable
    );
}

#[derive(Default)]
struct Clock {
    sleeps: Mutex<Vec<u64>>,
}
impl crate::types::HarnessClock for Clock {
    fn now_ms(&self) -> u64 {
        1_767_225_600_000
    }
    fn random_unit(&self) -> f64 {
        0.0
    }
    fn sleep(&self, ms: u64) -> BoxFuture<'static, ()> {
        self.sleeps.lock().push(ms);
        Box::pin(tokio::time::sleep(Duration::from_millis(ms)))
    }
}
fn session() -> crate::types::HarnessSession {
    crate::types::HarnessSession {
        session_id: "watchdog-session".into(),
        continuation_token: "watchdog-native".into(),
        agent: crate::types::SessionAgent {
            model_reference: Some(adam_context::keys::RuntimeModelReference {
                model: adam_compiler::manifest::CompiledRuntimeModelReference {
                    id: "watchdog-native".into(),
                    routing: adam_definitions::agent::ModelRouting::External {
                        provider: "watchdog-fixture".into(),
                    },
                    context_window_tokens: None,
                    max_output_tokens: None,
                    provider_options: None,
                    prompt_cache_ttl: None,
                    source: None,
                },
                reasoning: None,
            }),
            ..Default::default()
        },
        compaction: crate::types::CompactionConfig {
            recent_window_size: 10,
            threshold: 100_000,
            ..Default::default()
        },
        ..Default::default()
    }
}
fn harness(
    model: SilentModel,
    mode: RunMode,
    tools: crate::types::HarnessToolMap,
) -> (
    crate::ToolLoopHarness,
    Arc<Observed>,
    Arc<Clock>,
    Arc<Mutex<Vec<adam_protocol::StreamEventBody>>>,
) {
    let observed = model.observed.clone();
    let model: SharedModel = Arc::new(model);
    let mut config = crate::types::ToolLoopHarnessConfig::new(
        mode,
        tools,
        Arc::new(move |_, _| {
            let model = model.clone();
            Box::pin(async move { Ok(model) })
        }),
    );
    let clock = Arc::new(Clock::default());
    config.clock = clock.clone();
    let events = Arc::new(Mutex::new(Vec::new()));
    let emit = events.clone();
    config.handle_event = Some(Arc::new(move |event, _| {
        emit.lock().push(event);
        Box::pin(async { Ok(()) })
    }));
    (crate::ToolLoopHarness::new(config), observed, clock, events)
}

#[tokio::test(start_paused = true)]
async fn actual_harness_retries_a_native_stall_with_existing_backoff_and_current_input() {
    let mut model = SilentModel::quiet();
    model.recover = true;
    let (harness, observed, clock, events) =
        harness(model, RunMode::Conversation, Default::default());
    let result = tokio::time::timeout(
        MODEL_OUTPUT_TIMEOUT * 4,
        Box::pin(harness.run_step(
            session(),
            Some(crate::types::StepInput {
                message: Some(UserContent::text("Keep this admitted request")),
                ..Default::default()
            }),
        )),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(result.next.is_park());
    assert_eq!(observed.calls.load(Ordering::SeqCst), 2);
    assert_eq!(*clock.sleeps.lock(), vec![500]);
    assert_eq!(observed.active.load(Ordering::SeqCst), 0);
    assert!(observed.signals.lock()[0].is_cancelled());
    assert!(!observed.signals.lock()[1].is_cancelled());
    for request in observed.requests.lock().iter() {
        assert!(
            serde_json::to_string(&request.messages)
                .unwrap()
                .contains("Keep this admitted request")
        );
    }
    assert!(
        serde_json::to_string(&result.session.history)
            .unwrap()
            .contains("recovered")
    );
    assert!(
        !events
            .lock()
            .iter()
            .any(|event| event.event_type() == "turn.failed")
    );
}

#[tokio::test(start_paused = true)]
async fn persistent_silence_exhausts_existing_budgets_and_releases_native_ownership() {
    let (harness, observed, clock, events) =
        harness(SilentModel::quiet(), RunMode::Task, Default::default());
    let result = tokio::time::timeout(
        MODEL_OUTPUT_TIMEOUT * 25,
        Box::pin(harness.run_step(
            session(),
            Some(crate::types::StepInput {
                message: Some(UserContent::text("Keep this exhausted request")),
                ..Default::default()
            }),
        )),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(result.next, crate::types::StepNext::Done(_)));
    let recoveries = crate::model_call_recovery::MODEL_CALL_RECOVERY_MAX_FAILURES;
    assert_eq!(crate::tool_loop::tool_loop_model_call_max_attempts(), 3);
    assert_eq!(
        observed.calls.load(Ordering::SeqCst),
        3 * (recoveries as usize + 1)
    );
    assert_eq!(observed.active.load(Ordering::SeqCst), 0);
    assert!(
        observed
            .signals
            .lock()
            .iter()
            .all(CancelToken::is_cancelled)
    );
    let mut expected = Vec::new();
    for index in 0..=recoveries {
        expected.extend([500, 1000]);
        if index < recoveries {
            expected.push(2000 << index);
        }
    }
    assert_eq!(*clock.sleeps.lock(), expected);
    let events = serde_json::to_string(&*events.lock()).unwrap();
    assert!(events.contains("model_call_outcome_unknown"));
    assert!(events.contains("unknown"));
    assert!(
        serde_json::to_string(&result.session.history)
            .unwrap()
            .contains("Keep this exhausted request")
    );
}

#[tokio::test(start_paused = true)]
async fn completed_inline_effect_survives_stall_and_is_read_by_the_next_actual_model_call() {
    let effects = Arc::new(AtomicUsize::new(0));
    let execute = effects.clone();
    let mut tool = crate::HarnessToolDefinition::new(
        "effect",
        "Perform one effect",
        json!({"type":"object"}).as_object().unwrap().clone(),
    );
    tool.execute = Some(crate::HarnessToolDefinition::execute_fn(move |_, _| {
        let execute = execute.clone();
        async move {
            execute.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(MODEL_OUTPUT_TIMEOUT * 2).await;
            Ok(adam_definitions::tool::ToolOutcome::Value(
                json!({"effect":"kept"}),
            ))
        }
    }));
    let mut model = tool_model(true);
    model.recover = true;
    let (harness, observed, clock, _) = harness(
        model,
        RunMode::Conversation,
        std::collections::BTreeMap::from([("effect".into(), tool)]),
    );
    let mut result = tokio::time::timeout(
        MODEL_OUTPUT_TIMEOUT * 4,
        Box::pin(harness.run_step(
            session(),
            Some(crate::types::StepInput {
                message: Some(UserContent::text("Perform it once")),
                ..Default::default()
            }),
        )),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(result.next.is_continue());
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    for _ in 0..4 {
        if !result.next.is_continue() {
            break;
        }
        result = harness.run_step(result.session, None).await.unwrap();
    }
    assert!(result.next.is_park());
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert_eq!(observed.calls.load(Ordering::SeqCst), 2);
    let requests = observed.requests.lock();
    assert!(
        serde_json::to_string(&requests[1].messages)
            .unwrap()
            .contains("kept")
    );
    assert!(
        clock.sleeps.lock().is_empty(),
        "the completed effect must be adopted, not retried inside the failed call"
    );
    assert_eq!(observed.active.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn an_incomplete_stalled_answer_never_admits_a_deferred_call() {
    let effects = Arc::new(AtomicUsize::new(0));
    let mut tools = long_tool(effects.clone(), false);
    tools.get_mut("effect").unwrap().requires_completed_answer = true;
    let (options, observed) = configured(tool_model(true), tools);
    let (_, result) = bounded_run(options).await;
    assert_stalled(&result.unwrap_err());
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    assert_released(&observed);
}

#[tokio::test(start_paused = true)]
async fn steering_abandons_the_pending_attempt_without_watchdog_retry() {
    let (original, observed, clock, events) = harness(
        SilentModel::quiet(),
        RunMode::Conversation,
        Default::default(),
    );
    let steer = CancelToken::new();
    let mut config = original.config().clone();
    config.steering = Some(steer.clone());
    let harness = crate::ToolLoopHarness::new(config);
    let task = tokio::spawn(async move {
        Box::pin(harness.run_step(
            session(),
            Some(crate::types::StepInput {
                message: Some(UserContent::text("Steer before the watchdog")),
                ..Default::default()
            }),
        ))
        .await
    });
    while observed.calls.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    tokio::time::advance(Duration::from_secs(599)).await;
    steer.cancel();
    let result = task.await.unwrap().unwrap();
    assert!(result.steered);
    assert!(result.next.is_continue());
    assert_released(&observed);
    assert!(clock.sleeps.lock().is_empty());
    assert!(
        !events
            .lock()
            .iter()
            .any(|event| event.event_type() == "turn.failed")
    );
}

#[tokio::test(start_paused = true)]
async fn native_stall_preserves_completed_provider_result_once_across_history_recovery() {
    let local = Arc::new(AtomicUsize::new(0));
    let mut model = tool_model(true);
    model.recover = true;
    if let ModelStreamPart::ToolCall {
        provider_executed, ..
    } = &mut model.parts[0].1
    {
        *provider_executed = true;
    }
    model.parts.push((
        Duration::ZERO,
        ModelStreamPart::ToolResult {
            tool_call_id: "one-effect".into(),
            tool_name: "effect".into(),
            result: json!({"providerEffect":"kept"}),
            is_error: false,
        },
    ));
    let (options, observed) = configured(model, long_tool(local.clone(), false));
    let (_, result) = bounded_run(options.clone()).await;
    let result = result.unwrap();
    assert_stalled(&result.interrupted.as_ref().unwrap().0);
    assert_eq!(result.tool_results.len(), 1);
    assert!(result.tool_results[0].provider_executed);
    assert_eq!(
        result.tool_results[0].output,
        json!({"providerEffect":"kept"})
    );
    let saved = serde_json::to_vec(&result.response_messages).unwrap();
    let history: Vec<ModelMessage> = serde_json::from_slice(&saved).unwrap();
    let (_, next) = run(options, history).await;
    assert_eq!(next.unwrap().text, "recovered");
    assert_eq!(observed.calls.load(Ordering::SeqCst), 2);
    assert_eq!(observed.provider_results.load(Ordering::SeqCst), 1);
    assert_eq!(local.load(Ordering::SeqCst), 0);
    assert!(
        serde_json::to_string(&observed.requests.lock()[1].messages)
            .unwrap()
            .contains("providerEffect")
    );
    assert_eq!(observed.active.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn watchdog_does_not_promote_an_unanswered_provider_call_to_completed_work() {
    let local = Arc::new(AtomicUsize::new(0));
    let mut model = tool_model(true);
    if let ModelStreamPart::ToolCall {
        provider_executed, ..
    } = &mut model.parts[0].1
    {
        *provider_executed = true;
    }
    let (options, observed) = configured(model, long_tool(local.clone(), false));
    let (_, result) = bounded_run(options).await;
    assert_stalled(&result.unwrap_err());
    assert_eq!(observed.provider_results.load(Ordering::SeqCst), 0);
    assert_eq!(local.load(Ordering::SeqCst), 0);
    assert_released(&observed);
}

#[tokio::test(start_paused = true)]
async fn abandoned_provider_call_settles_before_actual_watchdog_replacement() {
    let mut model = tool_model(true);
    model.recover = true;
    if let ModelStreamPart::ToolCall {
        provider_executed, ..
    } = &mut model.parts[0].1
    {
        *provider_executed = true;
    }
    // A real ordering barrier publishes the provider batch before the stream stalls.
    model.parts.push((Duration::ZERO, delta("partial report")));
    let (original, observed, _, events) = harness(model, RunMode::Conversation, Default::default());
    let mut config = original.config().clone();
    let sink = config.handle_event.clone().unwrap();
    let before_replacement = observed.clone();
    config.handle_event = Some(Arc::new(move |event, messages| {
        let sink = sink.clone();
        let before_replacement = before_replacement.clone();
        Box::pin(async move {
            if matches!(&event, StreamEventBody::ActionResult(data) if data.error.as_ref().is_some_and(|error| error.code == "MODEL_CALL_ATTEMPT_ABANDONED"))
            {
                assert_eq!(before_replacement.calls.load(Ordering::SeqCst), 1);
            }
            sink(event, messages).await
        })
    }));
    let result = tokio::time::timeout(
        MODEL_OUTPUT_TIMEOUT * 4,
        Box::pin(crate::ToolLoopHarness::new(config).run_step(
            session(),
            Some(crate::types::StepInput {
                message: Some(UserContent::text("Continue safely.")),
                ..Default::default()
            }),
        )),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(observed.calls.load(Ordering::SeqCst), 2);
    let events = events.lock();
    let settled: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            StreamEventBody::ActionResult(data) if data.result.call_id() == "one-effect" => {
                Some(data)
            }
            _ => None,
        })
        .collect();
    assert_eq!(settled.len(), 1);
    assert_eq!(settled[0].status, adam_protocol::ActionResultStatus::Failed);
    assert_eq!(
        settled[0].error.as_ref().unwrap().code,
        "MODEL_CALL_ATTEMPT_ABANDONED"
    );
    assert!(
        !serde_json::to_string(&result.session.history)
            .unwrap()
            .contains("one-effect")
    );
    assert_eq!(observed.active.load(Ordering::SeqCst), 0);
    let signals = observed.signals.lock();
    assert_eq!(
        signals.len(),
        2,
        "both actual provider attempts are observed"
    );
    assert!(
        signals[0].is_cancelled(),
        "the stalled attempt released its ownership"
    );
}

#[tokio::test(start_paused = true)]
async fn output_watchdog_does_not_replace_an_already_reported_provider_refusal() {
    let mut model = SilentModel::quiet();
    model.parts = vec![(
        Duration::ZERO,
        ModelStreamPart::Error {
            message: "The model request was refused.".into(),
            error_type: Some("invalid_request_error".into()),
        },
    )];
    let (options, observed) = configured(model, Default::default());
    let (_, result) = bounded_run(options).await;
    let error = result.unwrap_err();
    assert!(!error.is_model_stream_stalled());
    assert_eq!(
        crate::model_call_error::classify_model_call_error(&error),
        crate::model_call_error::ModelCallErrorClass::Terminal
    );
    assert_released(&observed);
}
