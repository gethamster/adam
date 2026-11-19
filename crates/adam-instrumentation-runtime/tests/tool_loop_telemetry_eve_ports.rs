//! 1:1 ports of the `harness/tool-loop.test.ts` "turn trace propagation across step boundaries"
//! and "telemetry metadata" blocks.
//!
//! eve drives `createToolLoopHarness` with `declareTelemetry(..)` / `bindHookInstrumentation(..)`
//! binding a real `InstrumentationRuntime` and reads the `telemetry` option the mocked AI SDK
//! `ToolLoopAgent` was constructed with. Here the real [`ToolLoopHarness`] runs on
//! [`MockModel`] with the real [`HarnessStepInstrumentation`] of a real
//! [`InstrumentationStepScope`], the way `adam-session`'s turn step binds it: the step's
//! `session_state_patch` is applied before the run and the harness events flow through
//! [`InstrumentationStepScope::wrap_handle_event`]. What the model call is handed is read at
//! the [`HarnessInstrumentation::prepare_attempt`] seam (its `telemetry()` and runtime context).
//!
//! adam has no AI SDK, so eve's telemetry `integrations` list (the AI SDK hook bridge followed
//! by `getRegisteredTelemetryIntegrations({ sanitizeEveOtelErrors })`) has no counterpart: the
//! step lifecycle is published by the scope itself and spans come from adam's own OTel provider.
//! Those assertions are adapted to the capture decisions they encode (`recordInputs`,
//! `recordOutputs`, and the bound hooks' `captures*` flags that eve hands the bridge); the
//! `sanitizeEveOtelErrors` flag maps to [`InstrumentationStepScope::content`] not recording both
//! directions. eve mocks `trace.getTracer` / `trace.wrapSpanContext` / `context.with`; this binary
//! installs a real SDK tracer provider and reads the span contexts back.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use adam_compiler::manifest::CompiledRuntimeModelReference;
use adam_context::keys::{
    CHANNEL_INSTRUMENTATION_KEY, CONVERSATION_CONTEXT_KEY, ChannelInstrumentationProjection,
    RuntimeModelReference, SESSION_TRACE_SEED_KEY,
};
use adam_context::{ContextContainer, SharedContext, scoped, share};
use adam_definitions::BoxFuture;
use adam_definitions::agent::ModelRouting;
use adam_definitions::tool::ToolOutcome;
use adam_harness::HarnessError;
use adam_harness::error::HarnessResult;
use adam_harness::execute_tool::HarnessToolDefinition;
use adam_harness::input_request_resolution::ResolvedInputBatch;
use adam_harness::tool_loop::ToolLoopHarness;
use adam_harness::types::{
    AttemptScope, CompactionConfig, HarnessEmitFn, HarnessInstrumentation, HarnessSession,
    HarnessToolMap, PrepareAttemptInput, PreparePreambleInput, RuntimeContextInput, SessionAgent,
    StepNext, StepResult, ToolLoopHarnessConfig,
};
use adam_instrumentation::dispatch::{
    CreateInstrumentationHooksOptions, InstrumentationHooks, create_instrumentation_hooks,
};
use adam_instrumentation::lifecycle::{
    InstrumentationEvent, InstrumentationEventHandler, InstrumentationEventKind,
    InstrumentationProviderDefinition,
};
use adam_instrumentation::trace_policy::{TraceCapturePolicy, TracePolicyDecision};
use adam_instrumentation_runtime::{
    BoundInstrumentationSession, HarnessStepInstrumentation, InstrumentationRuntime,
    InstrumentationStepScope, NoInstrumentationContextRunner, StepInstrumentationInput,
    TURN_TRACE_STATE_KEY, bind_instrumentation_runtime,
};
use adam_model::SharedModel;
use adam_model::mock::{MockModel, MockModelResponse, MockModelToolCall};
use adam_protocol::conversation::{
    ConversationChannel, ConversationContext, ConversationEnvironment, InstrumentationChannelKind,
};
use adam_protocol::instrumentation::InstrumentationDecision;
use adam_protocol::message::RuntimeTraceContext;
use adam_protocol::session::SessionTraceContext;
use adam_protocol::{
    ChannelAudience, JsonObject, JsonValue, RunMode, StepInput, StreamEventBody, UserContent,
};
use adam_tracing::otel_declaration::{OtelHarnessSettings, RuntimeContextResolver};
use opentelemetry::trace::TraceContextExt;
use parking_lot::Mutex;
use serde_json::json;

const SESSION_ID: &str = "test-session";

/// A real SDK tracer provider, so `ai.eve.turn` spans carry valid, sampled span contexts.
fn install_tracer_provider() {
    static INSTALLED: OnceLock<()> = OnceLock::new();
    INSTALLED.get_or_init(|| {
        opentelemetry::global::set_tracer_provider(
            opentelemetry_sdk::trace::SdkTracerProvider::builder().build(),
        );
    });
}

// --- eve's declareTelemetry / bindHookInstrumentation ---------------------------------------

/// `declareTelemetry(config)`'s `otelSettings`.
fn otel(
    record_inputs: bool,
    record_outputs: bool,
    trace_policy: Option<TraceCapturePolicy>,
) -> OtelHarnessSettings {
    OtelHarnessSettings {
        function_id: None,
        trace_channel_requests: false,
        trace_policy,
        record_inputs,
        record_outputs,
    }
}

fn policy(decision: TracePolicyDecision) -> TraceCapturePolicy {
    Arc::new(move |_| Ok(decision))
}

fn emit(record_inputs: bool, record_outputs: bool) -> TracePolicyDecision {
    TracePolicyDecision::Emit {
        record_inputs,
        record_outputs,
    }
}

fn record(record_inputs: bool, record_outputs: bool) -> InstrumentationDecision {
    InstrumentationDecision::Record {
        record_inputs,
        record_outputs,
    }
}

fn runtime(
    settings: Option<OtelHarnessSettings>,
    hooks: Option<InstrumentationHooks>,
    runtime_context_resolvers: Vec<RuntimeContextResolver>,
) -> Arc<InstrumentationRuntime> {
    Arc::new(InstrumentationRuntime::new(
        None,
        Arc::new(|| Box::pin(async {})),
        hooks.unwrap_or_else(|| providers(Vec::new())),
        None,
        false,
        false,
        None,
        None,
        settings,
        runtime_context_resolvers,
        Arc::new(NoInstrumentationContextRunner),
        None,
        Arc::new(|| Box::pin(async {})),
    ))
}

fn providers(definitions: Vec<InstrumentationProviderDefinition>) -> InstrumentationHooks {
    create_instrumentation_hooks(
        definitions.into(),
        CreateInstrumentationHooksOptions::default(),
    )
}

type Recorded = Arc<Mutex<Vec<InstrumentationEvent>>>;

/// One provider named `name` recording `kinds`, with an optional trace policy.
fn recording_provider(
    name: &str,
    kinds: &[InstrumentationEventKind],
    trace_policy: Option<TraceCapturePolicy>,
) -> (InstrumentationProviderDefinition, Recorded) {
    let recorded = Recorded::default();
    let sink = recorded.clone();
    let handler: InstrumentationEventHandler = Arc::new(move |event, _ctx| {
        sink.lock().push(event);
        Box::pin(async {})
    });
    let events: HashMap<InstrumentationEventKind, InstrumentationEventHandler> =
        kinds.iter().map(|kind| (*kind, handler.clone())).collect();
    (
        InstrumentationProviderDefinition {
            name: name.into(),
            trace_policy,
            events,
            ..Default::default()
        },
        recorded,
    )
}

/// eve's `createInstrumentationContext(decision, audience, environment)`.
fn instrumentation_context(
    decision: Option<InstrumentationDecision>,
    audience: ChannelAudience,
    environment: ConversationEnvironment,
) -> SharedContext {
    let mut ctx = ContextContainer::new();
    ctx.set(
        &CHANNEL_INSTRUMENTATION_KEY,
        ChannelInstrumentationProjection {
            channel_type: None,
            kind: "channel:test".into(),
            metadata: JsonObject::new(),
        },
    );
    ctx.set(
        &CONVERSATION_CONTEXT_KEY,
        ConversationContext {
            audience,
            channel: ConversationChannel {
                kind: InstrumentationChannelKind::normalize(Some("channel:test")),
                name: Some("test".into()),
            },
            environment,
            mode: RunMode::Conversation,
            principal_type: "anonymous".into(),
        },
    );
    if let Some(decision) = decision {
        ctx.set(&SESSION_TRACE_SEED_KEY, trace_seed(decision));
    }
    share(ctx)
}

fn trace_seed(decision: InstrumentationDecision) -> SessionTraceContext {
    SessionTraceContext {
        trace_flags: u32::from(matches!(decision, InstrumentationDecision::Record { .. })),
        decision: Some(decision),
        forwarded_trace_policy: None,
        span_id: "1".repeat(16),
        trace_id: "2".repeat(32),
    }
}

fn default_context() -> SharedContext {
    instrumentation_context(
        None,
        ChannelAudience::Unknown,
        ConversationEnvironment::Production,
    )
}

/// Binds `runtime` to `ctx` for the `test-agent`/`test-session` identity and opens one step.
async fn begin_step(
    runtime: Arc<InstrumentationRuntime>,
    ctx: &SharedContext,
    has_input: bool,
    session_state: Option<JsonObject>,
) -> Arc<InstrumentationStepScope> {
    bind_instrumentation_runtime(
        Some(runtime),
        ctx,
        BoundInstrumentationSession {
            agent_name: "test-agent".into(),
            root_session_id: SESSION_ID.into(),
            session_id: SESSION_ID.into(),
        },
    )
    .expect("a bound runtime")
    .prepare_execution()
    .begin_step(StepInstrumentationInput {
        environment: "production".into(),
        adam_version: "0.0.0-test".into(),
        has_input,
        session_id: SESSION_ID.into(),
        session_state,
    })
    .await
}

// --- the harness run -------------------------------------------------------------------------

/// [`HarnessStepInstrumentation`] plus a record of what each model-call attempt was handed.
struct Observed {
    inner: HarnessStepInstrumentation,
    attempts: Mutex<Vec<(PrepareAttemptInput, Option<JsonObject>)>>,
}

impl HarnessInstrumentation for Observed {
    fn record_error(&self, error: &HarnessError) {
        self.inner.record_error(error);
    }
    fn set_turn_id(&self, turn_id: &str) {
        self.inner.set_turn_id(turn_id);
    }
    fn prepare_preamble(
        &self,
        input: PreparePreambleInput,
    ) -> BoxFuture<'_, HarnessResult<Option<RuntimeTraceContext>>> {
        self.inner.prepare_preamble(input)
    }
    fn publish_input_resolutions(
        &self,
        batch: &ResolvedInputBatch,
        session_id: &str,
    ) -> BoxFuture<'_, HarnessResult<()>> {
        self.inner.publish_input_resolutions(batch, session_id)
    }
    fn prepare_attempt(&self, input: PrepareAttemptInput) -> Option<Arc<dyn AttemptScope>> {
        let attempt = self.inner.prepare_attempt(input.clone());
        let telemetry = attempt.as_ref().and_then(|attempt| attempt.telemetry());
        self.attempts.lock().push((input, telemetry));
        attempt
    }
    fn captures_model_input(&self) -> bool {
        self.inner.captures_model_input()
    }
    fn resolve_runtime_context(
        &self,
        input: &RuntimeContextInput,
    ) -> Result<JsonObject, adam_definitions::BoxError> {
        self.inner.resolve_runtime_context(input)
    }
    fn wrap_handle_event(&self, base: HarnessEmitFn, turn_id: &str) -> HarnessEmitFn {
        self.inner.wrap_handle_event(base, turn_id)
    }
}

struct Run {
    result: StepResult,
    events: Vec<StreamEventBody>,
    attempts: Vec<(PrepareAttemptInput, Option<JsonObject>)>,
}

impl Run {
    /// The telemetry the first model call was handed.
    fn telemetry(&self) -> JsonObject {
        self.attempts[0].1.clone().expect("model-call telemetry")
    }
    fn content(&self) -> (bool, bool) {
        let telemetry = self.telemetry();
        (
            telemetry["recordInputs"].as_bool().unwrap(),
            telemetry["recordOutputs"].as_bool().unwrap(),
        )
    }
    fn event(&self, event_type: &str) -> JsonValue {
        let event = self
            .events
            .iter()
            .find(|event| event.event_type() == event_type)
            .unwrap_or_else(|| panic!("{event_type} not emitted"));
        serde_json::to_value(event).unwrap()["data"].clone()
    }
}

fn test_session() -> HarnessSession {
    HarnessSession {
        agent: SessionAgent {
            model_reference: Some(RuntimeModelReference {
                model: CompiledRuntimeModelReference {
                    id: "test-model".into(),
                    routing: ModelRouting::External {
                        provider: "eve-mock".into(),
                    },
                    context_window_tokens: None,
                    max_output_tokens: None,
                    provider_options: None,
                    prompt_cache_ttl: None,
                    source: None,
                },
                reasoning: None,
            }),
            system: "test".into(),
            ..SessionAgent::default()
        },
        compaction: CompactionConfig {
            recent_window_size: 10,
            threshold: 100_000,
            ..CompactionConfig::default()
        },
        continuation_token: "http:test".into(),
        session_id: SESSION_ID.into(),
        ..HarnessSession::default()
    }
}

fn message(text: &str) -> Option<StepInput> {
    Some(StepInput {
        message: Some(UserContent::Text(text.into())),
        ..StepInput::default()
    })
}

fn hello() -> MockModel {
    MockModel::text("Hello!")
}

/// The first call asks for `name`, every later call answers `Done!`.
fn calls_then_done(call_id: &'static str, name: &'static str, input: JsonValue) -> MockModel {
    MockModel::respond(move |request| {
        if request.tool_results.is_empty() && request.prior_model_calls == 0 {
            MockModelResponse {
                tool_calls: vec![MockModelToolCall {
                    id: Some(call_id.into()),
                    ..MockModelToolCall::new(name, input.clone())
                }],
                ..Default::default()
            }
        } else {
            MockModelResponse::from("Done!")
        }
    })
}

fn add_tool() -> HarnessToolMap {
    let mut add = HarnessToolDefinition::new(
        "add",
        "Adds numbers",
        json!({ "type": "object" }).as_object().unwrap().clone(),
    );
    add.execute = Some(HarnessToolDefinition::execute_fn(
        |_input, _options| async { Ok(ToolOutcome::Value(json!("42"))) },
    ));
    [("add".to_string(), add)].into_iter().collect()
}

/// eve's `createDelegationToolMap()`'s declared `delegate` subagent tool.
fn delegation_tools() -> HarnessToolMap {
    let mut tools = add_tool();
    let mut delegate = HarnessToolDefinition::new(
        "delegate",
        "Delegate to a subagent.",
        json!({ "type": "object" }).as_object().unwrap().clone(),
    );
    delegate.workflow_id = Some("workflow//./agent/subagents/researcher//execute".into());
    tools.insert("delegate".into(), delegate);
    tools
}

/// Runs one harness step under `scope`, the way `adam-session`'s turn step binds it.
async fn run_step(
    scope: &Arc<InstrumentationStepScope>,
    ctx: &SharedContext,
    mut session: HarnessSession,
    input: Option<StepInput>,
    model: MockModel,
    tools: HarnessToolMap,
) -> Run {
    if let Some((key, value)) = scope.session_state_patch() {
        let mut state = session.state.clone().unwrap_or_default();
        state.insert(key, value);
        session.state = Some(state);
    }
    let model: SharedModel = Arc::new(model);
    let mut config = ToolLoopHarnessConfig::new(
        RunMode::Conversation,
        tools,
        Arc::new(move |_reference, _instance| {
            let model = model.clone();
            Box::pin(async move { Ok(model) })
        }),
    );
    let events: Arc<Mutex<Vec<StreamEventBody>>> = Arc::default();
    let sink = events.clone();
    let base: HarnessEmitFn = Arc::new(move |event, _messages| {
        sink.lock().push(event);
        Box::pin(async { Ok(()) })
    });
    let publisher = scope.wrap_handle_event(base, "");
    let event_context = ctx.clone();
    config.handle_event = Some(Arc::new(move |event, messages| {
        let publisher = publisher.clone();
        let ctx = event_context.clone();
        // The production instrumentation session sink binds its retained context per event.
        Box::pin(async move { scoped(ctx, publisher(event, messages)).await })
    }));
    config.deployment_host = None;
    let observed = Arc::new(Observed {
        inner: HarnessStepInstrumentation::new(scope.clone()),
        attempts: Mutex::default(),
    });
    config.instrumentation = Some(observed.clone());
    let result = scoped(
        ctx.clone(),
        ToolLoopHarness::new(config).run_step(session, input),
    )
    .await
    .expect("the step runs");
    scope.finish();
    let attempts = observed.attempts.lock().clone();
    let events = events.lock().clone();
    Run {
        result,
        events,
        attempts,
    }
}

fn stored_turn_trace(session: &HarnessSession) -> Option<JsonValue> {
    session.state.as_ref()?.get(TURN_TRACE_STATE_KEY).cloned()
}

fn assert_trace_shape(trace: &JsonValue) {
    assert_eq!(trace["traceId"].as_str().map(str::len), Some(32), "{trace}");
    assert_eq!(trace["spanId"].as_str().map(str::len), Some(16), "{trace}");
    assert!(trace["traceFlags"].is_u64(), "{trace}");
}

// --- turn trace propagation across step boundaries -----------------------------------------

#[tokio::test]
async fn stores_turn_trace_state_on_session_when_telemetry_is_enabled() {
    install_tracer_provider();
    let ctx = default_context();
    let scope = begin_step(
        runtime(
            Some(otel(false, false, Some(policy(true.into())))),
            None,
            Vec::new(),
        ),
        &ctx,
        true,
        None,
    )
    .await;

    let run = run_step(
        &scope,
        &ctx,
        test_session(),
        message("add stuff"),
        calls_then_done("call-1", "add", json!({})),
        add_tool(),
    )
    .await;

    assert!(
        matches!(run.result.next, StepNext::Continue),
        "{:?}",
        run.result.next
    );
    assert_trace_shape(&stored_turn_trace(&run.result.session).expect("turn trace state"));
}

#[tokio::test]
async fn does_not_store_turn_trace_state_when_telemetry_is_disabled() {
    install_tracer_provider();
    let ctx = default_context();
    let scope = begin_step(runtime(None, None, Vec::new()), &ctx, true, None).await;

    let run = run_step(
        &scope,
        &ctx,
        test_session(),
        message("add stuff"),
        calls_then_done("call-1", "add", json!({})),
        add_tool(),
    )
    .await;

    assert!(
        matches!(run.result.next, StepNext::Continue),
        "{:?}",
        run.result.next
    );
    assert_eq!(stored_turn_trace(&run.result.session), None);
}

#[tokio::test]
async fn continuation_step_restores_the_persisted_parent_as_a_remote_trace_context() {
    install_tracer_provider();
    let ctx = default_context();
    let settings = || Some(otel(false, false, Some(policy(true.into()))));
    let step1 = begin_step(runtime(settings(), None, Vec::new()), &ctx, true, None).await;
    let result1 = run_step(
        &step1,
        &ctx,
        test_session(),
        message("add stuff"),
        calls_then_done("call-1", "add", json!({})),
        add_tool(),
    )
    .await
    .result;
    let stored = stored_turn_trace(&result1.session).expect("stored turn trace");

    // Step 2: a step boundary opens a new scope (as the durable step does) with no input.
    let step2 = begin_step(
        runtime(settings(), None, Vec::new()),
        &ctx,
        false,
        result1.session.state.clone(),
    )
    .await;
    let restored = step2.otel_context().span().span_context().clone();
    assert!(restored.is_remote());
    assert_eq!(restored.trace_id().to_string(), stored["traceId"]);
    assert_eq!(restored.span_id().to_string(), stored["spanId"]);
    assert_eq!(
        u64::from(restored.trace_flags().to_u8()),
        stored["traceFlags"].as_u64().unwrap()
    );

    let result2 = run_step(
        &step2,
        &ctx,
        result1.session,
        None,
        calls_then_done("call-1", "add", json!({})),
        add_tool(),
    )
    .await
    .result;
    assert!(result2.next.is_park(), "{:?}", result2.next);
}

// --- telemetry metadata ------------------------------------------------------------------------

#[tokio::test]
async fn keeps_integrations_metadata_only_on_a_rejected_trace() {
    let ctx = default_context();
    let scope = begin_step(
        runtime(
            Some(otel(true, true, Some(policy(false.into())))),
            None,
            Vec::new(),
        ),
        &ctx,
        true,
        None,
    )
    .await;

    let run = run_step(
        &scope,
        &ctx,
        test_session(),
        message("private"),
        hello(),
        HarnessToolMap::new(),
    )
    .await;

    assert_eq!(run.content(), (false, false));
    assert_eq!(run.telemetry()["isEnabled"], json!(true));
    // `sanitizeEveOtelErrors: true`: the step does not record both directions.
    let content = scope.content();
    assert!(!(content.record_inputs && content.record_outputs));
}

#[tokio::test]
async fn keeps_compaction_telemetry_metadata_only_on_a_rejected_trace() {
    // eve reads the telemetry `compactMessages` is handed: the step's own `telemetry()`. adam's
    // summarizer runs under the same step scope, so the step telemetry is asserted.
    let ctx = instrumentation_context(
        Some(InstrumentationDecision::Drop),
        ChannelAudience::Unknown,
        ConversationEnvironment::Production,
    );
    let scope = begin_step(
        runtime(
            Some(otel(true, true, Some(policy(false.into())))),
            None,
            Vec::new(),
        ),
        &ctx,
        true,
        None,
    )
    .await;

    let telemetry = scope.telemetry(&JsonObject::new()).expect("step telemetry");
    assert_eq!(telemetry["isEnabled"], json!(true));
    assert_eq!(telemetry["recordInputs"], json!(false));
    assert_eq!(telemetry["recordOutputs"], json!(false));
    scope.finish();
}

#[tokio::test]
async fn keeps_the_content_capable_lifecycle_bridge_active_on_a_rejected_trace() {
    let (analytics, completed) = recording_provider(
        "analytics",
        &[InstrumentationEventKind::StepAttemptCompleted],
        Some(policy(emit(true, true))),
    );
    let ctx = instrumentation_context(
        Some(InstrumentationDecision::Drop),
        ChannelAudience::Private,
        ConversationEnvironment::Production,
    );
    let scope = begin_step(
        runtime(
            Some(otel(false, false, Some(policy(false.into())))),
            Some(providers(vec![analytics])),
            Vec::new(),
        ),
        &ctx,
        true,
        None,
    )
    .await;

    let run = run_step(
        &scope,
        &ctx,
        test_session(),
        message("private"),
        hello(),
        HarnessToolMap::new(),
    )
    .await;

    assert_eq!(completed.lock().len(), 1);
    let hooks = scope.hooks();
    assert!(hooks.captures_content);
    assert_eq!(hooks.captures_inputs, Some(true));
    assert_eq!(hooks.captures_outputs, Some(true));
    assert_eq!(run.content(), (false, false));
}

#[tokio::test]
async fn keeps_provider_content_independent_from_emitted_otel_content_policy() {
    let (analytics, _events) = recording_provider("analytics", &[], Some(policy(emit(true, true))));
    let ctx = default_context();
    let scope = begin_step(
        runtime(
            Some(otel(true, true, Some(policy(emit(false, false))))),
            Some(providers(vec![analytics])),
            Vec::new(),
        ),
        &ctx,
        true,
        None,
    )
    .await;

    let run = run_step(
        &scope,
        &ctx,
        test_session(),
        message("private"),
        hello(),
        HarnessToolMap::new(),
    )
    .await;

    let hooks = scope.hooks();
    assert!(hooks.captures_content);
    assert_eq!(hooks.captures_inputs, Some(true));
    assert_eq!(hooks.captures_outputs, Some(true));
    assert_eq!(run.content(), (false, false));
}

async fn applies_the_explicit_capture_decision(inputs: bool, outputs: bool) {
    let ctx = instrumentation_context(
        Some(record(inputs, outputs)),
        ChannelAudience::Public,
        ConversationEnvironment::Production,
    );
    let scope = begin_step(
        runtime(
            Some(otel(true, true, Some(policy(emit(inputs, outputs))))),
            None,
            Vec::new(),
        ),
        &ctx,
        true,
        None,
    )
    .await;

    let run = run_step(
        &scope,
        &ctx,
        test_session(),
        message("hello"),
        hello(),
        HarnessToolMap::new(),
    )
    .await;

    assert_eq!(run.content(), (inputs, outputs));
    let content = scope.content();
    // `sanitizeEveOtelErrors: !(inputs && outputs)`.
    assert_eq!(
        !(content.record_inputs && content.record_outputs),
        !(inputs && outputs)
    );
}

#[tokio::test]
async fn applies_the_explicit_false_false_capture_decision() {
    applies_the_explicit_capture_decision(false, false).await;
}

#[tokio::test]
async fn applies_the_explicit_true_false_capture_decision() {
    applies_the_explicit_capture_decision(true, false).await;
}

#[tokio::test]
async fn applies_the_explicit_false_true_capture_decision() {
    applies_the_explicit_capture_decision(false, true).await;
}

#[tokio::test]
async fn applies_the_explicit_true_true_capture_decision() {
    applies_the_explicit_capture_decision(true, true).await;
}

#[tokio::test]
async fn lets_destination_capture_settings_narrow_an_explicit_content_decision() {
    let ctx = instrumentation_context(
        Some(record(true, true)),
        ChannelAudience::Public,
        ConversationEnvironment::Production,
    );
    let scope = begin_step(
        runtime(
            Some(otel(false, true, Some(policy(emit(true, true))))),
            None,
            Vec::new(),
        ),
        &ctx,
        true,
        None,
    )
    .await;

    let run = run_step(
        &scope,
        &ctx,
        test_session(),
        message("hello"),
        hello(),
        HarnessToolMap::new(),
    )
    .await;

    assert_eq!(run.content(), (false, true));
    let content = scope.content();
    assert!(!(content.record_inputs && content.record_outputs));
}

#[tokio::test]
async fn uses_the_injected_decision_instead_of_reinterpreting_the_trace_seed() {
    let calls = Arc::new(Mutex::new(0usize));
    let counted = calls.clone();
    let trace_policy: TraceCapturePolicy = Arc::new(move |_| {
        *counted.lock() += 1;
        Ok(true.into())
    });
    let ctx = default_context();
    ctx.lock().set(
        &SESSION_TRACE_SEED_KEY,
        SessionTraceContext {
            decision: Some(InstrumentationDecision::Drop),
            forwarded_trace_policy: None,
            span_id: "1".repeat(16),
            trace_flags: 0,
            trace_id: "2".repeat(32),
        },
    );
    let scope = begin_step(
        runtime(Some(otel(true, true, Some(trace_policy))), None, Vec::new()),
        &ctx,
        true,
        None,
    )
    .await;

    let run = run_step(
        &scope,
        &ctx,
        test_session(),
        message("private"),
        hello(),
        HarnessToolMap::new(),
    )
    .await;

    assert_eq!(run.content(), (false, false));
    assert_eq!(*calls.lock(), 0);
}

#[tokio::test]
async fn emits_the_authored_turn_trace_with_the_session_and_turn_preamble() {
    install_tracer_provider();
    let ctx = default_context();
    let scope = begin_step(
        runtime(
            Some(otel(false, false, Some(policy(true.into())))),
            None,
            Vec::new(),
        ),
        &ctx,
        true,
        None,
    )
    .await;
    let authored = scope.trace_context().expect("the authored turn trace");
    let authored = json!({
        "spanId": authored.span_id,
        "traceFlags": authored.trace_flags,
        "traceId": authored.trace_id,
    });

    let run = run_step(
        &scope,
        &ctx,
        test_session(),
        message("hi"),
        hello(),
        HarnessToolMap::new(),
    )
    .await;

    assert_eq!(
        stored_turn_trace(&run.result.session),
        Some(authored.clone())
    );
    assert_eq!(run.event("session.started")["trace"], authored);
    assert_eq!(run.event("turn.started")["trace"], authored);
}

#[tokio::test]
async fn injects_eve_version_alongside_session_context_when_runtime_context_is_configured() {
    let resolver: RuntimeContextResolver = Arc::new(|_event| None);
    let ctx = default_context();
    let scope = begin_step(
        runtime(
            Some(otel(false, false, Some(policy(true.into())))),
            None,
            vec![resolver],
        ),
        &ctx,
        true,
        None,
    )
    .await;

    let run = run_step(
        &scope,
        &ctx,
        test_session(),
        message("hi"),
        hello(),
        HarnessToolMap::new(),
    )
    .await;

    let runtime_context = &run.attempts[0].0.runtime_context;
    let version = runtime_context["eve.version"]
        .as_str()
        .expect("eve.version");
    assert!(!version.is_empty());
    assert_eq!(runtime_context["eve.session.id"], json!(SESSION_ID));
    assert_eq!(run.telemetry()["isEnabled"], json!(true));
    let content = scope.content();
    assert!(!(content.record_inputs && content.record_outputs));
}

#[tokio::test]
async fn injects_one_provider_neutral_bridge_when_lifecycle_hooks_opt_in() {
    let (attempt, completed) = recording_provider(
        "attempt",
        &[InstrumentationEventKind::StepAttemptCompleted],
        None,
    );
    let ctx = default_context();
    let scope = begin_step(
        runtime(None, Some(providers(vec![attempt])), Vec::new()),
        &ctx,
        true,
        None,
    )
    .await;

    let run = run_step(
        &scope,
        &ctx,
        test_session(),
        message("hi"),
        hello(),
        HarnessToolMap::new(),
    )
    .await;

    // One attempt scope for the one model call.
    assert_eq!(run.attempts.len(), 1);
    let (input, _telemetry) = &run.attempts[0];
    assert_eq!(input.attempt_index, 0);
    assert_eq!(input.step_index, 0);
    assert_eq!(input.turn_id, "turn_0");
    assert!(!scope.hooks().captures_content);
    assert_eq!(
        (
            scope.content().record_inputs,
            scope.content().record_outputs
        ),
        (false, false)
    );
    let completed = completed.lock().clone();
    assert_eq!(completed.len(), 1);
    let InstrumentationEvent::StepAttemptCompleted(event) = &completed[0] else {
        panic!("expected step.attempt.completed, got {:?}", completed[0]);
    };
    assert_eq!(event.scope.attempt_id, "test-session:turn_0:0:0");
    assert_eq!(event.scope.attempt_index, 0);
    assert_eq!(event.scope.session_id, SESSION_ID);
    assert_eq!(event.scope.step_index, 0);
    assert_eq!(event.scope.turn_id, "turn_0");
}

#[tokio::test]
async fn publishes_a_delegation_action_when_the_ai_sdk_skips_execution_callbacks() {
    let (actions, started) =
        recording_provider("actions", &[InstrumentationEventKind::ActionStarted], None);
    let ctx = default_context();
    let scope = begin_step(
        runtime(None, Some(providers(vec![actions])), Vec::new()),
        &ctx,
        true,
        None,
    )
    .await;

    run_step(
        &scope,
        &ctx,
        test_session(),
        message("delegate"),
        calls_then_done(
            "call-delegate",
            "delegate",
            json!({ "message": "research this" }),
        ),
        delegation_tools(),
    )
    .await;

    let started = started.lock().clone();
    assert_eq!(started.len(), 1, "{started:?}");
    let InstrumentationEvent::ActionStarted(event) = &started[0] else {
        panic!("expected action.started, got {:?}", started[0]);
    };
    assert_eq!(event.call_id, "call-delegate");
    assert_eq!(
        serde_json::to_value(event.kind).unwrap(),
        json!("tool-call")
    );
    assert_eq!(event.name, "delegate");
}

#[tokio::test]
async fn composes_the_bridge_with_every_registered_integration() {
    let ctx = instrumentation_context(
        None,
        ChannelAudience::Public,
        ConversationEnvironment::Production,
    );
    let scope = begin_step(
        runtime(Some(otel(true, false, None)), None, Vec::new()),
        &ctx,
        true,
        None,
    )
    .await;

    let run = run_step(
        &scope,
        &ctx,
        test_session(),
        message("hi"),
        hello(),
        HarnessToolMap::new(),
    )
    .await;

    assert_eq!(run.content(), (true, false));
}

#[tokio::test]
async fn emits_hosted_unknown_model_telemetry_without_content() {
    let ctx = default_context();
    let scope = begin_step(
        runtime(Some(otel(true, true, None)), None, Vec::new()),
        &ctx,
        true,
        None,
    )
    .await;

    let run = run_step(
        &scope,
        &ctx,
        test_session(),
        message("hi"),
        hello(),
        HarnessToolMap::new(),
    )
    .await;

    assert_eq!(run.content(), (false, false));
}

#[tokio::test]
async fn keeps_unknown_model_telemetry_content_in_development() {
    let ctx = instrumentation_context(
        None,
        ChannelAudience::Unknown,
        ConversationEnvironment::Development,
    );
    let scope = begin_step(
        runtime(
            Some(otel(true, true, Some(policy(true.into())))),
            None,
            Vec::new(),
        ),
        &ctx,
        true,
        None,
    )
    .await;

    let run = run_step(
        &scope,
        &ctx,
        test_session(),
        message("hi"),
        hello(),
        HarnessToolMap::new(),
    )
    .await;

    assert_eq!(run.content(), (true, true));
}

#[path = "tool_loop_telemetry_eve_ports/forwarded_capture.rs"]
mod forwarded_capture;
