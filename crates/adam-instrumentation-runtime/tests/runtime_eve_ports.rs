//! 1:1 ports of eve's `instrumentation/runtime.test.ts`.
//!
//! eve resets its `globalThis` runtime slot before each case; these cases share adam's
//! process-wide slot, so they hold one lock and reset the slot as they start. `vi.fn()` spies
//! become recording closures. eve's `readTelemetry` opens a step and reads `scope.telemetry()`;
//! here it opens a step with [`SessionInstrumentation::begin_step`] and reads the telemetry's
//! `recordInputs`/`recordOutputs`.
//!
//! Not portable:
//! - "fails a malformed durable trace decision closed" and "fails a malformed durable forwarded
//!   assertion closed": `SESSION_TRACE_SEED_KEY` is typed, so a malformed durable decision fails
//!   context deserialization instead of reaching the step.
//! - The AI SDK half of "uses one framework-owned span tree when the runtime owns agent spans"
//!   (`AI_SDK_TELEMETRY_INTEGRATIONS`); the session-state half is ported.
//! - The attempt-scope audience read in "keeps the step-entry audience for the rest of the step"
//!   (the attempt scope is private); the attempt's telemetry is asserted instead.
//!
//! eve-only: "installs the AI SDK warning logger through the bound facade" — eve's
//! `installAiSdkWarningLogger` wraps the npm `ai` package's global warning hook
//! (`globalThis.AI_SDK_LOG_WARNINGS`); adam has no `ai` SDK dependency or global warning
//! registry, so there is nothing to install.

use std::collections::HashMap;
use std::sync::Arc;

use adam_channel::adapter::ChannelAdapter;
use adam_context::ContextReaderExt;
use adam_context::container::{ContextContainer, SharedContext, scoped, share};
use adam_context::emission_state::HarnessEmissionState;
use adam_context::keys::{
    AUTH_KEY, CHANNEL_INSTRUMENTATION_KEY, CONVERSATION_CONTEXT_KEY, CONVERSATION_ID_KEY,
    ChannelInstrumentationProjection, INITIATOR_AUTH_KEY, OTEL_TRACE_ENABLED_KEY,
    PARENT_SESSION_KEY, PARENT_TRACE_CONTEXT_KEY, SCHEDULE_ID_KEY, SESSION_TITLE_KEY,
    SESSION_TRACE_SEED_KEY,
};
use adam_context::serialize::{deserialize_context, serialize_context};
use adam_harness::types::{HarnessInstrumentation, PrepareAttemptInput};
use adam_instrumentation::dispatch::{
    CreateInstrumentationHooksOptions, InstrumentationHooks, create_instrumentation_hooks,
};
use adam_instrumentation::lifecycle::{
    InstrumentationAttemptScope, InstrumentationEvent, InstrumentationEventHandler,
    InstrumentationEventKind, InstrumentationModelCallStartedEvent, InstrumentationModelInput,
    InstrumentationModelRef, InstrumentationProviderDefinition, InstrumentationSessionStartedEvent,
    InstrumentationTraceSeed, InstrumentationTurnStartedEvent,
};
use adam_instrumentation::memory::{
    InstrumentationMemoryOperation, InstrumentationMemoryOperationName,
    InstrumentationMemoryRecord, MemoryInstrumentationResult, instrument_memory_operation,
};
use adam_instrumentation::trace_policy::{
    TraceCaptureContext, TraceCapturePolicy, TracePolicyDecision,
};
use adam_instrumentation_runtime::{
    BoundInstrumentationSession, ContextAgentTraceStateStore, ExecutionInstrumentation,
    HarnessStepInstrumentation, InstrumentationRuntime, InstrumentationStepScope,
    NoInstrumentationContextRunner, StepInstrumentationInput, bind_instrumentation_runtime,
    bind_session_instrumentation, initialize_session_instrumentation,
    register_instrumentation_runtime, reset_instrumentation_runtime, span_context_from_parts,
};
use adam_protocol::baggage::{
    BaggageRead, read_forwarded_audience_baggage, write_forwarded_audience_baggage,
};
use adam_protocol::conversation::{
    ConversationChannel, ConversationContext, ConversationEnvironment, InstrumentationChannelKind,
};
use adam_protocol::instrumentation::{
    ForwardedTraceAssertion, InstrumentationDecision, TraceContentCeiling,
};
use adam_protocol::session::{SessionParent, SessionTraceContext, SessionTurn};
use adam_protocol::{ChannelAudience, JsonObject, RunMode};
use adam_tracing::agent_span_contract::SamplesTraceFn;
use adam_tracing::agent_span_id_generator::AgentSpanIdGenerator;
use adam_tracing::agent_trace_state::{AgentSessionTraceState, AgentTraceStateStore};
use adam_tracing::otel_declaration::{OtelHarnessSettings, RuntimeContextResolver};
use parking_lot::Mutex;
use serde_json::{Value, json};

static GLOBAL_RUNTIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const SEED_SPAN: &str = "1111111111111111";
const SEED_TRACE: &str = "22222222222222222222222222222222";

fn record(record_inputs: bool, record_outputs: bool) -> InstrumentationDecision {
    InstrumentationDecision::Record {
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

/// eve's `vi.fn(policy)`: counts its calls.
fn counted(
    answers: impl Fn(usize) -> TracePolicyDecision + Send + Sync + 'static,
) -> (TraceCapturePolicy, Arc<Mutex<usize>>) {
    let calls = Arc::new(Mutex::new(0usize));
    let seen = calls.clone();
    let policy: TraceCapturePolicy = Arc::new(move |_| {
        let mut calls = seen.lock();
        let answer = answers(*calls);
        *calls += 1;
        Ok(answer)
    });
    (policy, calls)
}

type Recorded = Arc<Mutex<Vec<InstrumentationEvent>>>;

/// `{ capturesContent: true, publish }` with an optional `forTrace` spy.
fn hooks(events: &Recorded, traces: &Arc<Mutex<Vec<TraceCaptureContext>>>) -> InstrumentationHooks {
    let captured = events.clone();
    let handler: InstrumentationEventHandler = Arc::new(move |event, _ctx| {
        captured.lock().push(event);
        Box::pin(async {})
    });
    let events: HashMap<InstrumentationEventKind, InstrumentationEventHandler> =
        InstrumentationEventKind::ALL
            .iter()
            .map(|kind| (*kind, handler.clone()))
            .collect();
    let seen = traces.clone();
    let trace_policy: TraceCapturePolicy = Arc::new(move |trace| {
        seen.lock().push(trace.clone());
        Ok(emit(true, true))
    });
    create_instrumentation_hooks(
        vec![InstrumentationProviderDefinition {
            name: "recording".into(),
            trace_policy: Some(trace_policy),
            events,
            ..Default::default()
        }]
        .into(),
        CreateInstrumentationHooksOptions::default(),
    )
}

fn quiet_hooks() -> InstrumentationHooks {
    hooks(&Recorded::default(), &Arc::default())
}

/// Port of `instrumentation/providers-otel-policy.test.ts` ("keeps content-provider events
/// independent from a %s OTel trace", `it.each` over "redacted"/"dropped"). eve drives this
/// through its runtime provider registry (`registerInstrumentationProvider`,
/// `finalizeInstrumentationProviders`), which adam replaced with compile-time composition (see
/// `instrumentation/providers.test.ts`'s row); this exercises the same invariant directly against
/// [`create_instrumentation_hooks`], which that compile-time composition ultimately calls: one
/// provider's own trace policy only governs its own dispatch and content redaction, and must not
/// suppress or redact a second, independently-configured provider's event.
#[tokio::test]
async fn keeps_content_provider_events_independent_from_an_otel_trace_policy() {
    for otel_policy in [
        policy(TracePolicyDecision::Emit {
            record_inputs: false,
            record_outputs: false,
        }), // "redacted"
        policy(TracePolicyDecision::Drop), // "dropped"
    ] {
        let recorded: Recorded = Arc::default();
        let handler: InstrumentationEventHandler = {
            let recorded = recorded.clone();
            Arc::new(move |event, _ctx| {
                recorded.lock().push(event);
                Box::pin(async {})
            })
        };
        let content_provider = InstrumentationProviderDefinition {
            name: "rows".into(),
            trace_policy: Some(policy(TracePolicyDecision::Emit {
                record_inputs: true,
                record_outputs: true,
            })),
            events: [(InstrumentationEventKind::ModelCallStarted, handler)].into(),
            ..Default::default()
        };
        let otel_provider = InstrumentationProviderDefinition {
            name: "otel".into(),
            trace_policy: Some(otel_policy),
            ..Default::default()
        };
        let hooks = create_instrumentation_hooks(
            vec![otel_provider, content_provider].into(),
            CreateInstrumentationHooksOptions::default(),
        );
        let bound = hooks
            .for_trace(
                TraceCaptureContext::new("weather-agent", &conversation(ChannelAudience::Private)),
                Default::default(),
            )
            .expect("root hooks support for_trace");

        let input = InstrumentationModelInput {
            instructions: Some(json!("private instructions")),
            messages: vec![json!({ "role": "user", "content": "private user message" })],
        };
        bound
            .publish(InstrumentationEvent::ModelCallStarted(
                InstrumentationModelCallStartedEvent {
                    idempotency_key: "model:session-1:turn-1:0:0:0".into(),
                    input: Some(input.clone()),
                    model: InstrumentationModelRef {
                        model_id: "test-model".into(),
                        provider: "test-provider".into(),
                    },
                    runtime_context: None,
                    scope: InstrumentationAttemptScope {
                        channel_audience: Some(ChannelAudience::Private),
                        attempt_id: "session-1:turn-1:0:0".into(),
                        attempt_index: 0,
                        function_id: None,
                        root_session_id: None,
                        session_id: "session-1".into(),
                        step_index: 0,
                        turn_id: "turn-1".into(),
                    },
                },
            ))
            .await;

        let events = recorded.lock().clone();
        assert_eq!(events.len(), 1, "{events:?}");
        let InstrumentationEvent::ModelCallStarted(event) = &events[0] else {
            panic!("expected a model.call.started event, got {:?}", events[0]);
        };
        assert_eq!(event.input, Some(input));
    }
}

type PrepareSessionTraceFn = adam_instrumentation_runtime::PrepareSessionTraceFn;
type PrepareTurnTraceFn = adam_instrumentation_runtime::PrepareTurnTraceFn;

#[derive(Default)]
struct Runtime {
    hooks: Option<InstrumentationHooks>,
    trace_policy: Option<TraceCapturePolicy>,
    id_generator: bool,
    prepare_session_trace: Option<PrepareSessionTraceFn>,
    prepare_turn_trace: Option<PrepareTurnTraceFn>,
    samples_trace: Option<SamplesTraceFn>,
    runtime_context_resolvers: Vec<RuntimeContextResolver>,
    memory_operations: bool,
    owns_agent_spans: bool,
}

impl Runtime {
    fn with_policy(trace_policy: TraceCapturePolicy) -> Self {
        Self {
            trace_policy: Some(trace_policy),
            ..Default::default()
        }
    }

    /// eve's `{ ...createRuntime(..), idGenerator, prepareSessionTrace }` for session seeding.
    fn seeding(mut self) -> Self {
        self.id_generator = true;
        self.prepare_session_trace = Some(Arc::new(|_event| {
            Box::pin(async {
                InstrumentationTraceSeed {
                    trace_id: String::new(),
                    span_id: String::new(),
                    trace_flags: 0,
                    decision: None,
                }
            })
        }));
        self
    }

    fn build(self) -> Arc<InstrumentationRuntime> {
        Arc::new(InstrumentationRuntime::new(
            None,
            Arc::new(|| Box::pin(async {})),
            self.hooks.unwrap_or_else(quiet_hooks),
            self.id_generator
                .then(|| Arc::new(AgentSpanIdGenerator::new())),
            self.memory_operations,
            self.owns_agent_spans,
            self.prepare_session_trace,
            self.prepare_turn_trace,
            Some(OtelHarnessSettings {
                function_id: None,
                trace_channel_requests: false,
                trace_policy: self.trace_policy,
                record_inputs: true,
                record_outputs: true,
            }),
            self.runtime_context_resolvers,
            Arc::new(NoInstrumentationContextRunner),
            self.samples_trace,
            Arc::new(|| Box::pin(async {})),
        ))
    }

    fn register(self) -> Arc<InstrumentationRuntime> {
        register_instrumentation_runtime(self.build())
    }
}

fn conversation(audience: ChannelAudience) -> ConversationContext {
    ConversationContext {
        audience,
        channel: ConversationChannel {
            kind: InstrumentationChannelKind::normalize(Some("channel:test")),
            name: Some("test".into()),
        },
        environment: ConversationEnvironment::Production,
        mode: RunMode::Conversation,
        principal_type: "anonymous".into(),
    }
}

fn projection(metadata: Value) -> ChannelInstrumentationProjection {
    ChannelInstrumentationProjection {
        channel_type: None,
        kind: "channel:test".into(),
        metadata: metadata.as_object().cloned().unwrap_or_default(),
    }
}

fn create_context(audience: ChannelAudience) -> SharedContext {
    let mut ctx = ContextContainer::new();
    ctx.set(&CHANNEL_INSTRUMENTATION_KEY, projection(json!({})));
    ctx.set(&CONVERSATION_CONTEXT_KEY, conversation(audience));
    share(ctx)
}

fn bound_session() -> BoundInstrumentationSession {
    BoundInstrumentationSession {
        agent_name: "test-agent".into(),
        root_session_id: "session-1".into(),
        session_id: "session-1".into(),
    }
}

fn seed(decision: Option<InstrumentationDecision>, trace_flags: u32) -> SessionTraceContext {
    SessionTraceContext {
        decision,
        forwarded_trace_policy: None,
        span_id: SEED_SPAN.into(),
        trace_flags,
        trace_id: SEED_TRACE.into(),
    }
}

fn step_input(has_input: bool) -> StepInstrumentationInput {
    StepInstrumentationInput {
        environment: "test".into(),
        adam_version: "0.0.0".into(),
        has_input,
        session_id: "session-1".into(),
        session_state: None,
    }
}

fn content_of(telemetry: Option<JsonObject>) -> (bool, bool) {
    let telemetry = telemetry.expect("telemetry");
    (
        telemetry["recordInputs"].as_bool().expect("recordInputs"),
        telemetry["recordOutputs"].as_bool().expect("recordOutputs"),
    )
}

/// eve's `readTelemetry`.
async fn read_telemetry(instrumentation: Option<ExecutionInstrumentation>) -> (bool, bool) {
    let scope = instrumentation
        .expect("bound instrumentation")
        .prepare_execution()
        .begin_step(step_input(false))
        .await;
    let content = content_of(scope.telemetry(&JsonObject::new()));
    scope.finish();
    content
}

fn bind(
    ctx: &SharedContext,
    runtime: Option<Arc<InstrumentationRuntime>>,
) -> Option<ExecutionInstrumentation> {
    bind_instrumentation_runtime(runtime, ctx, bound_session())
}

fn bind_remote(ctx: &SharedContext) -> Option<ExecutionInstrumentation> {
    bind_session_instrumentation(ctx, "remote-agent", "session-1", "session-1")
}

struct RemoteSession {
    ceiling: TraceContentCeiling,
    live_audience: Option<ChannelAudience>,
    origin_audience: ChannelAudience,
}

impl Default for RemoteSession {
    fn default() -> Self {
        Self {
            ceiling: TraceContentCeiling {
                record_inputs: true,
                record_outputs: true,
            },
            live_audience: None,
            origin_audience: ChannelAudience::Public,
        }
    }
}

fn initialize_remote_session(
    trace_policy: TraceCapturePolicy,
    input: RemoteSession,
) -> SharedContext {
    let ctx = create_context(input.live_audience.unwrap_or(input.origin_audience));
    Runtime::with_policy(trace_policy).seeding().register();
    let mut guard = ctx.lock();
    guard.set(
        &PARENT_TRACE_CONTEXT_KEY,
        SessionTraceContext {
            decision: None,
            forwarded_trace_policy: Some(ForwardedTraceAssertion {
                ceiling: input.ceiling,
                origin_audience: input.origin_audience,
            }),
            span_id: "c".repeat(16),
            trace_flags: 1,
            trace_id: "d".repeat(32),
        },
    );
    initialize_session_instrumentation("remote-agent", &mut guard);
    drop(guard);
    ctx
}

fn trace_seed(ctx: &SharedContext) -> Option<SessionTraceContext> {
    ctx.lock().get(&SESSION_TRACE_SEED_KEY).cloned()
}

fn parent_trace(ctx: &SharedContext) -> Option<SessionTraceContext> {
    ctx.lock().get(&PARENT_TRACE_CONTEXT_KEY).cloned()
}

fn message_count_resolver() -> RuntimeContextResolver {
    Arc::new(|event| {
        let count = event.model_input["messages"].as_array().map_or(0, Vec::len);
        Some(
            json!({ "messageCount": count })
                .as_object()
                .cloned()
                .unwrap(),
        )
    })
}

fn resolve_message_count(scope: &InstrumentationStepScope) -> Value {
    let model_input =
        json!({ "instructions": "private", "messages": [{ "content": "secret", "role": "user" }] });
    scope.resolve_runtime_context(
        &HarnessEmissionState {
            assistant_output_started: None,
            session_started: true,
            sequence: 0,
            step_index: 0,
            turn_id: "turn-1".into(),
        },
        "session-1",
        Some(&model_input),
    )["messageCount"]
        .clone()
}

// --- initializeSessionInstrumentation ------------------------------------------------------

#[tokio::test]
async fn applies_the_receiver_trace_policy_to_a_forwarded_public_audience() {
    let _serial = GLOBAL_RUNTIME.lock().await;
    reset_instrumentation_runtime();
    let ctx = initialize_remote_session(policy(emit(false, true)), RemoteSession::default());
    let seed = trace_seed(&ctx).expect("seed");
    assert_eq!(seed.decision, Some(record(false, true)));
    assert_eq!(seed.trace_flags, 1);
}

#[tokio::test]
async fn retains_full_capture_for_a_sampled_public_remote_trace() {
    let _serial = GLOBAL_RUNTIME.lock().await;
    reset_instrumentation_runtime();
    let ctx = initialize_remote_session(
        policy(TracePolicyDecision::AudienceAware),
        RemoteSession::default(),
    );
    let seed = trace_seed(&ctx).expect("seed");
    assert_eq!(seed.decision, Some(record(true, true)));
    assert_eq!(seed.trace_flags, 1);
    let parent = parent_trace(&ctx).expect("parent");
    assert_eq!(parent.trace_flags, 1);
    assert_eq!(parent.span_id, "c".repeat(16));
    assert_eq!(parent.trace_id, "d".repeat(32));
    assert_ne!(seed.span_id, "c".repeat(16));
    assert_ne!(seed.trace_id, "d".repeat(32));
    assert_eq!(parent.forwarded_trace_policy, None);
    assert_eq!(
        seed.forwarded_trace_policy,
        Some(ForwardedTraceAssertion {
            ceiling: TraceContentCeiling {
                record_inputs: true,
                record_outputs: true
            },
            origin_audience: ChannelAudience::Public,
        })
    );
    assert_eq!(read_telemetry(bind_remote(&ctx)).await, (true, true));
}

#[tokio::test]
async fn applies_the_live_delivery_audience_independently_from_a_public_origin() {
    let _serial = GLOBAL_RUNTIME.lock().await;
    for (delivery_audience, records_content) in [
        (ChannelAudience::Unknown, true),
        (ChannelAudience::Private, false),
    ] {
        reset_instrumentation_runtime();
        let ctx = initialize_remote_session(
            policy(TracePolicyDecision::AudienceAware),
            RemoteSession {
                live_audience: Some(delivery_audience),
                ..Default::default()
            },
        );
        assert_eq!(
            read_telemetry(bind_remote(&ctx)).await,
            (records_content, records_content),
            "{delivery_audience:?}"
        );
    }
}

#[tokio::test]
async fn does_not_let_a_forwarded_policy_override_a_receiver_drop_decision() {
    let _serial = GLOBAL_RUNTIME.lock().await;
    reset_instrumentation_runtime();
    let ctx =
        initialize_remote_session(policy(TracePolicyDecision::Drop), RemoteSession::default());
    let seed = trace_seed(&ctx).expect("seed");
    assert_eq!(seed.decision, Some(InstrumentationDecision::Drop));
    assert_eq!(seed.trace_flags, 0);
    let parent = parent_trace(&ctx).expect("parent");
    assert_eq!(parent.decision, Some(InstrumentationDecision::Drop));
    assert_eq!(parent.trace_flags, 0);
}

#[tokio::test]
async fn allows_private_content_only_within_both_hop_ceilings() {
    let _serial = GLOBAL_RUNTIME.lock().await;
    reset_instrumentation_runtime();
    let ctx = initialize_remote_session(
        policy(emit(true, true)),
        RemoteSession {
            ceiling: TraceContentCeiling {
                record_inputs: true,
                record_outputs: false,
            },
            live_audience: Some(ChannelAudience::Unknown),
            origin_audience: ChannelAudience::Private,
        },
    );
    assert_eq!(
        trace_seed(&ctx).unwrap().decision,
        Some(record(true, false))
    );
    assert_eq!(read_telemetry(bind_remote(&ctx)).await, (true, false));
}

#[tokio::test]
async fn redacts_runtime_context_model_input_when_the_forwarded_ceiling_denies_inputs() {
    let _serial = GLOBAL_RUNTIME.lock().await;
    reset_instrumentation_runtime();
    let ctx = create_context(ChannelAudience::Public);
    Runtime {
        runtime_context_resolvers: vec![message_count_resolver()],
        ..Runtime::with_policy(policy(emit(true, true)))
    }
    .seeding()
    .register();
    {
        let mut guard = ctx.lock();
        guard.set(
            &PARENT_TRACE_CONTEXT_KEY,
            SessionTraceContext {
                decision: None,
                forwarded_trace_policy: Some(ForwardedTraceAssertion {
                    ceiling: TraceContentCeiling {
                        record_inputs: false,
                        record_outputs: true,
                    },
                    origin_audience: ChannelAudience::Public,
                }),
                span_id: "c".repeat(16),
                trace_flags: 1,
                trace_id: "d".repeat(32),
            },
        );
        initialize_session_instrumentation("remote-agent", &mut guard);
    }
    let scope = bind_remote(&ctx)
        .expect("bound")
        .prepare_execution()
        .begin_step(step_input(true))
        .await;
    assert_eq!(resolve_message_count(&scope), json!(0));
    scope.finish();
}

#[tokio::test]
async fn narrows_monotonically_across_a_three_hop_chain() {
    let _serial = GLOBAL_RUNTIME.lock().await;
    let receiver_policies = [emit(true, true), emit(false, true), emit(true, false)];
    let mut ceiling = TraceContentCeiling {
        record_inputs: true,
        record_outputs: true,
    };
    for receiver_policy in receiver_policies {
        reset_instrumentation_runtime();
        let previous = ceiling;
        let ctx = initialize_remote_session(
            policy(receiver_policy),
            RemoteSession {
                ceiling: previous,
                origin_audience: ChannelAudience::Private,
                ..Default::default()
            },
        );
        let Some(InstrumentationDecision::Record {
            record_inputs,
            record_outputs,
        }) = trace_seed(&ctx).and_then(|seed| seed.decision)
        else {
            panic!("Expected a record decision");
        };
        ceiling = TraceContentCeiling {
            record_inputs,
            record_outputs,
        };
        assert!(u8::from(ceiling.record_inputs) <= u8::from(previous.record_inputs));
        assert!(u8::from(ceiling.record_outputs) <= u8::from(previous.record_outputs));
        let assertion = ForwardedTraceAssertion {
            ceiling,
            origin_audience: ChannelAudience::Private,
        };
        let written = write_forwarded_audience_baggage(None, Some(&assertion)).expect("fits");
        let BaggageRead::Value(relayed) = read_forwarded_audience_baggage(written.as_deref())
        else {
            panic!("Expected a relayed trace assertion");
        };
        assert_eq!(relayed, assertion);
        ceiling = relayed.ceiling;
    }
    assert_eq!(
        ceiling,
        TraceContentCeiling {
            record_inputs: false,
            record_outputs: false
        }
    );
}

#[tokio::test]
async fn drops_the_independent_trace_when_a_local_parent_decision_drops() {
    let _serial = GLOBAL_RUNTIME.lock().await;
    reset_instrumentation_runtime();
    let ctx = create_context(ChannelAudience::Public);
    ctx.lock().set(
        &PARENT_TRACE_CONTEXT_KEY,
        SessionTraceContext {
            decision: Some(InstrumentationDecision::Drop),
            forwarded_trace_policy: None,
            span_id: "c".repeat(16),
            trace_flags: 1,
            trace_id: "d".repeat(32),
        },
    );
    Runtime::with_policy(policy(TracePolicyDecision::Drop))
        .seeding()
        .register();
    initialize_session_instrumentation("local-subagent", &mut ctx.lock());
    let seed = trace_seed(&ctx).expect("seed");
    assert_eq!(seed.decision, Some(InstrumentationDecision::Drop));
    assert_eq!(seed.trace_flags, 0);
    assert_eq!(parent_trace(&ctx).unwrap().trace_flags, 1);
}

#[tokio::test]
async fn does_not_widen_an_unsampled_parent_with_a_record_decision() {
    let _serial = GLOBAL_RUNTIME.lock().await;
    reset_instrumentation_runtime();
    let ctx = create_context(ChannelAudience::Public);
    ctx.lock().set(
        &PARENT_TRACE_CONTEXT_KEY,
        SessionTraceContext {
            decision: Some(record(true, true)),
            forwarded_trace_policy: None,
            span_id: "c".repeat(16),
            trace_flags: 0,
            trace_id: "d".repeat(32),
        },
    );
    initialize_session_instrumentation("local-subagent", &mut ctx.lock());
    let seed = trace_seed(&ctx).expect("seed");
    assert_eq!(seed.decision, Some(InstrumentationDecision::Drop));
    assert_eq!(seed.trace_flags, 0);
    assert_ne!(seed.trace_id, "d".repeat(32));
}

// --- bindInstrumentationRuntime --------------------------------------------------------------

#[test]
fn initializes_conversation_identity_without_worker_controls_when_no_runtime_is_loaded() {
    let ctx = share(ContextContainer::new());
    assert!(bind(&ctx, None).is_none());
    assert_eq!(
        ctx.lock().get(&CONVERSATION_ID_KEY).map(String::as_str),
        Some("session-1")
    );
}

#[test]
fn preserves_effective_correlation() {
    for installed in [true, false] {
        let ctx = create_context(ChannelAudience::Public);
        ctx.lock().set(
            &PARENT_SESSION_KEY,
            SessionParent {
                call_id: "call".into(),
                root_session_id: "effective-root".into(),
                session_id: "parent".into(),
                turn: SessionTurn {
                    id: "turn".into(),
                    sequence: 0,
                },
            },
        );
        let runtime = installed.then(|| Runtime::default().build());
        bind(&ctx, runtime.clone());
        assert_eq!(
            ctx.lock().get(&CONVERSATION_ID_KEY).map(String::as_str),
            Some("effective-root"),
            "runtime installed: {installed}"
        );
        ctx.lock()
            .set(&CONVERSATION_ID_KEY, "original-conversation".to_string());
        bind(&ctx, runtime);
        assert_eq!(
            ctx.lock().get(&CONVERSATION_ID_KEY).map(String::as_str),
            Some("original-conversation")
        );
    }
}

#[tokio::test]
async fn keeps_the_durable_audience_when_projection_metadata_changes() {
    let ctx = create_context(ChannelAudience::Public);
    let instrumentation = bind(&ctx, Some(Runtime::default().build()));
    ctx.lock().set(
        &CHANNEL_INSTRUMENTATION_KEY,
        projection(json!({ "audience": "private" })),
    );
    assert_eq!(read_telemetry(instrumentation).await, (true, true));
}

#[tokio::test]
async fn binds_provider_hooks_to_the_step_entry_agent_and_channel() {
    let traces: Arc<Mutex<Vec<TraceCaptureContext>>> = Arc::default();
    let ctx = create_context(ChannelAudience::Private);
    let instrumentation = bind_instrumentation_runtime(
        Some(
            Runtime {
                hooks: Some(hooks(&Recorded::default(), &traces)),
                ..Default::default()
            }
            .build(),
        ),
        &ctx,
        BoundInstrumentationSession {
            agent_name: "Weather Display Name".into(),
            ..bound_session()
        },
    );
    read_telemetry(instrumentation).await;
    assert_eq!(
        *traces.lock(),
        vec![TraceCaptureContext {
            agent_name: "Weather Display Name".into(),
            audience: ChannelAudience::Private,
            channel: ConversationChannel {
                kind: InstrumentationChannelKind::normalize(Some("channel:test")),
                name: Some("test".into()),
            },
            environment: ConversationEnvironment::Production,
            mode: RunMode::Conversation,
            principal_type: "anonymous".into(),
        }]
    );
}

fn auth(principal_id: &str, principal_type: &str, email: &str, authenticator: &str) -> Value {
    json!({
        "attributes": { "email": email },
        "authenticator": authenticator,
        "principalId": principal_id,
        "principalType": principal_type,
    })
}

#[tokio::test]
async fn prepares_turn_traces_with_decisions_and_permitted_principal_summaries() {
    let rows: [(ChannelAudience, Option<InstrumentationDecision>, bool); 7] = [
        (ChannelAudience::Public, None, true),
        (ChannelAudience::Private, None, false),
        (
            ChannelAudience::Public,
            Some(InstrumentationDecision::Drop),
            false,
        ),
        (ChannelAudience::Public, Some(record(false, true)), false),
        (ChannelAudience::Public, Some(record(true, false)), false),
        (ChannelAudience::Public, Some(record(false, false)), false),
        (ChannelAudience::Public, Some(record(true, true)), true),
    ];
    for (audience, decision, includes_id) in rows {
        let ctx = create_context(audience);
        {
            let mut guard = ctx.lock();
            if let Some(decision) = decision {
                guard.set(
                    &SESSION_TRACE_SEED_KEY,
                    seed(
                        Some(decision),
                        u32::from(decision != InstrumentationDecision::Drop),
                    ),
                );
            }
            guard.set(
                &AUTH_KEY,
                serde_json::from_value(auth(
                    "current-secret",
                    "service",
                    "current@example.com",
                    "api-key",
                ))
                .unwrap(),
            );
            guard.set(
                &INITIATOR_AUTH_KEY,
                serde_json::from_value(auth(
                    "initiator-secret",
                    "user",
                    "initiator@example.com",
                    "oidc",
                ))
                .unwrap(),
            );
        }
        let events: Arc<Mutex<Vec<InstrumentationTurnStartedEvent>>> = Arc::default();
        let seen = events.clone();
        let prepare_turn_trace: PrepareTurnTraceFn = Arc::new(move |event| {
            seen.lock().push(event);
            Box::pin(async {
                InstrumentationTraceSeed {
                    trace_id: SEED_TRACE.into(),
                    span_id: SEED_SPAN.into(),
                    trace_flags: 1,
                    decision: None,
                }
            })
        });
        let instrumentation = bind(
            &ctx,
            Some(
                Runtime {
                    prepare_turn_trace: Some(prepare_turn_trace),
                    ..Default::default()
                }
                .build(),
            ),
        )
        .expect("bound");
        instrumentation
            .prepare_preamble(0, true, Some("turn-1".into()), None)
            .await;
        let event = serde_json::to_value(events.lock().first().expect("prepared turn")).unwrap();
        let label = format!("{audience:?} {decision:?}");
        assert_eq!(event["currentPrincipal"]["type"], "service", "{label}");
        assert_eq!(event["initiatorPrincipal"]["type"], "user", "{label}");
        if includes_id {
            assert_eq!(event["currentPrincipal"]["id"], "current-secret", "{label}");
            assert_eq!(
                event["initiatorPrincipal"]["id"], "initiator-secret",
                "{label}"
            );
        } else {
            assert!(event["currentPrincipal"].get("id").is_none(), "{label}");
            assert!(event["initiatorPrincipal"].get("id").is_none(), "{label}");
        }
        assert!(!event.to_string().contains("@example.com"), "{label}");
    }
}

#[tokio::test]
async fn prepares_root_activation_metadata_before_turn_sampling() {
    let ctx = create_context(ChannelAudience::Public);
    {
        let mut guard = ctx.lock();
        guard.set(&SCHEDULE_ID_KEY, "daily-report".to_string());
        guard.set(&SESSION_TITLE_KEY, "Prepare the daily report".to_string());
    }
    let calls: Arc<Mutex<Vec<(&'static str, Value)>>> = Arc::default();
    let seed_of = || InstrumentationTraceSeed {
        trace_id: SEED_TRACE.into(),
        span_id: SEED_SPAN.into(),
        trace_flags: 1,
        decision: None,
    };
    let session_calls = calls.clone();
    let prepare_session_trace: PrepareSessionTraceFn =
        Arc::new(move |event: InstrumentationSessionStartedEvent| {
            session_calls
                .lock()
                .push(("session", serde_json::to_value(&event).unwrap()));
            Box::pin(async move { seed_of() })
        });
    let turn_calls = calls.clone();
    let prepare_turn_trace: PrepareTurnTraceFn =
        Arc::new(move |event: InstrumentationTurnStartedEvent| {
            turn_calls
                .lock()
                .push(("turn", serde_json::to_value(&event).unwrap()));
            Box::pin(async move { seed_of() })
        });
    let instrumentation = bind(
        &ctx,
        Some(
            Runtime {
                prepare_session_trace: Some(prepare_session_trace),
                prepare_turn_trace: Some(prepare_turn_trace),
                ..Default::default()
            }
            .build(),
        ),
    )
    .expect("bound");
    instrumentation
        .prepare_preamble(0, false, Some("turn-1".into()), None)
        .await;
    let calls = calls.lock();
    assert_eq!(
        calls.iter().map(|(kind, _)| *kind).collect::<Vec<_>>(),
        vec!["session", "turn"]
    );
    let session = &calls[0].1;
    assert_eq!(session["channelKind"], "channel:test");
    assert_eq!(session["scheduleId"], "daily-report");
    assert_eq!(session["title"], "Prepare the daily report");
}

#[tokio::test]
async fn keeps_the_step_entry_audience_for_the_rest_of_the_step() {
    let ctx = create_context(ChannelAudience::Private);
    let instrumentation = bind(&ctx, Some(Runtime::default().build())).expect("bound");
    let scope = instrumentation
        .prepare_execution()
        .begin_step(step_input(false))
        .await;
    ctx.lock().set(
        &CHANNEL_INSTRUMENTATION_KEY,
        projection(json!({ "audience": "public" })),
    );
    let attempt = HarnessStepInstrumentation::new(scope.clone())
        .prepare_attempt(PrepareAttemptInput {
            attempt_index: 0,
            runtime_context: JsonObject::new(),
            step_index: 0,
            turn_id: "turn-1".into(),
        })
        .expect("attempt");
    assert_eq!(content_of(attempt.telemetry()), (false, false));
    assert_eq!(
        content_of(scope.telemetry(&JsonObject::new())),
        (false, false)
    );
    scope.finish();
}

#[tokio::test]
async fn uses_one_framework_owned_span_tree_when_the_runtime_owns_agent_spans() {
    let ctx = create_context(ChannelAudience::Public);
    let instrumentation = bind(
        &ctx,
        Some(
            Runtime {
                memory_operations: true,
                owns_agent_spans: true,
                ..Default::default()
            }
            .build(),
        ),
    )
    .expect("bound");
    let scope = instrumentation
        .prepare_execution()
        .begin_step(StepInstrumentationInput {
            session_state: Some(JsonObject::new()),
            ..step_input(true)
        })
        .await;
    // No `ai.eve.turn` span, so nothing parks `eve.harness.turnTrace` on session state.
    assert_eq!(scope.session_state_patch(), None);
    scope.finish();
}

fn memory_operation() -> InstrumentationMemoryOperation {
    InstrumentationMemoryOperation {
        idempotency_key: "memory:search".into(),
        operation_name: InstrumentationMemoryOperationName::SearchMemory,
        phase: "turn.started".into(),
        slot: "profile".into(),
        store_id: "memscope1_scope".into(),
        turn_id: Some("turn-1".into()),
    }
}

#[tokio::test]
async fn does_not_publish_memory_operations_without_a_memory_instrumentation_provider() {
    let events = Recorded::default();
    let instrumentation = bind(
        &create_context(ChannelAudience::Public),
        Some(
            Runtime {
                hooks: Some(hooks(&events, &Arc::default())),
                ..Default::default()
            }
            .build(),
        ),
    )
    .expect("bound");
    let executed = Arc::new(Mutex::new(0usize));
    let counter = executed.clone();
    let result = instrument_memory_operation(
        instrumentation.memory().as_ref(),
        memory_operation(),
        move || {
            *counter.lock() += 1;
            Box::pin(async {
                Ok(MemoryInstrumentationResult {
                    value: "recalled",
                    record_count: None,
                    output_records: None,
                })
            })
        },
    )
    .await;
    assert_eq!(result, Ok("recalled"));
    assert_eq!(*executed.lock(), 1);
    assert!(events.lock().is_empty());
}

#[tokio::test]
async fn publishes_memory_operations_with_the_effective_session_identity() {
    let events = Recorded::default();
    let ctx = create_context(ChannelAudience::Public);
    ctx.lock().set(
        &PARENT_SESSION_KEY,
        SessionParent {
            call_id: "call-1".into(),
            root_session_id: "conversation-root".into(),
            session_id: "parent-session".into(),
            turn: SessionTurn {
                id: "parent-turn".into(),
                sequence: 0,
            },
        },
    );
    let instrumentation = bind(
        &ctx,
        Some(
            Runtime {
                hooks: Some(hooks(&events, &Arc::default())),
                memory_operations: true,
                ..Default::default()
            }
            .build(),
        ),
    )
    .expect("bound");
    instrument_memory_operation(
        instrumentation.memory().as_ref(),
        memory_operation(),
        || {
            Box::pin(async {
                Ok(MemoryInstrumentationResult {
                    value: (),
                    record_count: Some(1),
                    output_records: Some(vec![InstrumentationMemoryRecord {
                        content: "The user prefers dark mode.".into(),
                        id: Some("preference".into()),
                    }]),
                })
            })
        },
    )
    .await
    .expect("memory operation");
    let wires: Vec<Value> = events
        .lock()
        .iter()
        .map(|event| serde_json::to_value(event).unwrap())
        .collect();
    assert_eq!(wires.len(), 2, "{wires:?}");
    assert_eq!(wires[0]["type"], "memory.operation.started");
    assert_eq!(wires[1]["type"], "memory.operation.completed");
    assert_eq!(wires[1]["recordCount"], 1);
    for wire in &wires {
        assert_eq!(wire["rootSessionId"], "conversation-root");
        assert_eq!(wire["sessionId"], "session-1");
    }
}

#[tokio::test]
async fn isolates_concurrent_step_decisions_and_audiences() {
    let ctx = create_context(ChannelAudience::Private);
    let execution = bind(
        &ctx,
        Some(
            Runtime {
                runtime_context_resolvers: vec![message_count_resolver()],
                ..Default::default()
            }
            .build(),
        ),
    )
    .expect("bound")
    .prepare_execution();
    let first = execution.begin_step(step_input(false)).await;
    {
        let mut guard = ctx.lock();
        guard.set(
            &CHANNEL_INSTRUMENTATION_KEY,
            projection(json!({ "audience": "public" })),
        );
        guard.set(
            &CONVERSATION_CONTEXT_KEY,
            conversation(ChannelAudience::Public),
        );
    }
    let second = execution.begin_step(step_input(false)).await;

    assert_eq!(resolve_message_count(&first), json!(0));
    assert_eq!(
        content_of(first.telemetry(&JsonObject::new())),
        (false, false)
    );
    assert_eq!(resolve_message_count(&second), json!(1));
    assert_eq!(
        content_of(second.telemetry(&JsonObject::new())),
        (true, true)
    );
    first.finish();
    second.finish();
}

#[tokio::test]
async fn uses_the_directional_decision_from_the_existing_trace_seed() {
    let ctx = create_context(ChannelAudience::Public);
    ctx.lock()
        .set(&SESSION_TRACE_SEED_KEY, seed(Some(record(true, false)), 1));
    let instrumentation = bind(&ctx, Some(Runtime::default().build()));
    assert_eq!(read_telemetry(instrumentation).await, (true, false));
}

/// Saves `ctx` and loads it back with its durable trace seed replaced by `raw_seed`, the way a
/// session resumes from a persisted context whose seed was written by another build.
async fn reload_with_seed(ctx: &SharedContext, raw_seed: Value) -> SharedContext {
    let mut data = serialize_context(&ctx.lock()).expect("serialize context");
    data.insert(SESSION_TRACE_SEED_KEY.name().to_string(), raw_seed);
    share(
        deserialize_context(data)
            .await
            .expect("a malformed seed must not fail the context load"),
    )
}

#[tokio::test]
async fn fails_a_malformed_durable_trace_decision_closed() {
    let ctx = create_context(ChannelAudience::Public);
    let ctx = reload_with_seed(
        &ctx,
        json!({
            "decision": { "action": "record", "recordInputs": "yes", "recordOutputs": true },
            "spanId": SEED_SPAN,
            "traceFlags": 1,
            "traceId": SEED_TRACE,
        }),
    )
    .await;
    let instrumentation = bind(&ctx, Some(Runtime::default().build()));
    assert_eq!(read_telemetry(instrumentation).await, (false, false));
}

#[tokio::test]
async fn fails_a_malformed_durable_forwarded_assertion_closed() {
    let ctx = create_context(ChannelAudience::Public);
    let ctx = reload_with_seed(
        &ctx,
        json!({
            "decision": { "action": "record", "recordInputs": true, "recordOutputs": true },
            "forwardedTracePolicy": { "originAudience": "public" },
            "spanId": SEED_SPAN,
            "traceFlags": 1,
            "traceId": SEED_TRACE,
        }),
    )
    .await;
    let instrumentation = bind(&ctx, Some(Runtime::default().build()));
    assert_eq!(read_telemetry(instrumentation).await, (false, false));
}

#[tokio::test]
async fn applies_the_live_audience_ceiling_to_a_seeded_decision() {
    let ctx = create_context(ChannelAudience::Private);
    ctx.lock()
        .set(&SESSION_TRACE_SEED_KEY, seed(Some(record(true, true)), 1));
    let instrumentation = bind(&ctx, Some(Runtime::default().build()));
    assert_eq!(read_telemetry(instrumentation).await, (false, false));
}

#[tokio::test]
async fn retains_content_after_a_local_subagent_adapter_refresh() {
    let ctx = create_context(ChannelAudience::Public);
    ctx.lock()
        .set(&SESSION_TRACE_SEED_KEY, seed(Some(record(true, true)), 1));
    adam_session::channel_context::set_channel_context(
        &mut ctx.lock(),
        ChannelAdapter::bare("subagent")
            .with_state(json!({"persisted": true}).as_object().cloned().unwrap()),
    );

    assert_eq!(
        ctx.lock()
            .get(&CONVERSATION_CONTEXT_KEY)
            .map(|context| context.audience),
        Some(ChannelAudience::Public)
    );
    let instrumentation = bind(&ctx, Some(Runtime::default().build()));
    assert_eq!(read_telemetry(instrumentation).await, (true, true));
}

#[tokio::test]
async fn derives_a_legacy_seed_decision_from_trace_flags() {
    let (policy, calls) = counted(|_| TracePolicyDecision::AudienceAware);
    let ctx = create_context(ChannelAudience::Public);
    ctx.lock().set(&SESSION_TRACE_SEED_KEY, seed(None, 0));
    let instrumentation = bind(&ctx, Some(Runtime::with_policy(policy).build()));
    assert_eq!(read_telemetry(instrumentation).await, (false, false));
    assert_eq!(*calls.lock(), 0);
}

// --- bindSessionInstrumentation --------------------------------------------------------------

#[tokio::test]
async fn uses_a_persisted_decision_without_migrating_the_durable_context() {
    let _serial = GLOBAL_RUNTIME.lock().await;
    reset_instrumentation_runtime();
    let (policy, calls) = counted(|_| TracePolicyDecision::AudienceAware);
    Runtime::with_policy(policy).register();
    let ctx = create_context(ChannelAudience::Public);
    scoped(ctx.clone(), async {
        ContextAgentTraceStateStore::new()
            .set_session(
                "session-1",
                AgentSessionTraceState {
                    channel_audience: None,
                    agent_name: None,
                    channel_kind: None,
                    channel_type: None,
                    context: span_context_from_parts(SEED_TRACE, SEED_SPAN, 1),
                    decision: Some(record(false, true)),
                    parent_lineage: None,
                    root_session_id: "session-1".into(),
                    schedule_id: None,
                    title: None,
                },
            )
            .await;
    })
    .await;
    let instrumentation =
        bind_session_instrumentation(&ctx, "test-agent", "session-1", "session-1");
    assert_eq!(read_telemetry(instrumentation).await, (false, true));
    assert!(trace_seed(&ctx).is_none());
    assert_eq!(*calls.lock(), 0);
    reset_instrumentation_runtime();
}

#[tokio::test]
async fn reevaluates_policy_for_seedless_steps() {
    let _serial = GLOBAL_RUNTIME.lock().await;
    reset_instrumentation_runtime();
    let (policy, calls) = counted(|call| {
        if call == 0 {
            TracePolicyDecision::Drop
        } else {
            TracePolicyDecision::AudienceAware
        }
    });
    Runtime::with_policy(policy).register();
    let ctx = create_context(ChannelAudience::Public);
    let instrumentation =
        bind_session_instrumentation(&ctx, "test-agent", "session-1", "session-1");
    assert_eq!(
        read_telemetry(instrumentation.clone()).await,
        (false, false)
    );
    assert_eq!(read_telemetry(instrumentation).await, (true, true));
    assert_eq!(*calls.lock(), 2);
    assert!(trace_seed(&ctx).is_none());
    reset_instrumentation_runtime();
}

#[tokio::test]
async fn does_not_treat_the_legacy_otel_marker_as_an_admission_decision() {
    let _serial = GLOBAL_RUNTIME.lock().await;
    reset_instrumentation_runtime();
    let (policy, calls) = counted(|_| TracePolicyDecision::AudienceAware);
    Runtime::with_policy(policy).register();
    let ctx = create_context(ChannelAudience::Public);
    ctx.lock().set(&OTEL_TRACE_ENABLED_KEY, false);
    let instrumentation =
        bind_session_instrumentation(&ctx, "test-agent", "session-1", "session-1");
    assert_eq!(read_telemetry(instrumentation).await, (true, true));
    assert_eq!(*calls.lock(), 1);
    assert!(trace_seed(&ctx).is_none());
    reset_instrumentation_runtime();
}

// --- initializeSessionInstrumentation: sampler admission ------------------------------------

fn register_seed_runtime(
    samples_trace: Option<SamplesTraceFn>,
    trace_policy: Option<TraceCapturePolicy>,
) {
    reset_instrumentation_runtime();
    Runtime {
        samples_trace,
        trace_policy,
        ..Default::default()
    }
    .seeding()
    .register();
}

fn counting_sampler(answer: bool) -> (SamplesTraceFn, Arc<Mutex<usize>>) {
    let calls = Arc::new(Mutex::new(0usize));
    let seen = calls.clone();
    let sampler: SamplesTraceFn = Arc::new(move |_trace_id, _operation| {
        *seen.lock() += 1;
        answer
    });
    (sampler, calls)
}

fn initialize(ctx: &SharedContext) -> SessionTraceContext {
    initialize_session_instrumentation("test-agent", &mut ctx.lock());
    trace_seed(ctx).expect("seed")
}

#[tokio::test]
async fn defers_sampler_admission_until_activation_metadata_is_available() {
    let _serial = GLOBAL_RUNTIME.lock().await;
    let (sampler, calls) = counting_sampler(false);
    register_seed_runtime(Some(sampler), None);
    let seed = initialize(&create_context(ChannelAudience::Public));
    assert_eq!(seed.trace_flags, 1);
    assert!(matches!(
        seed.decision,
        Some(InstrumentationDecision::Record { .. })
    ));
    assert_eq!(*calls.lock(), 0);
    reset_instrumentation_runtime();
}

#[tokio::test]
async fn keeps_the_seed_sampled_when_the_sampler_admits_the_trace() {
    let _serial = GLOBAL_RUNTIME.lock().await;
    register_seed_runtime(Some(counting_sampler(true).0), None);
    assert_eq!(
        initialize(&create_context(ChannelAudience::Public)).trace_flags,
        1
    );
    reset_instrumentation_runtime();
}

#[tokio::test]
async fn stays_sampled_when_no_sampler_capability_is_installed() {
    let _serial = GLOBAL_RUNTIME.lock().await;
    register_seed_runtime(None, None);
    assert_eq!(
        initialize(&create_context(ChannelAudience::Public)).trace_flags,
        1
    );
    reset_instrumentation_runtime();
}

#[tokio::test]
async fn skips_the_sampler_when_policy_already_drops_the_trace() {
    let _serial = GLOBAL_RUNTIME.lock().await;
    let (sampler, calls) = counting_sampler(true);
    register_seed_runtime(Some(sampler), Some(policy(TracePolicyDecision::Drop)));
    assert_eq!(
        initialize(&create_context(ChannelAudience::Public)).trace_flags,
        0
    );
    assert_eq!(*calls.lock(), 0);
    reset_instrumentation_runtime();
}

#[path = "runtime_eve_ports/forwarded_capture.rs"]
mod forwarded_capture;
