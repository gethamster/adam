//! 1:1 ports of eve's `tracing/agent-otel-provider.test.ts`.
//!
//! Events are built from eve's wire JSON. eve's `emitAttempt` drives the AI SDK hook bridge,
//! which adam does not have; [`emit_attempt`] publishes the lifecycle events that bridge
//! publishes (`step.attempt.started`, `model.call.*`, `tool.call.*`) straight onto the bound hooks,
//! with the same payloads, so the provider under test sees the same sequence. eve serializes
//! spans through the OTLP JSON serializer and `parseLocalTraceSegment` before asserting; these
//! ports assert the same attributes on the exported `SpanData`.
//!
//! Not portable: the `projectEvent` cases ("uses the stored session decision…", "preserves a
//! private decision…", "applies a fail-closed forwarded ceiling…", "caps forwarded content…",
//! "reconstructs a sampled public session decision…", "reconstructs an unsampled session…",
//! "fails closed when no trace decision source exists"): adam's dispatcher has no per-provider
//! `projectEvent` hook, so the projection runs inside each handler and returns nothing
//! observable; and "normalizes an event-carried drop…", whose malformed `recordInputs: "yes"`
//! seed is not representable in the typed `SESSION_TRACE_SEED_KEY`.

#![allow(clippy::disallowed_methods)]

use std::collections::HashSet;
use std::sync::Arc;

use adam_definitions::BoxFuture;
use adam_instrumentation::dispatch::{
    CreateInstrumentationHooksOptions, InstrumentationHooks, create_instrumentation_hooks,
};
use adam_instrumentation::lifecycle::{
    InstrumentationEvent, InstrumentationSessionStartedEvent, InstrumentationTurnStartedEvent,
};
use adam_instrumentation::trace_policy::{
    TraceCaptureContext, TraceCapturePolicy, TracePolicyDecision,
};
use adam_instrumentation_runtime::{
    AgentOtelInstrumentation, AgentOtelInstrumentationInput, create_agent_otel_instrumentation,
};
use adam_protocol::conversation::{
    ConversationChannel, ConversationEnvironment, InstrumentationChannelKind,
};
use adam_protocol::{ChannelAudience, RunMode};
use adam_tracing::agent_span_contract::{AgentSamplingOperation, SamplesTraceFn};
use adam_tracing::agent_span_id_generator::AgentSpanIdGenerator;
use adam_tracing::agent_trace_state::{
    AgentActionTraceState, AgentInvocationTraceState, AgentSessionTraceState, AgentTraceStateStore,
    AgentTurnTraceState, InMemoryAgentTraceStateStore,
};
use adam_tracing::content_span_processor::content_filtering_processor;
use adam_tracing::span_export_policy::{SpanExportDecision, SpanExportPolicy};
use opentelemetry::trace::{SpanId, Status, TraceContextExt, TraceId, TracerProvider as _};
use opentelemetry_sdk::trace::{
    IdGenerator, InMemorySpanExporter, SdkTracerProvider, SimpleSpanProcessor, SpanData,
    SpanProcessor,
};
use parking_lot::Mutex;
use serde_json::{Value, json};

// --- runtime --------------------------------------------------------------------------------

#[derive(Debug)]
struct SharedIds(Arc<AgentSpanIdGenerator>);

impl IdGenerator for SharedIds {
    fn new_trace_id(&self) -> TraceId {
        IdGenerator::new_trace_id(self.0.as_ref())
    }
    fn new_span_id(&self) -> SpanId {
        IdGenerator::new_span_id(self.0.as_ref())
    }
}

fn trace_context(audience: ChannelAudience) -> TraceCaptureContext {
    TraceCaptureContext {
        agent_name: "weather".into(),
        audience,
        channel: ConversationChannel {
            kind: InstrumentationChannelKind::normalize(Some("http")),
            name: None,
        },
        environment: ConversationEnvironment::Production,
        mode: RunMode::Conversation,
        principal_type: "anonymous".into(),
    }
}

struct TestRuntime {
    exporter: InMemorySpanExporter,
    root: InstrumentationHooks,
    hooks: InstrumentationHooks,
    provider: SdkTracerProvider,
    otel: AgentOtelInstrumentation,
}

impl TestRuntime {
    fn spans(&self) -> Vec<SpanData> {
        self.provider.force_flush().expect("flush");
        self.exporter.get_finished_spans().expect("spans")
    }

    fn hooks_for(&self, audience: ChannelAudience) -> InstrumentationHooks {
        self.root
            .for_trace(trace_context(audience))
            .unwrap_or_else(|| self.hooks.clone())
    }

    async fn prepare_session_trace(&self, event: Value) -> Value {
        let event: InstrumentationSessionStartedEvent =
            serde_json::from_value(strip_type(event)).expect("session.started");
        serde_json::to_value((self.otel.prepare_session_trace)(event).await).unwrap()
    }

    async fn prepare_turn_trace(&self, event: Value) -> Value {
        let event: InstrumentationTurnStartedEvent =
            serde_json::from_value(strip_type(event)).expect("turn.started");
        serde_json::to_value((self.otel.prepare_turn_trace)(event).await).unwrap()
    }
}

fn strip_type(mut event: Value) -> Value {
    event.as_object_mut().unwrap().remove("type");
    event
}

/// `createRuntime`'s trace policy argument: eve's default records everything, `null` omits it.
enum Policy {
    RecordAll,
    None,
    Custom(TraceCapturePolicy),
}

struct Options {
    state_store: Arc<dyn AgentTraceStateStore>,
    trace_policy: Policy,
    extra: Vec<Arc<dyn SpanProcessor>>,
    samples_trace: Option<SamplesTraceFn>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            state_store: Arc::new(InMemoryAgentTraceStateStore::new()),
            trace_policy: Policy::RecordAll,
            extra: Vec::new(),
            samples_trace: None,
        }
    }
}

fn create_runtime(options: Options) -> TestRuntime {
    let exporter = InMemorySpanExporter::default();
    let id_generator = Arc::new(AgentSpanIdGenerator::new());
    let mut builder = SdkTracerProvider::builder()
        .with_id_generator(SharedIds(id_generator.clone()))
        .with_span_processor(SimpleSpanProcessor::new(exporter.clone()));
    for processor in options.extra {
        builder = builder.with_span_processor(ArcProcessor(processor));
    }
    let provider = builder.build();
    let tracer = provider.tracer("eve.agent");
    let trace_policy = match options.trace_policy {
        Policy::RecordAll => Some(policy(TracePolicyDecision::Emit {
            record_inputs: true,
            record_outputs: true,
        })),
        Policy::None => None,
        Policy::Custom(policy) => Some(policy),
    };
    let otel = create_agent_otel_instrumentation(AgentOtelInstrumentationInput {
        environment: ConversationEnvironment::Production,
        record_inputs: true,
        record_outputs: true,
        framework_version: "test".into(),
        id_generator,
        samples_trace: options.samples_trace,
        state_store: options.state_store,
        tracer,
        trace_policy,
    });
    let root = create_instrumentation_hooks(
        vec![otel.hook.clone()].into(),
        CreateInstrumentationHooksOptions::default(),
    );
    let hooks = root
        .for_trace(trace_context(ChannelAudience::Public))
        .expect("root hooks bind");
    TestRuntime {
        exporter,
        root,
        hooks,
        provider,
        otel,
    }
}

#[derive(Debug)]
struct ArcProcessor(Arc<dyn SpanProcessor>);

impl SpanProcessor for ArcProcessor {
    fn on_start(&self, span: &mut opentelemetry_sdk::trace::Span, cx: &opentelemetry::Context) {
        self.0.on_start(span, cx);
    }
    fn on_end(&self, span: SpanData) {
        self.0.on_end(span);
    }
    fn force_flush(&self) -> opentelemetry_sdk::error::OTelSdkResult {
        self.0.force_flush()
    }
    fn shutdown_with_timeout(
        &self,
        timeout: std::time::Duration,
    ) -> opentelemetry_sdk::error::OTelSdkResult {
        self.0.shutdown_with_timeout(timeout)
    }
}

fn policy(decision: TracePolicyDecision) -> TraceCapturePolicy {
    Arc::new(move |_| Ok(decision))
}

fn redacting_metadata() -> (InMemorySpanExporter, Arc<dyn SpanProcessor>) {
    let metadata = InMemorySpanExporter::default();
    let processor = content_filtering_processor(
        Arc::new(SimpleSpanProcessor::new(metadata.clone())),
        vec![SpanExportPolicy {
            span: Some(Arc::new(|_| SpanExportDecision::Redact {
                inputs: true,
                outputs: true,
            })),
            attribute: None,
        }],
    );
    (metadata, processor)
}

// --- events ---------------------------------------------------------------------------------

async fn publish(hooks: &InstrumentationHooks, event: Value) {
    let event: InstrumentationEvent = serde_json::from_value(event.clone())
        .unwrap_or_else(|error| panic!("eve event {event}: {error}"));
    hooks.publish(event).await;
}

fn session_key(session_id: &str) -> String {
    adam_instrumentation::lifecycle::session_idempotency_key(session_id)
}

fn turn_key(session_id: &str, turn_id: &str) -> String {
    adam_instrumentation::lifecycle::turn_idempotency_key(session_id, turn_id)
}

#[derive(Default)]
struct TurnStart<'a> {
    channel_audience: Option<&'a str>,
    current_principal: Option<Value>,
    initiator_principal: Option<Value>,
    parent_lineage: Option<Value>,
    parent_trace_context: Option<Value>,
    root_session_id: Option<&'a str>,
    schedule_id: Option<&'a str>,
    title: Option<&'a str>,
    trace_seed: Option<Value>,
}

fn with_optional(mut value: Value, entries: &[(&str, Option<Value>)]) -> Value {
    for (key, entry) in entries {
        if let Some(entry) = entry {
            value[*key] = entry.clone();
        }
    }
    value
}

/// `publishTurnStarted`.
async fn publish_turn_started(
    hooks: &InstrumentationHooks,
    session_id: &str,
    turn_id: &str,
    sequence: u64,
    input: TurnStart<'_>,
) {
    let root_session_id = input.root_session_id.unwrap_or(session_id);
    publish(
        hooks,
        with_optional(
            json!({
                "agentName": "weather",
                "channelAudience": input.channel_audience.unwrap_or("public"),
                "channelKind": "http",
                "idempotencyKey": session_key(session_id),
                "rootSessionId": root_session_id,
                "sessionId": session_id,
                "type": "session.started",
            }),
            &[
                ("parentLineage", input.parent_lineage.clone()),
                ("parentTraceContext", input.parent_trace_context.clone()),
                ("scheduleId", input.schedule_id.map(Value::from)),
                ("title", input.title.map(Value::from)),
                ("traceSeed", input.trace_seed.clone()),
            ],
        ),
    )
    .await;
    publish(
        hooks,
        with_optional(
            json!({
                "idempotencyKey": turn_key(session_id, turn_id),
                "rootSessionId": root_session_id,
                "sequence": sequence,
                "sessionId": session_id,
                "turnId": turn_id,
                "type": "turn.started",
            }),
            &[
                ("currentPrincipal", input.current_principal),
                ("initiatorPrincipal", input.initiator_principal),
                ("parentLineage", input.parent_lineage),
                ("parentTraceContext", input.parent_trace_context),
            ],
        ),
    )
    .await;
}

/// `completeTurn`: the turn span itself is emitted at the turn's session transition.
async fn complete_turn(hooks: &InstrumentationHooks, session_id: &str, turn_id: &str) {
    publish(
        hooks,
        json!({ "idempotencyKey": turn_key(session_id, turn_id), "sessionId": session_id, "turnId": turn_id, "type": "turn.completed" }),
    )
    .await;
    publish(
        hooks,
        json!({ "idempotencyKey": session_key(session_id), "sessionId": session_id, "turnId": turn_id, "type": "session.waiting" }),
    )
    .await;
}

#[derive(Default)]
struct Attempt<'a> {
    channel_audience: Option<ChannelAudience>,
    parent_trace_context: Option<Value>,
    runtime_context: Option<Value>,
    provider_metadata: Option<Value>,
    action_kind: Option<&'a str>,
    tool_error: bool,
    attempt_error: bool,
}

fn audience_str(audience: ChannelAudience) -> &'static str {
    match audience {
        ChannelAudience::Public => "public",
        ChannelAudience::Private => "private",
        _ => "unknown",
    }
}

/// `emitAttempt`, publishing the bridge's lifecycle events directly.
async fn emit_attempt(
    runtime: &TestRuntime,
    session_id: &str,
    turn_id: &str,
    sequence: u64,
    input: Attempt<'_>,
) {
    let audience = input.channel_audience.unwrap_or(ChannelAudience::Public);
    let hooks = runtime.hooks_for(audience);
    let scope = json!({
        "attemptId": format!("{session_id}:{turn_id}:0:0"),
        "attemptIndex": 0,
        "channelAudience": audience_str(audience),
        "functionId": "weather",
        "sessionId": session_id,
        "stepIndex": 0,
        "turnId": turn_id,
    });
    let attempt_id = format!("{session_id}:{turn_id}:0:0");
    publish_turn_started(
        &hooks,
        session_id,
        turn_id,
        sequence,
        TurnStart {
            channel_audience: Some(audience_str(audience)),
            parent_trace_context: input.parent_trace_context.clone(),
            ..Default::default()
        },
    )
    .await;
    let attempt_key = format!("attempt:{attempt_id}");
    publish(
        &hooks,
        with_optional(
            json!({
                "idempotencyKey": attempt_key,
                "operation": { "modelId": "claude-test", "operationId": "ai.streamText", "provider": "anthropic" },
                "scope": scope,
                "type": "step.attempt.started",
            }),
            &[("runtimeContext", input.runtime_context.clone())],
        ),
    )
    .await;
    let model_key = format!("model:{attempt_id}:0");
    publish(
        &hooks,
        with_optional(
            json!({
                "idempotencyKey": model_key,
                "input": {
                    "instructions": "You are a weather assistant (system prompt).",
                    "messages": [{ "content": "real user text", "providerOptions": { "anthropic": { "signature": "sig-blob" } }, "role": "user" }],
                },
                "model": { "modelId": "claude-test", "provider": "anthropic" },
                "scope": scope,
                "type": "model.call.started",
            }),
            &[("runtimeContext", input.runtime_context.clone())],
        ),
    )
    .await;
    publish(
        &hooks,
        json!({
            "content": [
                { "type": "reasoning", "text": "thinking about weather" },
                { "type": "text", "text": "Checking the weather." },
                { "type": "tool-call", "callId": "search-1", "input": { "query": "weather today" }, "toolName": "web_search" },
                { "type": "tool-result", "callId": "search-1", "input": { "query": "weather today" }, "output": { "results": ["sunny"] }, "toolName": "web_search" },
            ],
            "finishReason": "tool-calls",
            "idempotencyKey": model_key,
            "responseModelId": "claude-response",
            "responseId": "response-1",
            "scope": scope,
            "type": "model.call.completed",
            "usage": { "inputTokenDetails": { "cacheReadTokens": 4, "cacheWriteTokens": 2 }, "inputTokens": 10, "outputTokens": 5 },
        }),
    )
    .await;
    let action_key =
        adam_instrumentation::lifecycle::action_idempotency_key(session_id, turn_id, "tool-1");
    publish(
        &hooks,
        json!({
            "callId": "tool-1",
            "idempotencyKey": action_key,
            "input": { "secret": "value" },
            "kind": input.action_kind.unwrap_or("tool-call"),
            "name": "weather",
            "scope": scope,
            "type": "action.started",
        }),
    )
    .await;
    let tool_key = format!("tool:{attempt_id}:tool-1:0");
    publish(
        &hooks,
        json!({
            "callId": "tool-1",
            "idempotencyKey": tool_key,
            "input": { "secret": "value" },
            "scope": scope,
            "toolName": "weather",
            "type": "tool.call.started",
        }),
    )
    .await;
    if input.tool_error {
        publish(
            &hooks,
            json!({ "error": { "message": "tool failed", "name": "Error" }, "idempotencyKey": tool_key, "scope": scope, "type": "tool.call.failed" }),
        )
        .await;
        publish(
            &hooks,
            json!({
                "error": { "message": "tool failed", "name": "Error" },
                "errorCode": "TOOL_CALL_FAILED",
                "idempotencyKey": action_key,
                "outcome": "failed",
                "scope": scope,
                "type": "action.failed",
            }),
        )
        .await;
    } else {
        publish(
            &hooks,
            json!({ "idempotencyKey": tool_key, "output": { "output": { "temperature": 72 }, "type": "result" }, "scope": scope, "type": "tool.call.completed" }),
        )
        .await;
        publish(
            &hooks,
            json!({
                "idempotencyKey": action_key,
                "outcome": "completed",
                "output": { "output": { "temperature": 72 }, "type": "result" },
                "scope": scope,
                "type": "action.completed",
            }),
        )
        .await;
    }
    if let Some(metadata) = input.provider_metadata {
        publish(
            &hooks,
            json!({ "idempotencyKey": attempt_key, "providerMetadata": metadata, "scope": scope, "type": "step.attempt.metadata" }),
        )
        .await;
    }
    publish(
        &hooks,
        if input.attempt_error {
            json!({ "error": { "message": "attempt failed", "name": "Error" }, "idempotencyKey": attempt_key, "scope": scope, "type": "step.attempt.failed" })
        } else {
            json!({ "idempotencyKey": attempt_key, "scope": scope, "type": "step.attempt.completed" })
        },
    )
    .await;
    complete_turn(&hooks, session_id, turn_id).await;
}

// --- span helpers ---------------------------------------------------------------------------

fn by_name<'a>(spans: &'a [SpanData], name: &str) -> Vec<&'a SpanData> {
    spans.iter().filter(|span| span.name == name).collect()
}

fn attr(span: &SpanData, key: &str) -> Option<Value> {
    span.attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .map(|kv| match &kv.value {
            opentelemetry::Value::Bool(value) => json!(value),
            opentelemetry::Value::I64(value) => json!(value),
            opentelemetry::Value::F64(value) => json!(value),
            opentelemetry::Value::String(value) => json!(value.as_str()),
            opentelemetry::Value::Array(array) => match array {
                opentelemetry::Array::String(values) => {
                    json!(values.iter().map(|v| v.as_str()).collect::<Vec<_>>())
                }
                other => json!(format!("{other:?}")),
            },
            other => json!(other.to_string()),
        })
}

fn has_parent(span: &SpanData) -> bool {
    span.parent_span_id != SpanId::INVALID
}

fn trace_seed_json(span: char, trace: char, flags: u32) -> Value {
    json!({ "spanId": span.to_string().repeat(16), "traceFlags": flags, "traceId": trace.to_string().repeat(32) })
}

// --- cases ----------------------------------------------------------------------------------

#[tokio::test]
async fn exports_explicit_names_for_spans_across_bounded_activation_traces() {
    for audience in [ChannelAudience::Public, ChannelAudience::Private] {
        let (metadata, processor) = redacting_metadata();
        let runtime = create_runtime(Options {
            extra: vec![processor],
            ..Default::default()
        });
        for sequence in [0, 1] {
            emit_attempt(
                &runtime,
                "session-1",
                &format!("turn_{sequence}"),
                sequence,
                Attempt {
                    channel_audience: Some(audience),
                    ..Default::default()
                },
            )
            .await;
        }
        let exported = runtime.spans();
        let trace_ids: HashSet<TraceId> = exported
            .iter()
            .map(|span| span.span_context.trace_id())
            .collect();
        assert_eq!(trace_ids.len(), 2, "{audience:?}");
        for spans in [exported.clone(), metadata.get_finished_spans().unwrap()] {
            assert_eq!(spans.len(), exported.len());
            for span in &spans {
                assert_eq!(attr(span, "resource.name"), Some(json!(span.name.as_ref())));
                assert_eq!(
                    attr(span, "operation.name"),
                    Some(attr(span, "gen_ai.operation.name").unwrap_or(json!(span.name.as_ref())))
                );
                assert_eq!(attr(span, "agent.trace.schema.version"), Some(json!(4)));
                assert_eq!(
                    attr(span, "gen_ai.conversation.id"),
                    Some(json!("session-1"))
                );
            }
            assert!(by_name(&spans, "agent.session").is_empty());
            let turns = by_name(&spans, "invoke_agent weather");
            assert_eq!(turns.len(), 2);
            assert!(turns.iter().all(|span| !has_parent(span)));
            assert_eq!(
                turns
                    .iter()
                    .map(|span| attr(span, "agent.turn.outcome"))
                    .collect::<Vec<_>>(),
                vec![Some(json!("completed")), Some(json!("completed"))]
            );
        }
    }
}

#[tokio::test]
async fn exports_the_turn_outcome_after_content_redaction_and_event_removal() {
    for outcome in ["completed", "failed", "cancelled"] {
        let (metadata, processor) = redacting_metadata();
        let runtime = create_runtime(Options {
            extra: vec![processor],
            ..Default::default()
        });
        publish_turn_started(
            &runtime.hooks,
            "session-1",
            "turn_0",
            0,
            TurnStart::default(),
        )
        .await;
        let mut terminal = json!({
            "idempotencyKey": turn_key("session-1", "turn_0"),
            "sessionId": "session-1",
            "turnId": "turn_0",
            "type": format!("turn.{outcome}"),
        });
        if outcome == "failed" {
            terminal["error"] = json!({ "message": "private failure", "name": "Error" });
        }
        publish(&runtime.hooks, terminal).await;
        publish(
            &runtime.hooks,
            json!({ "idempotencyKey": session_key("session-1"), "sessionId": "session-1", "turnId": "turn_0", "type": "session.waiting" }),
        )
        .await;
        runtime.spans();
        let spans = metadata.get_finished_spans().unwrap();
        let turn = by_name(&spans, "invoke_agent weather")[0];
        assert_eq!(attr(turn, "agent.turn.outcome"), Some(json!(outcome)));
        assert_eq!(
            matches!(turn.status, Status::Error { .. }),
            outcome == "failed",
            "{outcome}: {:?}",
            turn.status
        );
        let serialized = format!(
            "{:?}",
            spans
                .iter()
                .map(|s| (&s.attributes, &s.status))
                .collect::<Vec<_>>()
        );
        assert!(
            !serialized.contains("private failure"),
            "{outcome}: {serialized}"
        );
    }
}

fn session_event(session_id: &str, extra: Value) -> Value {
    let mut event = json!({
        "agentName": "weather",
        "idempotencyKey": session_key(session_id),
        "rootSessionId": session_id,
        "sessionId": session_id,
        "type": "session.started",
    });
    for (key, value) in extra.as_object().unwrap() {
        event[key] = value.clone();
    }
    event
}

fn turn_event(session_id: &str, turn_id: &str) -> Value {
    json!({
        "idempotencyKey": turn_key(session_id, turn_id),
        "rootSessionId": session_id,
        "sequence": 0,
        "sessionId": session_id,
        "turnId": turn_id,
        "type": "turn.started",
    })
}

fn span_context_json(span: &SpanData) -> Value {
    json!({
        "spanId": span.span_context.span_id().to_string(),
        "traceFlags": span.span_context.trace_flags().to_u8(),
        "traceId": span.span_context.trace_id().to_string(),
    })
}

fn identity(trace: &Value) -> Value {
    json!({ "spanId": trace["spanId"], "traceFlags": trace["traceFlags"], "traceId": trace["traceId"] })
}

#[tokio::test]
async fn prepares_a_stable_stream_trace_before_lifecycle_hooks_observe_the_turn() {
    let runtime = create_runtime(Options::default());
    let session = session_event("session-1", json!({}));
    let turn = turn_event("session-1", "turn-1");
    let session_trace = runtime.prepare_session_trace(session.clone()).await;
    let turn_trace = runtime.prepare_turn_trace(turn.clone()).await;
    publish(&runtime.hooks, session).await;
    publish(&runtime.hooks, turn.clone()).await;
    let replayed = runtime.prepare_turn_trace(turn).await;
    complete_turn(&runtime.hooks, "session-1", "turn-1").await;
    let spans = runtime.spans();

    assert_eq!(turn_trace, session_trace);
    assert_eq!(replayed, turn_trace);
    let invocation = by_name(&spans, "invoke_agent weather")[0];
    assert!(by_name(&spans, "agent.session").is_empty());
    assert_eq!(span_context_json(invocation), identity(&turn_trace));
    assert!(!has_parent(invocation));
}

#[tokio::test]
async fn applies_trace_policy_to_principals_before_sampling_and_storage() {
    let policies: [Option<(bool, bool)>; 5] = [
        None,
        Some((false, false)),
        Some((false, true)),
        Some((true, false)),
        Some((true, true)),
    ];
    for directions in policies {
        let store = Arc::new(InMemoryAgentTraceStateStore::new());
        let samples: Arc<Mutex<Vec<String>>> = Arc::default();
        let seen = samples.clone();
        let samples_trace: SamplesTraceFn = Arc::new(
            move |trace_id: &str, operation: Option<&AgentSamplingOperation>| {
                seen.lock().push(format!("{trace_id} {operation:?}"));
                true
            },
        );
        let decision = match directions {
            None => TracePolicyDecision::Drop,
            Some((record_inputs, record_outputs)) => TracePolicyDecision::Emit {
                record_inputs,
                record_outputs,
            },
        };
        let runtime = create_runtime(Options {
            state_store: store.clone(),
            trace_policy: Policy::Custom(policy(decision)),
            samples_trace: Some(samples_trace),
            ..Default::default()
        });
        let includes_id = directions == Some((true, true));
        runtime
            .prepare_session_trace(session_event(
                "session-1",
                json!({ "channelAudience": "public" }),
            ))
            .await;
        let mut turn = turn_event("session-1", "turn-1");
        turn["currentPrincipal"] = json!({ "id": "current-secret", "type": "service" });
        turn["initiatorPrincipal"] = json!({ "id": "initiator-secret", "type": "user" });
        runtime.prepare_turn_trace(turn).await;
        let stored = store.get_turn("session-1", "turn-1").await;
        let principals = stored.map(|turn| {
            (
                serde_json::to_value(turn.current_principal).unwrap(),
                serde_json::to_value(turn.initiator_principal).unwrap(),
            )
        });
        let label = format!("{directions:?}");
        let (current, initiator) = principals.expect("stored turn");
        assert_eq!(
            current,
            if includes_id {
                json!({ "id": "current-secret", "type": "service" })
            } else {
                json!({ "type": "service" })
            },
            "{label}"
        );
        assert_eq!(
            initiator,
            if includes_id {
                json!({ "id": "initiator-secret", "type": "user" })
            } else {
                json!({ "type": "user" })
            },
            "{label}"
        );
        let samples = samples.lock().clone();
        assert_eq!(samples.len(), usize::from(directions.is_some()), "{label}");
        if !includes_id {
            assert!(!format!("{samples:?}").contains("-secret"), "{label}");
        }
        complete_turn(&runtime.hooks, "session-1", "turn-1").await;
        let spans = runtime.spans();
        assert_eq!(spans.len(), usize::from(directions.is_some()), "{label}");
        if directions.is_some() {
            assert_eq!(
                attr(&spans[0], "agent.principal.current.type"),
                Some(json!("service"))
            );
            assert_eq!(
                attr(&spans[0], "agent.principal.current.id"),
                includes_id.then(|| json!("current-secret"))
            );
            assert_eq!(
                attr(&spans[0], "agent.principal.initiator.id"),
                includes_id.then(|| json!("initiator-secret"))
            );
        }
    }
}

#[tokio::test]
async fn exports_and_activates_standard_memory_spans() {
    let runtime = create_runtime(Options::default());
    publish_turn_started(
        &runtime.hooks,
        "session-1",
        "turn-1",
        0,
        TurnStart::default(),
    )
    .await;
    let operation = json!({
        "idempotencyKey": "eve-memory-operation-v1:session-1:0:turn-1:turn.started:profile",
        "operationName": "search_memory",
        "phase": "turn.started",
        "rootSessionId": "session-1",
        "sessionId": "session-1",
        "slot": "profile",
        "storeId": "memscope1_scope",
        "turnId": "turn-1",
    });
    let mut started = operation.clone();
    started["type"] = json!("memory.operation.started");
    publish(&runtime.hooks, started).await;
    // eve spies on `context.with`; adam's memory bridge attaches the span's context around the
    // provider body, so the body reads the active context itself.
    let memory_context = runtime
        .otel
        .memory
        .run_in_context(
            adam_tracing::agent_memory_instrumentation::MemoryExecutionOperation {
                idempotency_key: operation["idempotencyKey"].as_str().unwrap(),
                session_id: "session-1",
                turn_id: Some("turn-1"),
            },
            async { opentelemetry::Context::current() },
        )
        .await;
    let mut completed = operation;
    completed["type"] = json!("memory.operation.completed");
    completed["outputRecords"] =
        json!([{ "content": "The user prefers dark mode.", "id": "preference" }]);
    completed["recordCount"] = json!(1);
    publish(&runtime.hooks, completed).await;
    complete_turn(&runtime.hooks, "session-1", "turn-1").await;
    let spans = runtime.spans();

    let memory = by_name(&spans, "search_memory")[0];
    let turn = by_name(&spans, "invoke_agent weather")[0];
    assert_eq!(memory.span_kind, opentelemetry::trace::SpanKind::Client);
    assert_eq!(memory.parent_span_id, turn.span_context.span_id());
    assert_eq!(
        memory_context.span().span_context().span_id(),
        memory.span_context.span_id()
    );
    for (key, value) in [
        ("agent.memory.phase", json!("turn.started")),
        ("agent.memory.slot", json!("profile")),
        ("agent.turn.id", json!("turn-1")),
        ("gen_ai.memory.record.count", json!(1)),
        ("gen_ai.memory.store.id", json!("memscope1_scope")),
        ("gen_ai.operation.name", json!("search_memory")),
        ("operation.name", json!("search_memory")),
        ("resource.name", json!("search_memory")),
    ] {
        assert_eq!(attr(memory, key), Some(value), "{key}");
    }
    for absent in [
        "agent.framework.name",
        "agent.framework.version",
        "agent.session.id",
    ] {
        assert_eq!(attr(memory, absent), None, "{absent}");
    }
    assert_eq!(
        attr(memory, "gen_ai.memory.records"),
        Some(json!(
            r#"[{"content":"The user prefers dark mode.","id":"preference"}]"#
        ))
    );
}

#[tokio::test]
async fn uses_the_pre_allocated_trace_seed_for_the_first_activation_root() {
    let runtime = create_runtime(Options::default());
    let seed = trace_seed_json('a', 'b', 1);
    let session = session_event("session-seed", json!({ "traceSeed": seed }));
    let turn = turn_event("session-seed", "turn-1");
    runtime.prepare_session_trace(session.clone()).await;
    runtime.prepare_turn_trace(turn.clone()).await;
    publish(&runtime.hooks, session).await;
    publish(&runtime.hooks, turn).await;
    complete_turn(&runtime.hooks, "session-seed", "turn-1").await;
    let spans = runtime.spans();
    let invocation = by_name(&spans, "invoke_agent weather")[0];
    assert!(by_name(&spans, "agent.session").is_empty());
    assert_eq!(span_context_json(invocation), seed);
    assert!(!has_parent(invocation));
    assert_eq!(
        attr(invocation, "operation.name"),
        Some(json!("invoke_agent"))
    );
    assert_eq!(
        attr(invocation, "resource.name"),
        Some(json!("invoke_agent weather"))
    );
}

#[tokio::test]
async fn links_a_delegated_activation_to_the_exact_caller_from_its_own_trace() {
    let runtime = create_runtime(Options::default());
    let parent = trace_seed_json('c', 'd', 1);
    let seed = trace_seed_json('a', 'b', 1);
    publish_turn_started(
        &runtime.hooks,
        "child-session",
        "child-turn",
        0,
        TurnStart {
            current_principal: Some(json!({ "id": "user-123", "type": "user" })),
            initiator_principal: Some(json!({ "type": "none" })),
            parent_lineage: Some(json!({
                "callId": "call-child",
                "sessionId": "parent-session",
                "subagentName": "researcher",
                "turnId": "parent-turn",
            })),
            parent_trace_context: Some(parent.clone()),
            root_session_id: Some("root-session"),
            schedule_id: Some("daily-report"),
            title: Some("Research the incident"),
            trace_seed: Some(seed.clone()),
            ..Default::default()
        },
    )
    .await;
    complete_turn(&runtime.hooks, "child-session", "child-turn").await;
    let spans = runtime.spans();
    let invocation = by_name(&spans, "invoke_agent weather")[0];
    assert!(by_name(&spans, "agent.session").is_empty());
    assert_eq!(
        invocation.span_context.trace_id().to_string(),
        seed["traceId"].as_str().unwrap()
    );
    assert!(!has_parent(invocation));
    let links: Vec<(Value, Vec<(String, String)>)> = invocation
        .links
        .iter()
        .map(|link| {
            (
                json!({
                    "spanId": link.span_context.span_id().to_string(),
                    "traceFlags": link.span_context.trace_flags().to_u8(),
                    "traceId": link.span_context.trace_id().to_string(),
                    "isRemote": link.span_context.is_remote(),
                }),
                link.attributes
                    .iter()
                    .map(|kv| (kv.key.to_string(), kv.value.to_string()))
                    .collect(),
            )
        })
        .collect();
    let mut expected_context = parent.clone();
    expected_context["isRemote"] = json!(false);
    assert_eq!(
        links,
        vec![(
            expected_context,
            vec![("eve.link.type".to_string(), "agent.dispatch".to_string())]
        )]
    );
    for (key, value) in [
        ("agent.parent_call.id", json!("call-child")),
        ("agent.parent_run.id", json!("parent-session")),
        ("agent.principal.current.id", json!("user-123")),
        ("agent.principal.current.type", json!("user")),
        ("agent.principal.initiator.type", json!("none")),
        ("agent.run.id", json!("child-session")),
        ("agent.run.type", json!("subagent")),
        ("agent.trace.content.input", json!(true)),
        ("agent.trace.content.output", json!(true)),
        ("gen_ai.conversation.id", json!("root-session")),
        ("gen_ai.operation.name", json!("invoke_agent")),
    ] {
        assert_eq!(attr(invocation, key), Some(value), "{key}");
    }
    for absent in [
        "agent.channel.kind",
        "agent.schedule.id",
        "agent.session.origin",
        "agent.session.title",
        "agent.principal.initiator.id",
        "agent.root_run.id",
        "agent.session.id",
        "vercel.session_id",
    ] {
        assert_eq!(attr(invocation, absent), None, "{absent}");
    }
}

/// `vi.spyOn(store, "setSession")`.
struct CountingStore {
    inner: InMemoryAgentTraceStateStore,
    set_session_calls: Mutex<usize>,
}

impl AgentTraceStateStore for CountingStore {
    fn delete_action<'a>(&'a self, key: &'a str) -> BoxFuture<'a, ()> {
        self.inner.delete_action(key)
    }
    fn delete_action_anchors<'a>(&'a self, session_id: &'a str) -> BoxFuture<'a, ()> {
        self.inner.delete_action_anchors(session_id)
    }
    fn delete_actions<'a>(
        &'a self,
        session_id: &'a str,
        turn_id: Option<&'a str>,
    ) -> BoxFuture<'a, ()> {
        self.inner.delete_actions(session_id, turn_id)
    }
    fn delete_invocation<'a>(&'a self, key: &'a str) -> BoxFuture<'a, ()> {
        self.inner.delete_invocation(key)
    }
    fn delete_invocations<'a>(
        &'a self,
        session_id: &'a str,
        turn_id: Option<&'a str>,
    ) -> BoxFuture<'a, ()> {
        self.inner.delete_invocations(session_id, turn_id)
    }
    fn delete_session<'a>(&'a self, session_id: &'a str) -> BoxFuture<'a, ()> {
        self.inner.delete_session(session_id)
    }
    fn delete_turn<'a>(&'a self, session_id: &'a str, turn_id: &'a str) -> BoxFuture<'a, ()> {
        self.inner.delete_turn(session_id, turn_id)
    }
    fn find_action<'a>(
        &'a self,
        session_id: &'a str,
        call_id: &'a str,
    ) -> BoxFuture<'a, Option<AgentActionTraceState>> {
        self.inner.find_action(session_id, call_id)
    }
    fn find_action_anchor<'a>(
        &'a self,
        session_id: &'a str,
        turn_id: &'a str,
        call_id: &'a str,
    ) -> BoxFuture<'a, Option<AgentActionTraceState>> {
        self.inner.find_action_anchor(session_id, turn_id, call_id)
    }
    fn find_invocations<'a>(
        &'a self,
        session_id: Option<&'a str>,
        turn_id: Option<&'a str>,
        parent: Option<&'a str>,
    ) -> BoxFuture<'a, Vec<AgentInvocationTraceState>> {
        self.inner.find_invocations(session_id, turn_id, parent)
    }
    fn get_action<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Option<AgentActionTraceState>> {
        self.inner.get_action(key)
    }
    fn get_session<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, Option<AgentSessionTraceState>> {
        self.inner.get_session(session_id)
    }
    fn get_turn<'a>(
        &'a self,
        session_id: &'a str,
        turn_id: &'a str,
    ) -> BoxFuture<'a, Option<AgentTurnTraceState>> {
        self.inner.get_turn(session_id, turn_id)
    }
    fn set_action<'a>(&'a self, key: &'a str, state: AgentActionTraceState) -> BoxFuture<'a, ()> {
        self.inner.set_action(key, state)
    }
    fn set_action_anchor<'a>(
        &'a self,
        key: &'a str,
        state: AgentActionTraceState,
    ) -> BoxFuture<'a, ()> {
        self.inner.set_action_anchor(key, state)
    }
    fn set_invocation<'a>(
        &'a self,
        key: &'a str,
        state: AgentInvocationTraceState,
    ) -> BoxFuture<'a, ()> {
        self.inner.set_invocation(key, state)
    }
    fn set_session<'a>(
        &'a self,
        session_id: &'a str,
        state: AgentSessionTraceState,
    ) -> BoxFuture<'a, ()> {
        *self.set_session_calls.lock() += 1;
        self.inner.set_session(session_id, state)
    }
    fn set_turn<'a>(
        &'a self,
        session_id: &'a str,
        turn_id: &'a str,
        state: AgentTurnTraceState,
    ) -> BoxFuture<'a, ()> {
        self.inner.set_turn(session_id, turn_id, state)
    }
    fn update_turn<'a>(
        &'a self,
        session_id: &'a str,
        turn_id: &'a str,
        update: Box<dyn FnOnce(AgentTurnTraceState) -> AgentTurnTraceState + Send + 'a>,
    ) -> BoxFuture<'a, ()> {
        self.inner.update_turn(session_id, turn_id, update)
    }
}

#[tokio::test]
async fn samples_and_exports_preamble_prepared_activation_metadata_consistently() {
    let store = Arc::new(CountingStore {
        inner: InMemoryAgentTraceStateStore::new(),
        set_session_calls: Mutex::new(0),
    });
    let operations: Arc<Mutex<Vec<AgentSamplingOperation>>> = Arc::default();
    let seen = operations.clone();
    let samples_trace: SamplesTraceFn = Arc::new(move |_trace_id, operation| {
        if let Some(operation) = operation {
            seen.lock().push(operation.clone());
        }
        true
    });
    let runtime = create_runtime(Options {
        state_store: store.clone(),
        samples_trace: Some(samples_trace),
        ..Default::default()
    });
    let session_id = "session-early";
    runtime
        .prepare_session_trace(session_event(
            session_id,
            json!({
                "channelAudience": "public",
                "channelKind": "http",
                "scheduleId": "daily-report",
                "title": "Prepared before sampling",
            }),
        ))
        .await;
    runtime
        .prepare_turn_trace(turn_event(session_id, "turn-1"))
        .await;
    let expected = [
        ("agent.channel.kind", json!("http")),
        ("agent.schedule.id", json!("daily-report")),
        ("agent.session.origin", json!("schedule")),
        ("agent.session.title", json!("Prepared before sampling")),
    ];
    {
        let operations = operations.lock();
        let operation = operations.first().expect("sampled with the activation");
        for (key, value) in &expected {
            let actual = operation.attributes.get(*key).map(|value| match value {
                adam_tracing::agent_span_contract::AgentSamplingAttributeValue::String(s) => {
                    json!(s)
                }
                adam_tracing::agent_span_contract::AgentSamplingAttributeValue::Int(i) => json!(i),
                adam_tracing::agent_span_contract::AgentSamplingAttributeValue::Bool(b) => {
                    json!(b)
                }
            });
            assert_eq!(actual.as_ref(), Some(value), "{key}");
        }
    }
    publish_turn_started(
        &runtime.hooks,
        session_id,
        "turn-1",
        0,
        TurnStart {
            schedule_id: Some("daily-report"),
            title: Some("Prepared before sampling"),
            ..Default::default()
        },
    )
    .await;
    complete_turn(&runtime.hooks, session_id, "turn-1").await;
    let spans = runtime.spans();
    let invocation = by_name(&spans, "invoke_agent weather")[0];
    for (key, value) in expected {
        assert_eq!(attr(invocation, key), Some(value), "{key}");
    }
    assert_eq!(*store.set_session_calls.lock(), 1);
}

#[tokio::test]
async fn falls_back_to_fresh_ids_when_no_trace_seed_is_present() {
    let runtime = create_runtime(Options::default());
    let session = session_event("session-noseed", json!({}));
    let turn = turn_event("session-noseed", "turn-1");
    let trace = runtime.prepare_session_trace(session.clone()).await;
    let turn_trace = runtime.prepare_turn_trace(turn.clone()).await;
    publish(&runtime.hooks, session).await;
    publish(&runtime.hooks, turn).await;
    complete_turn(&runtime.hooks, "session-noseed", "turn-1").await;
    let spans = runtime.spans();
    let invocation = by_name(&spans, "invoke_agent weather")[0];
    assert_eq!(turn_trace, trace);
    assert_eq!(span_context_json(invocation), identity(&trace));
    assert!(!has_parent(invocation));
}

#[tokio::test]
async fn passes_the_channel_to_the_policy_on_the_seedless_fallback_path() {
    let captured: Arc<Mutex<Option<TraceCaptureContext>>> = Arc::default();
    let seen = captured.clone();
    let runtime = create_runtime(Options {
        trace_policy: Policy::Custom(Arc::new(move |trace| {
            *seen.lock() = Some(trace.clone());
            Ok(TracePolicyDecision::AudienceAware)
        })),
        ..Default::default()
    });
    runtime
        .prepare_session_trace(session_event(
            "session-noseed-kind",
            json!({ "channelKind": "channel:slack" }),
        ))
        .await;
    assert_eq!(
        captured
            .lock()
            .as_ref()
            .map(|trace| trace.channel.kind.as_str().to_string()),
        Some("channel:slack".to_string())
    );
}

#[tokio::test]
async fn allocates_independent_trace_context_for_delegated_agents() {
    let runtime = create_runtime(Options::default());
    let parent = trace_seed_json('c', 'd', 1);
    let mut session = session_event(
        "session-child",
        json!({ "parentTraceContext": parent, "rootSessionId": "root-session" }),
    );
    session["agentName"] = json!("researcher");
    let trace = runtime.prepare_session_trace(session).await;
    assert_ne!(trace["traceId"], parent["traceId"]);
    assert_ne!(trace["spanId"], parent["spanId"]);
    assert_eq!(trace["traceFlags"], parent["traceFlags"]);
}

#[tokio::test]
async fn treats_the_seed_as_authoritative_when_late_policy_would_reject() {
    let runtime = create_runtime(Options {
        trace_policy: Policy::Custom(policy(TracePolicyDecision::Drop)),
        ..Default::default()
    });
    let seed = trace_seed_json('a', 'b', 1);
    let session = session_event("session-seed-authoritative", json!({ "traceSeed": seed }));
    let turn = turn_event("session-seed-authoritative", "turn-1");
    runtime.prepare_session_trace(session.clone()).await;
    runtime.prepare_turn_trace(turn.clone()).await;
    publish(&runtime.hooks, session).await;
    publish(&runtime.hooks, turn).await;
    complete_turn(&runtime.hooks, "session-seed-authoritative", "turn-1").await;
    let spans = runtime.spans();
    let invocation = by_name(&spans, "invoke_agent weather")[0];
    assert_eq!(
        invocation.span_context.trace_id().to_string(),
        seed["traceId"].as_str().unwrap()
    );
    assert_eq!(invocation.span_context.trace_flags().to_u8(), 1);
}

#[tokio::test]
async fn treats_an_unsampled_seed_as_authoritative_when_late_policy_would_accept() {
    let runtime = create_runtime(Options::default());
    let seed = trace_seed_json('e', 'f', 0);
    let session = session_event("session-seed-unsampled", json!({ "traceSeed": seed }));
    let turn = turn_event("session-seed-unsampled", "turn-1");
    runtime.prepare_session_trace(session.clone()).await;
    runtime.prepare_turn_trace(turn.clone()).await;
    publish(&runtime.hooks, session).await;
    publish(&runtime.hooks, turn).await;
    complete_turn(&runtime.hooks, "session-seed-unsampled", "turn-1").await;
    assert!(runtime.spans().is_empty());
}

#[tokio::test]
async fn does_not_emit_a_standalone_span_for_a_delivery_without_a_turn() {
    for outcome in ["cancelled", "failed"] {
        let runtime = create_runtime(Options::default());
        let delivery = json!({
            "channelKind": "channel:slack",
            "channelName": "slack",
            "deliveryId": format!("delivery-{outcome}"),
        });
        let key = format!("channel-delivery:session-1:delivery-{outcome}");
        adam_context::container::scoped(
            adam_context::container::share(adam_context::ContextContainer::new()),
            async {
                publish(
                    &runtime.hooks,
                    json!({
                        "agentName": "weather",
                        "delivery": delivery,
                        "idempotencyKey": key,
                        "rootSessionId": "session-1",
                        "sessionId": "session-1",
                        "type": "channel.delivery.started",
                    }),
                )
                .await;
                let mut terminal = json!({
                    "delivery": delivery,
                    "idempotencyKey": key,
                    "outcome": outcome,
                    "rootSessionId": "session-1",
                    "sessionId": "session-1",
                    "type": format!("channel.delivery.{outcome}"),
                });
                if outcome == "failed" {
                    terminal["error"] = json!({ "message": "failed", "name": "Error" });
                    terminal["errorCode"] = json!("CHANNEL_DELIVERY_FAILED");
                }
                publish(&runtime.hooks, terminal).await;
            },
        )
        .await;
        assert!(runtime.spans().is_empty(), "{outcome}");
    }
}

#[tokio::test]
async fn records_conversation_traces_by_default() {
    for audience in [ChannelAudience::Private, ChannelAudience::Unknown] {
        let runtime = create_runtime(Options {
            trace_policy: Policy::None,
            ..Default::default()
        });
        let name = audience_str(audience);
        emit_attempt(
            &runtime,
            &format!("session-{name}"),
            &format!("turn-{name}"),
            0,
            Attempt {
                channel_audience: Some(audience),
                ..Default::default()
            },
        )
        .await;
        let spans = runtime.spans();
        let invocation = by_name(&spans, "invoke_agent weather")[0];
        assert_eq!(attr(invocation, "vercel.session_id"), None);
    }
}

#[tokio::test]
async fn does_not_emit_a_trace_when_the_policy_overrides_the_default() {
    // eve's two rows (`false` and `{ emit: false }`) are both `TracePolicyDecision::Drop`.
    let runtime = create_runtime(Options {
        trace_policy: Policy::Custom(policy(TracePolicyDecision::Drop)),
        ..Default::default()
    });
    emit_attempt(
        &runtime,
        "session-rejected",
        "turn-rejected",
        0,
        Attempt::default(),
    )
    .await;
    assert!(runtime.spans().is_empty());
}

#[tokio::test]
async fn preserves_recording_eligibility_without_adopting_the_parents_trace() {
    let runtime = create_runtime(Options {
        trace_policy: Policy::None,
        ..Default::default()
    });
    emit_attempt(
        &runtime,
        "session-private",
        "turn-private",
        0,
        Attempt {
            channel_audience: Some(ChannelAudience::Private),
            parent_trace_context: Some(trace_seed_json('a', 'b', 1)),
            ..Default::default()
        },
    )
    .await;
    let spans = runtime.spans();
    assert!(!spans.is_empty());
    for span in &spans {
        assert_ne!(span.span_context.trace_id().to_string(), "b".repeat(32));
    }
}

#[tokio::test]
async fn allows_private_tracing_when_the_trace_policy_opts_in() {
    let runtime = create_runtime(Options {
        trace_policy: Policy::Custom(policy(TracePolicyDecision::AudienceAware)),
        ..Default::default()
    });
    emit_attempt(
        &runtime,
        "session-private",
        "turn-private",
        0,
        Attempt {
            channel_audience: Some(ChannelAudience::Private),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(by_name(&runtime.spans(), "invoke_agent weather").len(), 1);
}

#[tokio::test]
async fn writes_merged_runtime_context_onto_the_step_and_chat_spans() {
    let runtime = create_runtime(Options::default());
    emit_attempt(
        &runtime,
        "session-1",
        "turn-1",
        0,
        Attempt {
            runtime_context: Some(json!({
                "eve.session.id": "session-1",
                "posthog.distinct_id": "user-123",
                "nested": { "team": "platform" },
                "tags": ["a", "b"],
            })),
            ..Default::default()
        },
    )
    .await;
    let spans = runtime.spans();
    for span in [
        by_name(&spans, "agent.step")[0],
        by_name(&spans, "chat claude-test")[0],
    ] {
        for (key, value) in [
            ("ai.settings.context.eve.session.id", json!("session-1")),
            ("ai.settings.context.posthog.distinct_id", json!("user-123")),
            ("ai.settings.context.nested.team", json!("platform")),
            ("ai.settings.context.tags", json!(["a", "b"])),
        ] {
            assert_eq!(attr(span, key), Some(value), "{} {key}", span.name);
        }
    }
}

#[tokio::test]
async fn omits_context_attributes_when_no_runtime_context_is_merged() {
    let runtime = create_runtime(Options::default());
    emit_attempt(&runtime, "session-1", "turn-1", 0, Attempt::default()).await;
    let spans = runtime.spans();
    for span in [
        by_name(&spans, "agent.step")[0],
        by_name(&spans, "chat claude-test")[0],
    ] {
        assert!(
            !span
                .attributes
                .iter()
                .any(|kv| kv.key.as_str().starts_with("ai.settings.context.")),
            "{}",
            span.name
        );
    }
}

#[tokio::test]
async fn keeps_replayable_boundary_ids_stable_across_physical_redeliveries() {
    let first = create_runtime(Options::default());
    let redelivery = create_runtime(Options::default());
    for runtime in [&first, &redelivery] {
        emit_attempt(
            runtime,
            "session-1",
            "turn-1",
            0,
            Attempt {
                parent_trace_context: Some(
                    json!({ "spanId": "b".repeat(16), "traceFlags": 1, "traceId": "a".repeat(32) }),
                ),
                ..Default::default()
            },
        )
        .await;
    }
    let first_spans = first.spans();
    let redelivery_spans = redelivery.spans();
    for name in [
        "invoke_agent weather",
        "agent.step",
        "agent.action",
        "execute_tool weather",
    ] {
        let (a, b) = (
            by_name(&first_spans, name),
            by_name(&redelivery_spans, name),
        );
        assert!(!a.is_empty() && !b.is_empty(), "{name}: {a:?} {b:?}");
        assert_eq!(
            b[0].span_context.span_id(),
            a[0].span_context.span_id(),
            "{name}"
        );
        assert_eq!(
            b[0].span_context.trace_id(),
            a[0].span_context.trace_id(),
            "{name}"
        );
    }
    assert_ne!(
        by_name(&redelivery_spans, "chat claude-test")[0]
            .span_context
            .span_id(),
        by_name(&first_spans, "chat claude-test")[0]
            .span_context
            .span_id()
    );
}
