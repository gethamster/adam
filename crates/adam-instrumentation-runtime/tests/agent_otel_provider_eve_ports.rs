//! 1:1 ports of eve's `tracing/agent-otel-provider.test.ts`.
//!
//! Events are built from eve's wire JSON. eve's `emitAttempt` drives the AI SDK hook bridge,
//! which adam does not have; [`emit_attempt`] publishes the lifecycle events that bridge
//! publishes (`step.attempt.started`, `model.call.*`, `tool.call.*`) straight onto the bound hooks,
//! with the same payloads, so the provider under test sees the same sequence. eve serializes
//! spans through the OTLP JSON serializer and `parseLocalTraceSegment` before asserting; these
//! ports assert the same attributes on the exported `SpanData`.
//!
//! The `projectEvent` cases call the provider's projection hook
//! (`InstrumentationProviderDefinition::project_event`) directly, as eve's do. eve's
//! `context.with` spies become reads of the parent context `run_in_context` hands an operation.

#![allow(clippy::disallowed_methods)]

use std::collections::HashSet;
use std::sync::Arc;

use adam_context::container::{ContextContainer, SharedContext, scoped, share};
use adam_context::keys::{ACTIVE_CHANNEL_DELIVERIES_KEY, SESSION_TRACE_SEED_KEY};
use adam_context::serialize::{deserialize_context, serialize_context};
use adam_definitions::BoxFuture;
use adam_instrumentation::dispatch::{
    CreateInstrumentationHooksOptions, InstrumentationHooks, create_instrumentation_hooks,
};
use adam_instrumentation::lifecycle::{
    InstrumentationEvent, InstrumentationSessionStartedEvent, InstrumentationTurnStartedEvent,
};
use adam_instrumentation::state::{
    InstrumentationActionCorrelation, remember_instrumentation_action_scope,
    remember_instrumentation_background_task, take_instrumentation_action_scope_for_task,
};
use adam_instrumentation::trace_policy::{
    TraceCaptureContext, TraceCapturePolicy, TracePolicyDecision,
};
use adam_instrumentation_runtime::{
    AgentOtelInstrumentation, AgentOtelInstrumentationInput, ContextAgentTraceStateStore,
    InstrumentationOperation, create_agent_otel_instrumentation,
};
use adam_protocol::conversation::{
    ConversationChannel, ConversationEnvironment, InstrumentationChannelKind,
};
use adam_protocol::instrumentation::InstrumentationDecision;
use adam_protocol::{ChannelAudience, RunMode};
use adam_tracing::agent_otel_content::CONTENT_ATTRIBUTE_LIMIT;
use adam_tracing::agent_span_contract::{AgentSamplingOperation, SamplesTraceFn};
use adam_tracing::agent_span_id_generator::AgentSpanIdGenerator;
use adam_tracing::agent_trace_state::{
    AgentActionTraceState, AgentInvocationTraceState, AgentSessionTraceState, AgentTraceStateStore,
    AgentTurnTraceState, InMemoryAgentTraceStateStore,
};
use adam_tracing::channel_audience_context::channel_audience_from_context;
use adam_tracing::content_span_processor::content_filtering_processor;
use adam_tracing::span_export_policy::{SpanExportDecision, SpanExportPolicy};
use opentelemetry::trace::{SpanId, Status, TraceContextExt, TraceId, TracerProvider as _};
use opentelemetry_sdk::trace::{
    IdGenerator, InMemorySpanExporter, SdkTracerProvider, SimpleSpanProcessor, SpanData,
    SpanProcessor,
};
use parking_lot::Mutex;
use serde_json::{Value, json};

#[path = "agent_otel_provider_eve_ports/reentry_capture.rs"]
mod reentry_capture;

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
            .for_trace(trace_context(audience), Default::default())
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
    sampler: Option<RecordingSampler>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            state_store: Arc::new(InMemoryAgentTraceStateStore::new()),
            trace_policy: Policy::RecordAll,
            extra: Vec::new(),
            samples_trace: None,
            sampler: None,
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
    if let Some(sampler) = options.sampler {
        builder = builder.with_sampler(sampler);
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
        .for_trace(trace_context(ChannelAudience::Public), Default::default())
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
    action_usage: Option<Value>,
    tool_error: bool,
    attempt_error: bool,
    skip_model_terminal: bool,
    skip_tool_terminal: bool,
    turn_already_started: bool,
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
    if !input.turn_already_started {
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
    }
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
    if !input.skip_model_terminal {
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
    }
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
    if input.skip_tool_terminal {
    } else if input.tool_error {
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
                "usage": input.action_usage,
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

fn error_json(name: &str, message: &str) -> Value {
    json!({ "message": message, "name": name })
}

fn status_error(span: &SpanData) -> Option<String> {
    match &span.status {
        Status::Error { description } => Some(description.to_string()),
        _ => None,
    }
}

#[tokio::test]
async fn records_a_failed_attempt_on_model_tool_and_action_spans_still_open() {
    let runtime = create_runtime(Options::default());
    emit_attempt(
        &runtime,
        "session-1",
        "turn-1",
        0,
        Attempt {
            attempt_error: true,
            skip_model_terminal: true,
            skip_tool_terminal: true,
            ..Default::default()
        },
    )
    .await;
    let spans = runtime.spans();
    for name in ["chat claude-test", "agent.action", "execute_tool weather"] {
        let span = by_name(&spans, name)[0];
        assert_eq!(
            status_error(span).as_deref(),
            Some("attempt failed"),
            "{name}"
        );
        assert_eq!(attr(span, "error.type"), Some(json!("Error")), "{name}");
        assert!(
            span.events.iter().any(|event| event.name == "exception"
                && event
                    .attributes
                    .iter()
                    .any(|kv| kv.key.as_str() == "exception.message"
                        && kv.value.as_str() == "attempt failed")),
            "{name}: {:?}",
            span.events
        );
    }
}

#[tokio::test]
async fn labels_a_subagent_action_by_its_kind_not_as_a_plain_tool() {
    let runtime = create_runtime(Options::default());
    emit_attempt(
        &runtime,
        "session-1",
        "turn-1",
        0,
        Attempt {
            action_kind: Some("subagent-call"),
            action_usage: Some(json!({
                "inputTokenDetails": { "cacheReadTokens": 3, "cacheWriteTokens": 4 },
                "inputTokens": 10,
                "outputTokens": 5,
            })),
            ..Default::default()
        },
    )
    .await;
    let spans = runtime.spans();
    let action = by_name(&spans, "agent.action")[0];
    for (key, value) in [
        ("agent.action.kind", json!("subagent-call")),
        ("agent.action.name", json!("weather")),
        ("agent.action.outcome", json!("completed")),
        ("agent.usage.cache_read_tokens", json!(3)),
        ("agent.usage.cache_write_tokens", json!(4)),
        ("agent.usage.input_tokens", json!(10)),
        ("agent.usage.output_tokens", json!(5)),
    ] {
        assert_eq!(attr(action, key), Some(value), "{key}");
    }
    assert!(
        !action
            .attributes
            .iter()
            .any(|kv| kv.key.as_str().starts_with("gen_ai.usage."))
    );
    for absent in [
        "gen_ai.tool.call.arguments",
        "gen_ai.tool.call.result",
        "gen_ai.operation.name",
    ] {
        assert_eq!(attr(action, absent), None, "{absent}");
    }
    assert_eq!(by_name(&spans, "invoke_agent weather").len(), 1);
    assert_eq!(by_name(&spans, "execute_tool weather").len(), 1);
}

#[tokio::test]
async fn captures_model_and_tool_inputs_outputs_on_the_operation_spans() {
    let runtime = create_runtime(Options::default());
    emit_attempt(&runtime, "session-1", "turn-1", 0, Attempt::default()).await;
    let spans = runtime.spans();
    let model = by_name(&spans, "chat claude-test")[0];
    let tool = by_name(&spans, "execute_tool weather")[0];
    for (key, value) in [
        (
            "ai.prompt.system",
            json!("You are a weather assistant (system prompt)."),
        ),
        ("ai.response.finish_reason", json!("tool-calls")),
        ("ai.response.reasoning", json!("thinking about weather")),
        ("ai.response.text", json!("Checking the weather.")),
        ("gen_ai.agent.name", json!("weather")),
        (
            "gen_ai.input.messages",
            json!(r#"[{"parts":[{"content":"real user text","type":"text"}],"role":"user"}]"#),
        ),
        ("gen_ai.operation.name", json!("chat")),
        ("gen_ai.response.finish_reasons", json!(["tool-calls"])),
        (
            "gen_ai.system_instructions",
            json!(r#"[{"content":"You are a weather assistant (system prompt).","type":"text"}]"#),
        ),
        (
            "ai.response.tool_calls",
            json!(
                r#"[{"callId":"search-1","input":{"query":"weather today"},"toolName":"web_search"}]"#
            ),
        ),
        (
            "ai.response.tool_results",
            json!(
                r#"[{"callId":"search-1","input":{"query":"weather today"},"output":{"results":["sunny"]},"toolName":"web_search"}]"#
            ),
        ),
    ] {
        assert_eq!(attr(model, key), Some(value), "{key}");
    }
    assert!(
        attr(model, "gen_ai.output.messages")
            .and_then(|value| value.as_str().map(str::to_owned))
            .is_some_and(|value| value.contains(r#""finish_reason":"tool_call""#))
    );
    assert_eq!(attr(model, "agent.input.messages.delta"), None);
    assert_eq!(
        attr(tool, "gen_ai.tool.call.arguments"),
        Some(json!(r#"{"secret":"value"}"#))
    );
    assert_eq!(
        attr(tool, "gen_ai.tool.call.result"),
        Some(json!(r#"{"temperature":72}"#))
    );
    let action = by_name(&spans, "agent.action")[0];
    assert!(
        attr(action, "gen_ai.tool.call.arguments")
            .unwrap()
            .to_string()
            .contains("secret")
    );
    assert!(
        attr(action, "gen_ai.tool.call.result")
            .unwrap()
            .to_string()
            .contains("temperature")
    );
}

#[tokio::test]
async fn applies_trace_content_policy_only_to_otel_spans() {
    let runtime = create_runtime(Options {
        trace_policy: Policy::Custom(policy(TracePolicyDecision::Emit {
            record_inputs: false,
            record_outputs: false,
        })),
        ..Default::default()
    });
    emit_attempt(
        &runtime,
        "session-redacted",
        "turn-redacted",
        0,
        Attempt::default(),
    )
    .await;
    let spans = runtime.spans();
    let model = by_name(&spans, "chat claude-test")[0];
    let tool = by_name(&spans, "execute_tool weather")[0];
    assert_eq!(attr(model, "gen_ai.input.messages"), None);
    assert_eq!(attr(model, "gen_ai.output.messages"), None);
    assert_eq!(attr(tool, "gen_ai.tool.call.arguments"), None);
    assert_eq!(attr(tool, "gen_ai.tool.call.result"), None);
}

#[tokio::test]
async fn caps_full_model_input_while_keeping_valid_message_json() {
    let runtime = create_runtime(Options::default());
    let messages: Vec<Value> = (0..200)
        .map(|index| {
            json!({
                "content": format!("message {index} {}", "x".repeat(200)),
                "role": if index % 2 == 0 { "user" } else { "assistant" },
            })
        })
        .collect();
    let scope = json!({
        "attemptId": "session-1:turn-1:0:0",
        "attemptIndex": 0,
        "functionId": "weather",
        "sessionId": "session-1",
        "stepIndex": 0,
        "turnId": "turn-1",
    });
    publish_turn_started(
        &runtime.hooks,
        "session-1",
        "turn-1",
        0,
        TurnStart::default(),
    )
    .await;
    publish(
        &runtime.hooks,
        json!({
            "idempotencyKey": "attempt:session-1:turn-1:0:0",
            "operation": { "modelId": "claude-test", "operationId": "ai.streamText", "provider": "anthropic" },
            "scope": scope,
            "type": "step.attempt.started",
        }),
    )
    .await;
    publish(
        &runtime.hooks,
        json!({
            "idempotencyKey": "model:session-1:turn-1:0:0:0",
            "input": { "messages": messages },
            "model": { "modelId": "claude-test", "provider": "anthropic" },
            "scope": scope,
            "type": "model.call.started",
        }),
    )
    .await;
    publish(
        &runtime.hooks,
        json!({
            "content": [],
            "finishReason": "stop",
            "idempotencyKey": "model:session-1:turn-1:0:0:0",
            "responseId": "response-1",
            "scope": scope,
            "type": "model.call.completed",
            "usage": { "inputTokens": 10, "outputTokens": 5 },
        }),
    )
    .await;
    let spans = runtime.spans();
    let model = by_name(&spans, "chat claude-test")[0];
    let raw = attr(model, "gen_ai.input.messages").expect("input messages");
    let raw = raw.as_str().expect("a string");
    assert!(raw.len() <= 32 * 1024, "{}", raw.len());
    let parsed: Vec<Value> = serde_json::from_str(raw).expect("valid JSON");
    assert!(parsed.len() > 1);
    let text = serde_json::to_string(&parsed).unwrap();
    assert!(text.contains("message 199"));
    assert!(!text.contains("message 0 "));
    assert_eq!(attr(model, "agent.input.messages.delta"), None);
}

#[tokio::test]
async fn captures_no_content_by_default() {
    let exporter = InMemorySpanExporter::default();
    let id_generator = Arc::new(AgentSpanIdGenerator::new());
    let provider = SdkTracerProvider::builder()
        .with_id_generator(SharedIds(id_generator.clone()))
        .with_span_processor(SimpleSpanProcessor::new(exporter.clone()))
        .build();
    // eve's `createAgentOtelInstrumentation` defaults: no recorded inputs or outputs, no policy.
    let otel = create_agent_otel_instrumentation(AgentOtelInstrumentationInput {
        environment: ConversationEnvironment::Production,
        record_inputs: false,
        record_outputs: false,
        framework_version: "test".into(),
        id_generator,
        samples_trace: None,
        state_store: Arc::new(InMemoryAgentTraceStateStore::new()),
        tracer: provider.tracer("eve.agent"),
        trace_policy: None,
    });
    let root = create_instrumentation_hooks(
        vec![otel.hook.clone()].into(),
        CreateInstrumentationHooksOptions::default(),
    );
    let hooks = root
        .for_trace(trace_context(ChannelAudience::Public), Default::default())
        .expect("bind");
    let runtime = TestRuntime {
        exporter: exporter.clone(),
        root,
        hooks,
        provider,
        otel,
    };
    emit_attempt(&runtime, "session-1", "turn-1", 0, Attempt::default()).await;
    let attributes = format!(
        "{:?}",
        runtime
            .spans()
            .iter()
            .map(|span| &span.attributes)
            .collect::<Vec<_>>()
    );
    for secret in [
        "secret",
        "temperature",
        "private",
        "real user text",
        "system prompt",
    ] {
        assert!(!attributes.contains(secret), "{secret}");
    }
}

#[tokio::test]
async fn writes_gateway_cost_attributes_on_the_step_span_when_the_gateway_reports_them() {
    let runtime = create_runtime(Options::default());
    emit_attempt(
        &runtime,
        "session-1",
        "turn-1",
        0,
        Attempt {
            provider_metadata: Some(json!({
                "gateway": {
                    "cost": "0.000082",
                    "gatewayCost": "0.000182",
                    "generationId": "gen_01KYR80F7ZV4RM3PJ635KMXB5V",
                    "inputInferenceCost": "0.000042",
                    "outputInferenceCost": "0.00004",
                },
            })),
            ..Default::default()
        },
    )
    .await;
    let spans = runtime.spans();
    let step = by_name(&spans, "agent.step")[0];
    for (key, value) in [
        (
            "gen_ai.generation.id",
            json!("gen_01KYR80F7ZV4RM3PJ635KMXB5V"),
        ),
        ("gen_ai.usage.cost", json!(0.000082)),
        ("gen_ai.usage.gateway_cost", json!(0.000182)),
        ("gen_ai.usage.input_cost", json!(0.000042)),
        ("gen_ai.usage.output_cost", json!(0.00004)),
    ] {
        assert_eq!(attr(step, key), Some(value), "{key}");
    }
}

#[tokio::test]
async fn emits_no_cost_attributes_when_the_provider_is_not_the_gateway() {
    let runtime = create_runtime(Options::default());
    emit_attempt(
        &runtime,
        "session-1",
        "turn-1",
        0,
        Attempt {
            provider_metadata: Some(json!({ "anthropic": { "cacheCreationInputTokens": 0 } })),
            ..Default::default()
        },
    )
    .await;
    let spans = runtime.spans();
    let step = by_name(&spans, "agent.step")[0];
    for kv in &step.attributes {
        assert!(!kv.key.as_str().contains("cost"), "{}", kv.key);
    }
}

#[tokio::test]
async fn opens_a_fresh_trace_for_each_resumed_turn() {
    let store: Arc<dyn AgentTraceStateStore> = Arc::new(InMemoryAgentTraceStateStore::new());
    let first = create_runtime(Options {
        state_store: store.clone(),
        ..Default::default()
    });
    emit_attempt(&first, "session-1", "turn-1", 0, Attempt::default()).await;
    // A new provider instance models resumption in another Workflow worker.
    let second = create_runtime(Options {
        state_store: store,
        ..Default::default()
    });
    emit_attempt(&second, "session-1", "turn-2", 1, Attempt::default()).await;
    let (first_spans, second_spans) = (first.spans(), second.spans());
    let turns: Vec<&SpanData> = by_name(&first_spans, "invoke_agent weather")
        .into_iter()
        .chain(by_name(&second_spans, "invoke_agent weather"))
        .collect();
    assert_eq!(turns.len(), 2);
    assert_ne!(
        turns[0].span_context.trace_id(),
        turns[1].span_context.trace_id()
    );
    for turn in &turns {
        assert!(!has_parent(turn));
        assert_eq!(
            attr(turn, "gen_ai.conversation.id"),
            Some(json!("session-1"))
        );
    }
    let first_model = by_name(&first_spans, "chat claude-test")[0];
    let second_model = by_name(&second_spans, "chat claude-test")[0];
    let system = json!("You are a weather assistant (system prompt).");
    assert_eq!(attr(first_model, "ai.prompt.system"), Some(system.clone()));
    assert_eq!(attr(second_model, "ai.prompt.system"), Some(system));
    assert_eq!(
        attr(second_model, "gen_ai.system_instructions"),
        Some(json!(
            r#"[{"content":"You are a weather assistant (system prompt).","type":"text"}]"#
        ))
    );
    assert_eq!(attr(second_model, "agent.input.messages.delta"), None);
    assert_eq!(
        attr(second_model, "gen_ai.input.messages"),
        Some(json!(
            r#"[{"parts":[{"content":"real user text","type":"text"}],"role":"user"}]"#
        ))
    );
    assert!(by_name(&first_spans, "agent.session").is_empty());
    assert!(by_name(&second_spans, "agent.session").is_empty());
}

#[tokio::test]
async fn restores_durable_turn_context_when_a_replacement_worker_runs_the_attempt() {
    let store: Arc<dyn AgentTraceStateStore> = Arc::new(InMemoryAgentTraceStateStore::new());
    let first = create_runtime(Options {
        state_store: store.clone(),
        ..Default::default()
    });
    publish_turn_started(&first.hooks, "session-1", "turn-1", 0, TurnStart::default()).await;
    let replacement = create_runtime(Options {
        state_store: store,
        ..Default::default()
    });
    emit_attempt(
        &replacement,
        "session-1",
        "turn-1",
        0,
        Attempt {
            turn_already_started: true,
            ..Default::default()
        },
    )
    .await;
    assert!(by_name(&first.spans(), "invoke_agent weather").is_empty());
    let spans = replacement.spans();
    let turn = by_name(&spans, "invoke_agent weather")[0];
    let step = by_name(&spans, "agent.step")[0];
    let action = by_name(&spans, "agent.action")[0];
    assert_eq!(step.parent_span_id, turn.span_context.span_id());
    assert_eq!(action.parent_span_id, step.span_context.span_id());
    assert_eq!(step.span_context.trace_id(), turn.span_context.trace_id());
}

#[tokio::test]
async fn reuses_activation_identity_before_turn_checkpoints() {
    for sequence in [0, 1] {
        let first = create_runtime(Options::default());
        let replay = create_runtime(Options::default());
        emit_attempt(&first, "session-1", "turn-1", sequence, Attempt::default()).await;
        emit_attempt(&replay, "session-1", "turn-1", sequence, Attempt::default()).await;
        let (first_spans, replay_spans) = (first.spans(), replay.spans());
        let first_turn = by_name(&first_spans, "invoke_agent weather")[0];
        let replay_turn = by_name(&replay_spans, "invoke_agent weather")[0];
        assert_eq!(
            replay_turn.span_context, first_turn.span_context,
            "turn {sequence}"
        );
        assert_eq!(attr(replay_turn, "vercel.session_id"), None);
        assert_eq!(attr(first_turn, "vercel.session_id"), None);
    }
}

#[tokio::test]
async fn bounds_a_long_session_to_one_trace_per_turn() {
    let runtime = create_runtime(Options::default());
    let turn_count = 201;
    for sequence in 0..turn_count {
        let turn_id = format!("turn-{sequence}");
        publish_turn_started(
            &runtime.hooks,
            "session-1",
            &turn_id,
            sequence,
            TurnStart::default(),
        )
        .await;
        complete_turn(&runtime.hooks, "session-1", &turn_id).await;
    }
    let spans = runtime.spans();
    let turns = by_name(&spans, "invoke_agent weather");
    assert!(by_name(&spans, "agent.session").is_empty());
    assert_eq!(turns.len(), turn_count as usize);
    let traces: HashSet<TraceId> = turns
        .iter()
        .map(|turn| turn.span_context.trace_id())
        .collect();
    assert_eq!(traces.len(), turn_count as usize);
    for turn in turns {
        assert!(!has_parent(turn));
        assert_eq!(attr(turn, "vercel.session_id"), None);
    }
}

fn links_of(span: &SpanData) -> Vec<(Value, Vec<(String, String)>)> {
    span.links
        .iter()
        .map(|link| {
            (
                json!({
                    "isRemote": link.span_context.is_remote(),
                    "spanId": link.span_context.span_id().to_string(),
                    "traceFlags": link.span_context.trace_flags().to_u8(),
                    "traceId": link.span_context.trace_id().to_string(),
                }),
                link.attributes
                    .iter()
                    .map(|kv| (kv.key.to_string(), kv.value.to_string()))
                    .collect(),
            )
        })
        .collect()
}

fn dispatch_link(context: &Value, is_remote: bool) -> Vec<(Value, Vec<(String, String)>)> {
    let mut context = context.clone();
    context["isRemote"] = json!(is_remote);
    vec![(
        context,
        vec![("eve.link.type".into(), "agent.dispatch".into())],
    )]
}

#[tokio::test]
async fn records_a_subagent_child_in_a_separate_trace_linked_to_its_caller() {
    let runtime = create_runtime(Options::default());
    let caller = trace_seed_json('2', '1', 1);
    publish_turn_started(
        &runtime.hooks,
        "child-1",
        "child-turn-1",
        0,
        TurnStart {
            parent_lineage: Some(json!({
                "callId": "call-1",
                "sessionId": "session-1",
                "subagentName": "researcher",
                "turnId": "turn-1",
            })),
            parent_trace_context: Some(caller.clone()),
            root_session_id: Some("session-1"),
            ..Default::default()
        },
    )
    .await;
    complete_turn(&runtime.hooks, "child-1", "child-turn-1").await;
    let spans = runtime.spans();
    let child = by_name(&spans, "invoke_agent weather")
        .into_iter()
        .find(|span| attr(span, "agent.subagent.name") == Some(json!("researcher")))
        .expect("child turn");
    assert_ne!(
        child.span_context.trace_id().to_string(),
        caller["traceId"].as_str().unwrap()
    );
    assert!(!has_parent(child));
    assert_eq!(links_of(child), dispatch_link(&caller, false));
    for (key, value) in [
        ("agent.parent_call.id", json!("call-1")),
        ("agent.parent_run.id", json!("session-1")),
        ("agent.run.id", json!("child-1")),
        ("gen_ai.conversation.id", json!("session-1")),
    ] {
        assert_eq!(attr(child, key), Some(value), "{key}");
    }
    for absent in ["agent.root_run.id", "agent.session.id", "vercel.session_id"] {
        assert_eq!(attr(child, absent), None, "{absent}");
    }
    assert!(by_name(&spans, "agent.session").is_empty());
}

#[tokio::test]
async fn links_a_remote_action_to_a_separately_rooted_remote_child_turn() {
    let runtime = create_runtime(Options::default());
    let parent = json!({ "isRemote": true, "spanId": "2".repeat(16), "traceFlags": 1, "traceId": "1".repeat(32) });
    publish_turn_started(
        &runtime.hooks,
        "remote-child",
        "child-turn-1",
        0,
        TurnStart {
            parent_trace_context: Some(parent.clone()),
            root_session_id: Some("parent-session"),
            ..Default::default()
        },
    )
    .await;
    complete_turn(&runtime.hooks, "remote-child", "child-turn-1").await;
    let spans = runtime.spans();
    let child = by_name(&spans, "invoke_agent weather")[0];
    assert_ne!(child.span_context.trace_id().to_string(), "1".repeat(32));
    assert!(!has_parent(child));
    assert_eq!(links_of(child), dispatch_link(&parent, true));
}

#[tokio::test]
async fn opens_its_own_root_when_a_child_session_is_handed_no_parent_trace() {
    let runtime = create_runtime(Options::default());
    publish_turn_started(
        &runtime.hooks,
        "child-1",
        "child-turn-1",
        0,
        TurnStart {
            root_session_id: Some("session-1"),
            ..Default::default()
        },
    )
    .await;
    complete_turn(&runtime.hooks, "child-1", "child-turn-1").await;
    let spans = runtime.spans();
    let turn = by_name(&spans, "invoke_agent weather")[0];
    assert!(by_name(&spans, "agent.session").is_empty());
    assert_eq!(attr(turn, "agent.run.id"), Some(json!("child-1")));
    assert_eq!(
        attr(turn, "gen_ai.conversation.id"),
        Some(json!("session-1"))
    );
    assert_eq!(attr(turn, "agent.session.id"), None);
    assert_eq!(attr(turn, "vercel.session_id"), None);
    assert!(!has_parent(turn));
}

#[tokio::test]
async fn links_only_the_first_subagent_turn_to_the_original_caller() {
    let runtime = create_runtime(Options::default());
    let caller = trace_seed_json('2', '1', 1);
    for sequence in 0..201u64 {
        let turn_id = format!("child-turn-{sequence}");
        publish_turn_started(
            &runtime.hooks,
            "child-1",
            &turn_id,
            sequence,
            TurnStart {
                parent_trace_context: Some(caller.clone()),
                root_session_id: Some("session-1"),
                ..Default::default()
            },
        )
        .await;
        complete_turn(&runtime.hooks, "child-1", &turn_id).await;
    }
    let spans = runtime.spans();
    let turns = by_name(&spans, "invoke_agent weather");
    assert!(by_name(&spans, "agent.session").is_empty());
    assert_eq!(turns.len(), 201);
    let caller_trace = caller["traceId"].as_str().unwrap();
    assert_ne!(turns[0].span_context.trace_id().to_string(), caller_trace);
    assert!(!has_parent(turns[0]));
    assert_eq!(links_of(turns[0]), dispatch_link(&caller, false));
    let traces: HashSet<TraceId> = turns
        .iter()
        .map(|turn| turn.span_context.trace_id())
        .collect();
    assert_eq!(traces.len(), 201);
    for turn in &turns[1..] {
        assert_ne!(turn.span_context.trace_id().to_string(), caller_trace);
        assert!(!has_parent(turn));
        assert!(turn.links.is_empty());
    }
    for turn in &turns {
        assert_eq!(
            attr(turn, "gen_ai.conversation.id"),
            Some(json!("session-1"))
        );
        assert_eq!(attr(turn, "vercel.session_id"), None);
    }
}

#[tokio::test]
async fn marks_a_failed_action_without_failing_its_turn() {
    let runtime = create_runtime(Options::default());
    emit_attempt(
        &runtime,
        "session-1",
        "turn-1",
        0,
        Attempt {
            tool_error: true,
            ..Default::default()
        },
    )
    .await;
    let spans = runtime.spans();
    let action = by_name(&spans, "agent.action")[0];
    assert!(status_error(action).is_some());
    for (key, value) in [
        ("agent.action.error.code", json!("TOOL_CALL_FAILED")),
        ("agent.action.outcome", json!("failed")),
        ("error.type", json!("TOOL_CALL_FAILED")),
    ] {
        assert_eq!(attr(action, key), Some(value), "{key}");
    }
    assert_eq!(
        by_name(&spans, "invoke_agent weather")[0].status,
        Status::Unset
    );
}

#[tokio::test]
async fn records_error_type_on_a_failed_agent_invocation() {
    let runtime = create_runtime(Options::default());
    let error = error_json("TypeError", "turn failed");
    publish_turn_started(
        &runtime.hooks,
        "session-1",
        "turn-1",
        0,
        TurnStart::default(),
    )
    .await;
    publish(
        &runtime.hooks,
        json!({ "error": error, "idempotencyKey": turn_key("session-1", "turn-1"), "sessionId": "session-1", "turnId": "turn-1", "type": "turn.failed" }),
    )
    .await;
    publish(
        &runtime.hooks,
        json!({ "error": error, "idempotencyKey": session_key("session-1"), "sessionId": "session-1", "turnId": "turn-1", "type": "session.failed" }),
    )
    .await;
    let spans = runtime.spans();
    let turn = by_name(&spans, "invoke_agent weather")[0];
    assert_eq!(status_error(turn).as_deref(), Some("turn failed"));
    assert_eq!(attr(turn, "error.type"), Some(json!("TypeError")));
}

#[tokio::test]
async fn marks_an_active_invocation_failed_from_the_terminal_session_event() {
    let runtime = create_runtime(Options::default());
    publish_turn_started(
        &runtime.hooks,
        "session-1",
        "turn-1",
        0,
        TurnStart::default(),
    )
    .await;
    publish(
        &runtime.hooks,
        json!({
            "error": error_json("TypeError", "workflow failed"),
            "idempotencyKey": session_key("session-1"),
            "sessionId": "session-1",
            "turnId": "turn-1",
            "type": "session.failed",
        }),
    )
    .await;
    let spans = runtime.spans();
    let turn = by_name(&spans, "invoke_agent weather")[0];
    assert_eq!(status_error(turn).as_deref(), Some("workflow failed"));
    assert_eq!(attr(turn, "error.type"), Some(json!("TypeError")));
    assert!(turn.events.iter().any(|event| event.name == "turn.failed"));
}

// --- AgentSpanIdGenerator.withTraceId -------------------------------------------------------

#[test]
fn primes_the_next_generate_trace_id_call() {
    let generator = AgentSpanIdGenerator::new();
    let primed = "e".repeat(32);
    let result = generator.with_trace_id(primed.clone(), || generator.generate_trace_id());
    assert_eq!(result, primed);
    assert_ne!(generator.generate_trace_id(), primed);
}

#[test]
fn nests_inside_with_span_id_to_prime_both_ids() {
    let generator = AgentSpanIdGenerator::new();
    let (trace_id, span_id) = generator.with_span_id("a".repeat(16), || {
        generator.with_trace_id("f".repeat(32), || {
            (generator.generate_trace_id(), generator.generate_span_id())
        })
    });
    assert_eq!(trace_id, "f".repeat(32));
    assert_eq!(span_id, "a".repeat(16));
}

// --- projectEvent -----------------------------------------------------------------------------

impl TestRuntime {
    /// `agentOtel.hook.projectEvent`.
    async fn project_event(&self, event: Value) -> Value {
        let event: InstrumentationEvent = serde_json::from_value(event).expect("eve event");
        let project = self
            .otel
            .hook
            .project_event
            .clone()
            .expect("eve.otel projects events");
        serde_json::to_value(project(event).await).expect("event serializes")
    }

    /// `runtime.runInContext(operation, execute)`: the parent context the provider hands the
    /// operation, if any (eve spies on `context.with` being called once).
    async fn operation_context(
        &self,
        operation: InstrumentationOperation,
    ) -> Option<opentelemetry::Context> {
        self.otel.run_in_context.operation_context(&operation).await
    }
}

/// `spanContext(traceId, spanId)`.
fn span_context_parts(
    trace: char,
    span: char,
    trace_flags: u32,
) -> opentelemetry::trace::SpanContext {
    adam_instrumentation_runtime::span_context_from_parts(
        &trace.to_string().repeat(32),
        &span.to_string().repeat(16),
        trace_flags,
    )
}

fn stored_session(
    session_id: &str,
    audience: ChannelAudience,
    trace_flags: u32,
    decision: Option<InstrumentationDecision>,
) -> AgentSessionTraceState {
    AgentSessionTraceState {
        channel_audience: Some(audience),
        agent_name: None,
        channel_kind: None,
        channel_type: None,
        context: span_context_parts('1', '2', trace_flags),
        decision,
        parent_lineage: None,
        root_session_id: session_id.into(),
        schedule_id: None,
        title: None,
    }
}

fn record_decision(record_inputs: bool, record_outputs: bool) -> InstrumentationDecision {
    InstrumentationDecision::Record {
        record_inputs,
        record_outputs,
    }
}

/// `modelStartedEvent(sessionId)`.
fn model_started_event(session_id: &str) -> Value {
    json!({
        "idempotencyKey": format!("model:{session_id}:turn-1:0:0:0"),
        "input": { "instructions": "private prompt", "messages": [] },
        "model": { "modelId": "test-model", "provider": "test-provider" },
        "scope": {
            "attemptId": format!("{session_id}:turn-1:0:0"),
            "attemptIndex": 0,
            "channelAudience": "public",
            "sessionId": session_id,
            "stepIndex": 0,
            "turnId": "turn-1",
        },
        "type": "model.call.started",
    })
}

fn seed_context(seed: Value) -> SharedContext {
    let mut ctx = ContextContainer::new();
    ctx.set(
        &SESSION_TRACE_SEED_KEY,
        serde_json::from_value(seed).expect("session trace seed"),
    );
    share(ctx)
}

fn content_absent(event: &Value) -> bool {
    event.get("input").is_none_or(Value::is_null)
}

async fn runtime_with_session(state: AgentSessionTraceState, session_id: &str) -> TestRuntime {
    let store: Arc<dyn AgentTraceStateStore> = Arc::new(InMemoryAgentTraceStateStore::new());
    store.set_session(session_id, state).await;
    create_runtime(Options {
        state_store: store,
        trace_policy: Policy::None,
        ..Default::default()
    })
}

#[tokio::test]
async fn uses_the_stored_session_decision_when_no_event_or_context_seed_exists() {
    let runtime = runtime_with_session(
        stored_session(
            "session-policy",
            ChannelAudience::Public,
            1,
            Some(record_decision(false, true)),
        ),
        "session-policy",
    )
    .await;
    let projected = runtime
        .project_event(model_started_event("session-policy"))
        .await;
    assert!(content_absent(&projected), "{projected}");
}

#[tokio::test]
async fn preserves_a_private_decision_already_intersected_with_a_forwarded_ceiling() {
    let runtime = runtime_with_session(
        stored_session(
            "session-forwarded-private",
            ChannelAudience::Private,
            1,
            Some(record_decision(true, false)),
        ),
        "session-forwarded-private",
    )
    .await;
    let ctx = seed_context(json!({
        "spanId": "2".repeat(16),
        "traceFlags": 1,
        "traceId": "1".repeat(32),
        "decision": { "action": "record", "recordInputs": true, "recordOutputs": false },
        "forwardedTracePolicy": {
            "ceiling": { "recordInputs": true, "recordOutputs": false },
            "originAudience": "private",
        },
    }));
    let projected = scoped(
        ctx,
        runtime.project_event(model_started_event("session-forwarded-private")),
    )
    .await;
    assert_eq!(projected["input"]["instructions"], json!("private prompt"));
}

#[tokio::test]
async fn applies_a_fail_closed_forwarded_ceiling_to_event_carried_trace_seeds() {
    let runtime = create_runtime(Options {
        trace_policy: Policy::None,
        ..Default::default()
    });
    let trace_seed = json!({
        "spanId": "2".repeat(16),
        "traceFlags": 1,
        "traceId": "1".repeat(32),
        "decision": { "action": "record", "recordInputs": true, "recordOutputs": true },
        "forwardedTracePolicy": { "originAudience": "public" },
    });
    let ctx = seed_context(trace_seed.clone());
    let event = json!({
        "delivery": {
            "channelAudience": "public",
            "channelKind": "channel:slack",
            "channelName": "slack",
            "deliveryId": "delivery-malformed-seed",
        },
        "idempotencyKey": "channel-delivery:session-1:delivery-malformed-seed",
        "input": { "message": "private" },
        "rootSessionId": "session-1",
        "sessionId": "session-1",
        "traceSeed": trace_seed,
        "type": "channel.delivery.started",
    });
    let projected = scoped(ctx, runtime.project_event(event)).await;
    assert!(content_absent(&projected), "{projected}");
}

#[tokio::test]
async fn caps_forwarded_content_for_an_explicitly_private_delivery() {
    let runtime = create_runtime(Options {
        trace_policy: Policy::None,
        ..Default::default()
    });
    let trace_seed = json!({
        "spanId": "2".repeat(16),
        "traceFlags": 1,
        "traceId": "1".repeat(32),
        "decision": { "action": "record", "recordInputs": true, "recordOutputs": true },
        "forwardedTracePolicy": {
            "ceiling": { "recordInputs": true, "recordOutputs": true },
            "originAudience": "public",
        },
    });
    let ctx = seed_context(trace_seed.clone());
    let event = json!({
        "delivery": {
            "channelAudience": "private",
            "channelKind": "channel:slack",
            "channelName": "slack",
            "deliveryId": "delivery-private",
        },
        "idempotencyKey": "channel-delivery:session-1:delivery-private",
        "input": { "message": "private" },
        "rootSessionId": "session-1",
        "sessionId": "session-1",
        "traceSeed": trace_seed,
        "type": "channel.delivery.started",
    });
    let projected = scoped(ctx, runtime.project_event(event)).await;
    assert!(content_absent(&projected), "{projected}");
}

#[tokio::test]
async fn normalizes_an_event_carried_drop_before_preparing_its_activation_trace() {
    let runtime = create_runtime(Options {
        trace_policy: Policy::None,
        ..Default::default()
    });
    let trace_seed = json!({
        "spanId": "2".repeat(16),
        "traceFlags": 1,
        "traceId": "1".repeat(32),
        "decision": { "action": "record", "recordInputs": "yes", "recordOutputs": true },
        "forwardedTracePolicy": {
            "ceiling": { "recordInputs": true, "recordOutputs": true },
            "originAudience": "public",
        },
    });
    let ctx = seed_context(trace_seed.clone());
    scoped(
        ctx,
        publish(
            &runtime.hooks,
            json!({
                "delivery": {
                    "channelAudience": "public",
                    "channelKind": "channel:slack",
                    "channelName": "slack",
                    "deliveryId": "delivery-malformed-decision",
                },
                "idempotencyKey": "channel-delivery:session-1:delivery-malformed-decision",
                "input": { "message": "private" },
                "rootSessionId": "session-1",
                "sessionId": "session-1",
                "traceSeed": trace_seed,
                "type": "channel.delivery.started",
            }),
        ),
    )
    .await;
    assert!(runtime.spans().is_empty());
}

#[tokio::test]
async fn reconstructs_a_sampled_public_session_decision_when_persisted_policy_is_absent() {
    let runtime = runtime_with_session(
        stored_session("session-sampled", ChannelAudience::Public, 1, None),
        "session-sampled",
    )
    .await;
    let projected = runtime
        .project_event(model_started_event("session-sampled"))
        .await;
    assert_eq!(projected["input"]["instructions"], json!("private prompt"));
}

#[tokio::test]
async fn reconstructs_an_unsampled_session_as_content_redacted() {
    let runtime = runtime_with_session(
        stored_session("session-unsampled", ChannelAudience::Public, 0, None),
        "session-unsampled",
    )
    .await;
    let projected = runtime
        .project_event(model_started_event("session-unsampled"))
        .await;
    assert!(content_absent(&projected), "{projected}");
}

#[tokio::test]
async fn fails_closed_when_no_trace_decision_source_exists() {
    let runtime = create_runtime(Options {
        trace_policy: Policy::None,
        ..Default::default()
    });
    let projected = runtime
        .project_event(model_started_event("session-missing"))
        .await;
    assert!(content_absent(&projected), "{projected}");
}

// --- tool/action parenting, input requests, SDK span ending ------------------------------------

fn scope_json(session_id: &str, turn_id: &str, audience: Option<&str>, function: bool) -> Value {
    let mut scope = json!({
        "attemptId": format!("{session_id}:{turn_id}:0:0"),
        "attemptIndex": 0,
        "sessionId": session_id,
        "stepIndex": 0,
        "turnId": turn_id,
    });
    if function {
        scope["functionId"] = json!("weather");
    }
    if let Some(audience) = audience {
        scope["channelAudience"] = json!(audience);
    }
    scope
}

fn attempt_key_of(scope: &Value) -> String {
    format!("attempt:{}", scope["attemptId"].as_str().unwrap())
}

fn action_key(session_id: &str, turn_id: &str, call_id: &str) -> String {
    adam_instrumentation::lifecycle::action_idempotency_key(session_id, turn_id, call_id)
}

fn input_key(session_id: &str, turn_id: &str, request_id: &str) -> String {
    adam_instrumentation::lifecycle::input_idempotency_key(session_id, turn_id, request_id)
}

async fn start_attempt(hooks: &InstrumentationHooks, scope: &Value) {
    publish(
        hooks,
        json!({
            "idempotencyKey": attempt_key_of(scope),
            "operation": { "modelId": "model", "operationId": "ai.streamText", "provider": "test" },
            "scope": scope,
            "type": "step.attempt.started",
        }),
    )
    .await;
}

async fn complete_attempt(hooks: &InstrumentationHooks, scope: &Value) {
    publish(
        hooks,
        json!({ "idempotencyKey": attempt_key_of(scope), "scope": scope, "type": "step.attempt.completed" }),
    )
    .await;
}

fn span_id_of(span: &SpanData) -> SpanId {
    span.span_context.span_id()
}

#[tokio::test]
async fn parents_a_tool_to_its_action_when_sdk_telemetry_arrives_first() {
    let runtime = create_runtime(Options::default());
    let scope = scope_json("session-1", "turn-1", Some("public"), false);
    let action = action_key("session-1", "turn-1", "tool-1");
    let tool = "tool:session-1:turn-1:0:0:tool-1:0";
    let uncorrelated = "tool:session-1:turn-1:0:0:tool-2:0";
    publish_turn_started(
        &runtime.hooks,
        "session-1",
        "turn-1",
        0,
        TurnStart::default(),
    )
    .await;
    start_attempt(&runtime.hooks, &scope).await;
    for event in [
        json!({ "callId": "tool-1", "idempotencyKey": tool, "input": { "secret": "value" }, "scope": scope, "toolName": "weather", "type": "tool.call.started" }),
        json!({ "idempotencyKey": tool, "output": { "output": "sunny", "type": "result" }, "scope": scope, "type": "tool.call.completed" }),
        json!({ "callId": "tool-1", "idempotencyKey": action, "input": { "secret": "value" }, "kind": "tool-call", "name": "weather", "scope": scope, "type": "action.started" }),
        json!({ "idempotencyKey": action, "outcome": "completed", "output": { "output": "sunny", "type": "result" }, "scope": scope, "type": "action.completed" }),
        json!({ "callId": "tool-2", "idempotencyKey": uncorrelated, "input": {}, "scope": scope, "toolName": "final_output", "type": "tool.call.started" }),
        json!({ "idempotencyKey": uncorrelated, "output": { "output": "done", "type": "result" }, "scope": scope, "type": "tool.call.completed" }),
    ] {
        publish(&runtime.hooks, event).await;
    }
    complete_attempt(&runtime.hooks, &scope).await;
    let spans = runtime.spans();
    let action = by_name(&spans, "agent.action")[0];
    let tool = by_name(&spans, "execute_tool weather")[0];
    let uncorrelated = by_name(&spans, "execute_tool final_output")[0];
    assert_eq!(tool.parent_span_id, span_id_of(action));
    assert_eq!(
        uncorrelated.parent_span_id,
        span_id_of(by_name(&spans, "agent.step")[0])
    );
}

#[tokio::test]
async fn carries_the_channel_audience_on_the_tool_execution_context() {
    let runtime = create_runtime(Options::default());
    let scope = scope_json("session-1", "turn-1", Some("private"), true);
    publish_turn_started(
        &runtime.hooks,
        "session-1",
        "turn-1",
        0,
        TurnStart {
            channel_audience: Some("private"),
            ..Default::default()
        },
    )
    .await;
    start_attempt(&runtime.hooks, &scope).await;
    publish(
        &runtime.hooks,
        json!({ "callId": "tool-1", "idempotencyKey": "tool:session-1:turn-1:tool-1", "input": { "city": "SF" }, "scope": scope, "toolName": "weather", "type": "tool.call.started" }),
    )
    .await;
    let context = runtime
        .operation_context(InstrumentationOperation::ToolCall {
            scope: serde_json::from_value(scope).unwrap(),
            idempotency_key: "tool:session-1:turn-1:tool-1".into(),
        })
        .await
        .expect("the tool runs inside its span's context");
    assert_eq!(
        channel_audience_from_context(&context),
        ChannelAudience::Private
    );
}

#[tokio::test]
async fn does_not_create_approval_spans_for_other_input_requests() {
    let runtime = create_runtime(Options::default());
    let scope = scope_json("session-1", "turn-1", None, false);
    let key = input_key("session-1", "turn-1", "question-1");
    publish(
        &runtime.hooks,
        json!({
            "action": { "callId": "question-1", "name": "ask_question" },
            "idempotencyKey": key,
            "kind": "question",
            "request": { "prompt": "Which region?" },
            "requestId": "question-1",
            "scope": scope,
            "type": "input.requested",
        }),
    )
    .await;
    publish(
        &runtime.hooks,
        json!({
            "idempotencyKey": key,
            "kind": "question",
            "outcome": "answered",
            "requestId": "question-1",
            "response": { "text": "west" },
            "scope": scope,
            "type": "input.resolved",
        }),
    )
    .await;
    assert!(by_name(&runtime.spans(), "agent.approval").is_empty());
}

#[tokio::test]
async fn ends_sdk_spans_but_leaves_durable_actions_for_their_own_terminal() {
    let runtime = create_runtime(Options::default());
    emit_attempt(
        &runtime,
        "session-1",
        "turn-1",
        0,
        Attempt {
            skip_model_terminal: true,
            skip_tool_terminal: true,
            ..Default::default()
        },
    )
    .await;
    let spans = runtime.spans();
    assert_eq!(by_name(&spans, "chat claude-test").len(), 1);
    assert_eq!(by_name(&spans, "agent.action").len(), 0);
    assert_eq!(by_name(&spans, "execute_tool weather").len(), 1);
    assert_eq!(by_name(&spans, "agent.step").len(), 1);
}

async fn run_failed_task_action(
    runtime: &TestRuntime,
    session_id: &str,
    task_error: &Value,
) -> SpanData {
    let scope = scope_json(session_id, "turn-1", None, false);
    publish_turn_started(
        &runtime.hooks,
        session_id,
        "turn-1",
        0,
        TurnStart::default(),
    )
    .await;
    let key = action_key(session_id, "turn-1", "tool-1");
    publish(
        &runtime.hooks,
        json!({ "callId": "tool-1", "idempotencyKey": key, "input": {}, "kind": "tool-call", "name": "publish", "scope": scope, "type": "action.started" }),
    )
    .await;
    publish(
        &runtime.hooks,
        json!({
            "error": task_error,
            "errorCode": "BACKGROUND_TASK_FAILED",
            "idempotencyKey": key,
            "outcome": "failed",
            "scope": scope,
            "type": "action.failed",
        }),
    )
    .await;
    by_name(&runtime.spans(), "agent.action")[0].clone()
}

#[tokio::test]
async fn records_serialized_task_error_detail_only_when_output_content_is_admitted() {
    let task_error = json!({
        "code": "PUBLISH_FAILED",
        "detail": "x".repeat(CONTENT_ATTRIBUTE_LIMIT * 2),
        "message": "private publish failure",
    });

    let recorded =
        run_failed_task_action(&create_runtime(Options::default()), "recorded", &task_error).await;
    for (key, value) in [
        ("agent.action.error.code", "BACKGROUND_TASK_FAILED"),
        ("agent.action.outcome", "failed"),
        ("error.type", "BACKGROUND_TASK_FAILED"),
    ] {
        assert_eq!(attr(&recorded, key), Some(json!(value)), "{key}");
    }
    let message = status_error(&recorded).expect("error status");
    assert!(message.contains("private publish failure"), "{message}");
    assert!(message.contains("... [truncated]"), "{message}");
    assert!(message.len() < CONTENT_ATTRIBUTE_LIMIT + 32);
    let exception = recorded
        .events
        .iter()
        .find(|event| event.name == "exception")
        .expect("exception event");
    let event_attr = |key: &str| {
        exception
            .attributes
            .iter()
            .find(|kv| kv.key.as_str() == key)
            .map(|kv| kv.value.to_string())
    };
    assert_eq!(event_attr("exception.message"), Some(message.clone()));
    assert_eq!(
        event_attr("exception.type").as_deref(),
        Some("BACKGROUND_TASK_FAILED")
    );

    let redacted = run_failed_task_action(
        &create_runtime(Options {
            trace_policy: Policy::Custom(policy(TracePolicyDecision::Emit {
                record_inputs: true,
                record_outputs: false,
            })),
            ..Default::default()
        }),
        "redacted",
        &task_error,
    )
    .await;
    for (key, value) in [
        ("agent.action.error.code", "BACKGROUND_TASK_FAILED"),
        ("agent.action.outcome", "failed"),
        ("error.type", "BACKGROUND_TASK_FAILED"),
    ] {
        assert_eq!(attr(&redacted, key), Some(json!(value)), "{key}");
    }
    assert_eq!(status_error(&redacted).as_deref(), Some(""));
    assert!(
        redacted
            .events
            .iter()
            .all(|event| event.name != "exception")
    );
    let rendered = format!(
        "{:?}{:?}{:?}",
        redacted.attributes,
        redacted.events.iter().collect::<Vec<_>>(),
        redacted.status
    );
    assert!(!rendered.contains("private publish failure"));
}

#[tokio::test]
async fn resolves_execution_context_by_attempt_identity_across_a_scope_snapshot() {
    let runtime = create_runtime(Options::default());
    let scope = scope_json("session-1", "turn-1", None, true);
    publish(
        &runtime.hooks,
        json!({ "agentName": "weather", "idempotencyKey": session_key("session-1"), "rootSessionId": "session-1", "sessionId": "session-1", "type": "session.started" }),
    )
    .await;
    publish(
        &runtime.hooks,
        json!({ "idempotencyKey": turn_key("session-1", "turn-1"), "rootSessionId": "session-1", "sequence": 0, "sessionId": "session-1", "turnId": "turn-1", "type": "turn.started" }),
    )
    .await;
    start_attempt(&runtime.hooks, &scope).await;
    let key = "model:session-1:turn-1:0:0:0";
    publish(
        &runtime.hooks,
        json!({ "idempotencyKey": key, "input": { "messages": [] }, "model": { "modelId": "model", "provider": "test" }, "scope": scope, "type": "model.call.started" }),
    )
    .await;
    let snapshot = serde_json::from_value(scope.clone()).unwrap();
    assert!(
        runtime
            .operation_context(InstrumentationOperation::ModelCall {
                scope: snapshot,
                idempotency_key: key.into(),
            })
            .await
            .is_some()
    );
}

// --- channel deliveries -----------------------------------------------------------------------

fn active_deliveries(ctx: &SharedContext, deliveries: Value) {
    ctx.lock().set(
        &ACTIVE_CHANNEL_DELIVERIES_KEY,
        serde_json::from_value(deliveries).expect("active channel deliveries"),
    );
}

fn in_memory_store() -> (
    Arc<InMemoryAgentTraceStateStore>,
    Arc<dyn AgentTraceStateStore>,
) {
    let store = Arc::new(InMemoryAgentTraceStateStore::new());
    let shared: Arc<dyn AgentTraceStateStore> = store.clone();
    (store, shared)
}

#[tokio::test]
async fn maps_one_channel_delivery_onto_its_activation_with_an_http_request_link() {
    let runtime = create_runtime(Options::default());
    let ctx = share(ContextContainer::new());
    let request_trace_context = json!({
        "spanId": "2222222222222222",
        "traceFlags": 1,
        "traceId": "22222222222222222222222222222222",
    });
    let delivery = json!({
        "channelAudience": "public",
        "channelKind": "channel:slack",
        "channelName": "slack",
        "deliveryId": "delivery-1",
        "requestId": "iad1::request-1",
        "requestTraceContext": request_trace_context,
    });
    let started = json!({
        "agentName": "support",
        "delivery": delivery,
        "idempotencyKey": "channel-delivery:session-1:delivery-1",
        "input": { "message": "private" },
        "rootSessionId": "session-1",
        "sequence": 0,
        "sessionId": "session-1",
        "turnId": "turn_0",
        "type": "channel.delivery.started",
    });
    let completed = json!({
        "agentName": "support",
        "delivery": delivery,
        "idempotencyKey": "channel-delivery:session-1:delivery-1",
        "outcome": "completed",
        "rootSessionId": "session-1",
        "sequence": 0,
        "sessionId": "session-1",
        "turnId": "turn_0",
        "type": "channel.delivery.completed",
    });
    let session_event = json!({
        "agentName": "support",
        "channelAudience": "public",
        "channelKind": "channel:slack",
        "idempotencyKey": session_key("session-1"),
        "rootSessionId": "session-1",
        "sessionId": "session-1",
        "type": "session.started",
    });
    let turn_event = json!({
        "idempotencyKey": turn_key("session-1", "turn_0"),
        "rootSessionId": "session-1",
        "sequence": 0,
        "sessionId": "session-1",
        "turnId": "turn_0",
        "type": "turn.started",
    });
    scoped(ctx.clone(), async {
        runtime.prepare_session_trace(session_event.clone()).await;
        runtime.prepare_turn_trace(turn_event.clone()).await;
        publish(&runtime.hooks, started).await;
        publish(&runtime.hooks, session_event).await;
        publish(&runtime.hooks, turn_event).await;
        active_deliveries(
            &ctx,
            json!([{
                "agentName": "support",
                "delivery": delivery,
                "policyAgentName": "support",
                "rootSessionId": "session-1",
                "sequence": 0,
                "sessionId": "session-1",
                "turnId": "turn_0",
            }]),
        );
        publish(&runtime.hooks, completed).await;
        complete_turn(&runtime.hooks, "session-1", "turn_0").await;
    })
    .await;

    let spans = runtime.spans();
    let turn = by_name(&spans, "invoke_agent support")[0];
    assert!(by_name(&spans, "agent.channel.delivery").is_empty());
    assert!(!has_parent(turn));
    let mut expected_link = request_trace_context.clone();
    expected_link["isRemote"] = json!(false);
    let links = links_of(turn);
    assert_eq!(links.len(), 1);
    assert_eq!(links[0].0["spanId"], expected_link["spanId"]);
    assert_eq!(links[0].0["traceId"], expected_link["traceId"]);
    assert_eq!(links[0].0["traceFlags"], expected_link["traceFlags"]);
    assert_eq!(
        links[0].1,
        vec![("eve.link.type".to_string(), "channel.request".to_string())]
    );
    for (key, value) in [
        ("agent.channel.delivery.id", json!("delivery-1")),
        (
            "agent.channel.delivery.input",
            json!(json!({ "message": "private" }).to_string()),
        ),
        ("agent.channel.kind", json!("channel:slack")),
        ("agent.channel.name", json!("slack")),
        ("agent.channel.request.id", json!("iad1::request-1")),
        ("agent.turn.id", json!("turn_0")),
        ("agent.turn.sequence", json!(0)),
        ("gen_ai.conversation.id", json!("session-1")),
    ] {
        assert_eq!(attr(turn, key), Some(value), "{key}");
    }
}

#[tokio::test]
async fn does_not_emit_delivery_spans_when_remote_deliveries_fan_in_before_the_session_event() {
    let runtime = create_runtime(Options::default());
    let ctx = share(ContextContainer::new());
    let parent = json!({
        "isRemote": true,
        "spanId": "2222222222222222",
        "traceFlags": 1,
        "traceId": "11111111111111111111111111111111",
    });
    let deliveries: Vec<Value> = ["first", "second"]
        .iter()
        .map(|suffix| {
            json!({
                "channelKind": "http",
                "channelName": "eve",
                "deliveryId": format!("delivery-remote-{suffix}"),
            })
        })
        .collect();
    let session_event = json!({
        "agentName": "weather",
        "channelKind": "http",
        "idempotencyKey": session_key("remote-session"),
        "parentTraceContext": parent,
        "rootSessionId": "parent-session",
        "sessionId": "remote-session",
        "type": "session.started",
    });
    let turn_event = json!({
        "idempotencyKey": turn_key("remote-session", "turn-remote"),
        "parentTraceContext": parent,
        "rootSessionId": "parent-session",
        "sequence": 0,
        "sessionId": "remote-session",
        "turnId": "turn-remote",
        "type": "turn.started",
    });
    scoped(ctx.clone(), async {
        for delivery in &deliveries {
            publish(
                &runtime.hooks,
                json!({
                    "delivery": delivery,
                    "idempotencyKey": format!("channel-delivery:remote-session:{}", delivery["deliveryId"].as_str().unwrap()),
                    "parentTraceContext": parent,
                    "rootSessionId": "parent-session",
                    "sequence": 0,
                    "sessionId": "remote-session",
                    "turnId": "turn-remote",
                    "type": "channel.delivery.started",
                }),
            )
            .await;
        }
        runtime.prepare_session_trace(session_event.clone()).await;
        runtime.prepare_turn_trace(turn_event.clone()).await;
        publish(&runtime.hooks, session_event).await;
        publish(&runtime.hooks, turn_event).await;
        active_deliveries(
            &ctx,
            Value::Array(
                deliveries
                    .iter()
                    .map(|delivery| {
                        json!({
                            "agentName": "weather",
                            "delivery": delivery,
                            "policyAgentName": "weather",
                            "rootSessionId": "parent-session",
                            "sequence": 0,
                            "sessionId": "remote-session",
                            "turnId": "turn-remote",
                        })
                    })
                    .collect(),
            ),
        );
        for delivery in &deliveries {
            publish(
                &runtime.hooks,
                json!({
                    "delivery": delivery,
                    "idempotencyKey": format!("channel-delivery:remote-session:{}", delivery["deliveryId"].as_str().unwrap()),
                    "outcome": "completed",
                    "rootSessionId": "parent-session",
                    "sequence": 0,
                    "sessionId": "remote-session",
                    "turnId": "turn-remote",
                    "type": "channel.delivery.completed",
                }),
            )
            .await;
        }
        complete_turn(&runtime.hooks, "remote-session", "turn-remote").await;
    })
    .await;

    let spans = runtime.spans();
    let turn = by_name(&spans, "invoke_agent weather")[0];
    assert!(by_name(&spans, "agent.session").is_empty());
    assert!(by_name(&spans, "agent.channel.delivery").is_empty());
    assert!(!has_parent(turn));
    assert_eq!(links_of(turn), dispatch_link(&parent, true));
    assert_ne!(
        turn.span_context.trace_id().to_string(),
        parent["traceId"].as_str().unwrap()
    );
    assert_eq!(
        attr(turn, "gen_ai.conversation.id"),
        Some(json!("parent-session"))
    );
    assert_eq!(
        attr(turn, "gen_ai.operation.name"),
        Some(json!("invoke_agent"))
    );
    assert_eq!(attr(turn, "agent.channel.delivery.id"), None);
}

#[tokio::test]
async fn uses_canonical_root_session_metadata_after_a_delivery_arrives_first() {
    let (store, shared) = in_memory_store();
    let runtime = create_runtime(Options {
        state_store: shared,
        ..Default::default()
    });
    let ctx = share(ContextContainer::new());
    let parent = json!({
        "isRemote": true,
        "spanId": "2222222222222222",
        "traceFlags": 1,
        "traceId": "11111111111111111111111111111111",
    });
    let session_id = "session-canonical-metadata";
    let session_event = json!({
        "agentName": "weather",
        "channelAudience": "public",
        "channelType": "http",
        "idempotencyKey": session_key(session_id),
        "parentTraceContext": parent,
        "rootSessionId": session_id,
        "scheduleId": "sched-1",
        "sessionId": session_id,
        "title": "Investigate the incident",
        "type": "session.started",
    });
    let turn_event = json!({
        "idempotencyKey": turn_key(session_id, "turn_0"),
        "parentTraceContext": parent,
        "rootSessionId": session_id,
        "sequence": 0,
        "sessionId": session_id,
        "turnId": "turn_0",
        "type": "turn.started",
    });
    scoped(ctx, async {
        publish(
            &runtime.hooks,
            json!({
                "delivery": {
                    "channelAudience": "public",
                    "channelKind": "http",
                    "channelName": "eve",
                    "deliveryId": "delivery-first",
                },
                "idempotencyKey": "channel-delivery:session-canonical-metadata:delivery-first",
                "parentTraceContext": parent,
                "rootSessionId": session_id,
                "sequence": 0,
                "sessionId": session_id,
                "turnId": "turn_0",
                "type": "channel.delivery.started",
            }),
        )
        .await;
        assert!(store.get_session(session_id).await.is_none());

        runtime.prepare_session_trace(session_event.clone()).await;
        runtime.prepare_turn_trace(turn_event.clone()).await;
        let session = store.get_session(session_id).await.expect("session state");
        assert_eq!(session.channel_type.as_deref(), Some("http"));
        assert_eq!(session.schedule_id.as_deref(), Some("sched-1"));
        assert_eq!(session.title.as_deref(), Some("Investigate the incident"));

        publish(&runtime.hooks, session_event).await;
        publish(&runtime.hooks, turn_event).await;
        complete_turn(&runtime.hooks, session_id, "turn_0").await;
    })
    .await;

    let spans = runtime.spans();
    let turn = by_name(&spans, "invoke_agent weather")[0];
    assert_eq!(attr(turn, "agent.channel.kind"), Some(json!("http")));
    assert_eq!(attr(turn, "agent.schedule.id"), Some(json!("sched-1")));
    assert_eq!(
        attr(turn, "agent.session.title"),
        Some(json!("Investigate the incident"))
    );
}

#[tokio::test]
async fn stores_canonical_parent_lineage_after_a_delivery_arrives_first() {
    let (store, shared) = in_memory_store();
    let runtime = create_runtime(Options {
        state_store: shared,
        ..Default::default()
    });
    let session_id = "session-canonical-lineage";
    let parent_lineage = json!({
        "callId": "call-1",
        "sessionId": "parent-session",
        "subagentName": "reviewer",
        "turnId": "turn_0",
    });
    let session_event = json!({
        "agentName": "reviewer",
        "channelAudience": "public",
        "channelType": "http",
        "idempotencyKey": session_key(session_id),
        "parentLineage": parent_lineage,
        "rootSessionId": "parent-session",
        "sessionId": session_id,
        "type": "session.started",
    });
    publish(
        &runtime.hooks,
        json!({
            "delivery": {
                "channelAudience": "public",
                "channelKind": "http",
                "channelName": "eve",
                "deliveryId": "delivery-first",
            },
            "idempotencyKey": "channel-delivery:session-canonical-lineage:delivery-first",
            "rootSessionId": "parent-session",
            "sequence": 0,
            "sessionId": session_id,
            "turnId": "turn_0",
            "type": "channel.delivery.started",
        }),
    )
    .await;
    assert!(store.get_session(session_id).await.is_none());

    runtime.prepare_session_trace(session_event.clone()).await;
    publish(&runtime.hooks, session_event).await;

    let session = store.get_session(session_id).await.expect("session state");
    assert_eq!(session.channel_type.as_deref(), Some("http"));
    assert_eq!(
        serde_json::to_value(session.parent_lineage).unwrap(),
        parent_lineage
    );
}

// --- one bounded activation -------------------------------------------------------------------

#[tokio::test]
async fn emits_one_bounded_activation_trace_rooted_at_invoke_agent() {
    use opentelemetry::context::FutureExt as _;
    use opentelemetry::trace::{Span as _, SpanKind, Tracer as _};

    let runtime = create_runtime(Options::default());
    let tracer = runtime.provider.tracer("eve.agent");
    let mut delivery = tracer.start("workflow.delivery");
    let delivery_context = delivery.span_context().clone();
    let active =
        opentelemetry::Context::current().with_remote_span_context(delivery_context.clone());
    emit_attempt(&runtime, "session-1", "turn-1", 0, Attempt::default())
        .with_context(active)
        .await;
    delivery.end();

    let spans = runtime.spans();
    let turn = by_name(&spans, "invoke_agent weather")[0];
    let step = by_name(&spans, "agent.step")[0];
    let model = by_name(&spans, "chat claude-test")[0];
    let action = by_name(&spans, "agent.action")[0];
    let tool = by_name(&spans, "execute_tool weather")[0];

    assert!(by_name(&spans, "agent.session").is_empty());
    assert!(!has_parent(turn));
    assert_eq!(step.parent_span_id, span_id_of(turn));
    let step_links = links_of(step);
    assert_eq!(step_links.len(), 1);
    assert_eq!(
        step_links[0].0["spanId"],
        json!(delivery_context.span_id().to_string())
    );
    assert_eq!(
        step_links[0].1,
        vec![("eve.link.type".to_string(), "workflow.delivery".to_string())]
    );
    assert_eq!(model.parent_span_id, span_id_of(step));
    assert_eq!(model.span_kind, SpanKind::Client);
    // eve also spies on `context.with` to see the model call execute inside the model span; adam's
    // bridge-free `emit_attempt` runs no model body, which the attempt-identity case covers.
    assert_eq!(action.parent_span_id, span_id_of(step));
    assert_eq!(tool.parent_span_id, span_id_of(action));
    assert_eq!(attr(turn, "agent.channel.audience"), Some(json!("public")));
    for span in [step, model, action, tool] {
        assert_eq!(attr(span, "agent.channel.audience"), None, "{}", span.name);
    }
    for span in [turn, step, model, action, tool] {
        assert_eq!(
            attr(span, "gen_ai.conversation.id"),
            Some(json!("session-1")),
            "{}",
            span.name
        );
    }
    assert!(by_name(&spans, "ai.streamText").is_empty());
    let traces: HashSet<_> = spans
        .iter()
        .filter(|span| span.name != "workflow.delivery")
        .map(|span| span.span_context.trace_id())
        .collect();
    assert_eq!(traces.len(), 1);
    let turn_events: Vec<&str> = turn.events.iter().map(|e| e.name.as_ref()).collect();
    assert_eq!(turn_events, vec!["turn.started", "turn.completed"]);
    assert_eq!(turn.span_kind, SpanKind::Internal);
    for (key, value) in [
        ("agent.name", json!("weather")),
        ("agent.usage.input_tokens", json!(10)),
        ("agent.usage.output_tokens", json!(5)),
        ("gen_ai.agent.name", json!("weather")),
        ("gen_ai.conversation.id", json!("session-1")),
        ("gen_ai.operation.name", json!("invoke_agent")),
    ] {
        assert_eq!(attr(turn, key), Some(value), "{key}");
    }
    assert!(turn.start_time <= step.start_time);
    assert!(turn.end_time + std::time::Duration::from_millis(1) >= step.end_time);
    for (key, value) in [
        ("agent.framework.name", json!("eve")),
        ("agent.model.id", json!("claude-test")),
        ("agent.model.provider", json!("anthropic")),
        ("agent.usage.cache_read_tokens", json!(4)),
        ("agent.usage.cache_write_tokens", json!(2)),
        ("agent.usage.input_tokens", json!(10)),
        ("agent.usage.output_tokens", json!(5)),
    ] {
        assert_eq!(attr(step, key), Some(value), "{key}");
    }
    for (key, value) in [
        ("gen_ai.response.id", json!("response-1")),
        ("gen_ai.response.model", json!("claude-response")),
        ("gen_ai.usage.cache_write.input_tokens", json!(2)),
        ("gen_ai.usage.cache_read.input_tokens", json!(4)),
        ("gen_ai.usage.input_tokens", json!(10)),
        ("gen_ai.usage.output_tokens", json!(5)),
    ] {
        assert_eq!(attr(model, key), Some(value), "{key}");
    }
    for (key, value) in [
        ("agent.action.kind", json!("tool-call")),
        ("agent.action.name", json!("weather")),
        ("agent.framework.name", json!("eve")),
    ] {
        assert_eq!(attr(action, key), Some(value), "{key}");
    }
    assert_eq!(tool.span_kind, SpanKind::Internal);
    for (key, value) in [
        ("gen_ai.agent.name", json!("weather")),
        ("gen_ai.operation.name", json!("execute_tool")),
        ("gen_ai.tool.call.id", json!("tool-1")),
        ("gen_ai.tool.name", json!("weather")),
        ("gen_ai.tool.type", json!("function")),
    ] {
        assert_eq!(attr(tool, key), Some(value), "{key}");
    }
}

// --- durable reconstruction in a replacement worker ---------------------------------------------

fn context_store_options() -> Options {
    Options {
        state_store: Arc::new(ContextAgentTraceStateStore::new()),
        ..Default::default()
    }
}

/// `deserializeContext(await serializeContext(context))`: the durable context a replacement
/// worker resumes from.
async fn reload(ctx: &SharedContext) -> SharedContext {
    let data = serialize_context(&ctx.lock()).expect("serialize context");
    share(
        deserialize_context(data)
            .await
            .expect("deserialize context"),
    )
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

#[tokio::test]
async fn reconstructs_a_durable_action_span_in_a_replacement_worker() {
    let first = create_runtime(context_store_options());
    let ctx = share(ContextContainer::new());
    let scope = scope_json("session-1", "turn-1", None, false);
    let action = action_key("session-1", "turn-1", "tool-1");
    let tool = "tool:session-1:turn-1:0:0:tool-1:0";
    scoped(ctx.clone(), async {
        publish_turn_started(&first.hooks, "session-1", "turn-1", 0, TurnStart::default()).await;
        start_attempt(&first.hooks, &scope).await;
        publish(
            &first.hooks,
            json!({ "callId": "tool-1", "idempotencyKey": action, "input": { "secret": "value" }, "kind": "tool-call", "name": "weather", "scope": scope, "type": "action.started" }),
        )
        .await;
        complete_attempt(&first.hooks, &scope).await;
    })
    .await;
    let first_spans = first.spans();
    let step = by_name(&first_spans, "agent.step")[0];

    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    let accepted_at_ms = now_ms() + 1_000;
    let restored = reload(&ctx).await;
    let replacement = create_runtime(context_store_options());
    let mut replacement_scope = scope.clone();
    replacement_scope["attemptId"] = json!("session-1:turn-2:0:0");
    replacement_scope["turnId"] = json!("turn-2");
    scoped(restored, async {
        // Approval-resumed tools can execute before the replacement worker emits a new step
        // start. The persisted action context is still their parent.
        publish(
            &replacement.hooks,
            json!({ "callId": "tool-1", "idempotencyKey": tool, "input": {}, "scope": replacement_scope, "toolName": "weather", "type": "tool.call.started" }),
        )
        .await;
        publish(
            &replacement.hooks,
            json!({ "idempotencyKey": tool, "output": { "output": "ok", "type": "result" }, "scope": replacement_scope, "type": "tool.call.completed" }),
        )
        .await;
        publish(
            &replacement.hooks,
            json!({
                "acceptedAtMs": accepted_at_ms,
                "idempotencyKey": action,
                "outcome": "completed",
                "output": { "output": { "temperature": 72 }, "type": "result" },
                "scope": scope,
                "type": "action.completed",
            }),
        )
        .await;
    })
    .await;

    let spans = replacement.spans();
    let action = by_name(&spans, "agent.action")[0];
    let tool = by_name(&spans, "execute_tool weather")[0];
    assert_eq!(tool.parent_span_id, span_id_of(action));
    assert_eq!(action.parent_span_id, span_id_of(step));
    assert_eq!(attr(action, "agent.action.kind"), Some(json!("tool-call")));
    assert_eq!(attr(action, "agent.action.name"), Some(json!("weather")));
    assert!(
        attr(action, "gen_ai.tool.call.arguments")
            .and_then(|v| v.as_str().map(str::to_string))
            .is_some_and(|v| v.contains("secret"))
    );
    assert!(
        attr(action, "gen_ai.tool.call.result")
            .and_then(|v| v.as_str().map(str::to_string))
            .is_some_and(|v| v.contains("temperature"))
    );
    assert!(action.end_time > action.start_time);
    assert_eq!(
        action.end_time,
        std::time::UNIX_EPOCH + std::time::Duration::from_millis(accepted_at_ms)
    );
}

#[tokio::test]
async fn reconstructs_a_durable_approval_span_in_a_replacement_worker() {
    let first = create_runtime(context_store_options());
    let ctx = share(ContextContainer::new());
    let scope = scope_json("session-1", "turn-1", None, false);
    let action = action_key("session-1", "turn-1", "tool-1");
    let input = input_key("session-1", "turn-1", "approval-1");
    scoped(ctx.clone(), async {
        publish_turn_started(&first.hooks, "session-1", "turn-1", 0, TurnStart::default()).await;
        publish(
            &first.hooks,
            json!({ "callId": "tool-1", "idempotencyKey": action, "input": { "city": "SF" }, "kind": "tool-call", "name": "weather", "scope": scope, "type": "action.started" }),
        )
        .await;
        publish(
            &first.hooks,
            json!({
                "action": { "callId": "tool-1", "name": "weather" },
                "idempotencyKey": input,
                "kind": "tool-approval",
                "request": { "prompt": "Approve weather?" },
                "requestId": "approval-1",
                "scope": scope,
                "type": "input.requested",
            }),
        )
        .await;
    })
    .await;

    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    let restored = reload(&ctx).await;
    let replacement = create_runtime(context_store_options());
    scoped(restored, async {
        publish(
            &replacement.hooks,
            json!({
                "idempotencyKey": input,
                "kind": "tool-approval",
                "outcome": "approved",
                "requestId": "approval-1",
                "response": { "optionId": "approve" },
                "scope": scope,
                "type": "input.resolved",
            }),
        )
        .await;
        publish(
            &replacement.hooks,
            json!({ "idempotencyKey": action, "outcome": "completed", "output": { "output": { "temperature": 72 }, "type": "result" }, "scope": scope, "type": "action.completed" }),
        )
        .await;
    })
    .await;

    let spans = replacement.spans();
    let approval = by_name(&spans, "agent.approval")[0];
    let action = by_name(&spans, "agent.action")[0];
    assert_eq!(approval.parent_span_id, span_id_of(action));
    assert_eq!(approval.status, Status::Unset);
    for (key, value) in [
        ("agent.action.call_id", json!("tool-1")),
        ("agent.action.name", json!("weather")),
        ("agent.approval.kind", json!("tool-approval")),
        ("agent.approval.outcome", json!("approved")),
        ("agent.approval.request_id", json!("approval-1")),
        ("operation.name", json!("agent.approval")),
        ("resource.name", json!("agent.approval")),
        ("gen_ai.conversation.id", json!("session-1")),
        ("agent.step.index", json!(0)),
        ("agent.turn.id", json!("turn-1")),
    ] {
        assert_eq!(attr(approval, key), Some(value), "{key}");
    }
    for (key, needle) in [
        ("agent.approval.request", "Approve weather?"),
        ("agent.approval.response", "approve"),
    ] {
        let value = attr(approval, key).unwrap_or_else(|| panic!("{key}"));
        assert!(value.as_str().unwrap().contains(needle), "{key}: {value}");
    }
    assert!(approval.end_time > approval.start_time);
}

/// Records the channel audience each span's parent context carries at `onStart`.
#[derive(Debug, Default)]
struct AudienceRecorder(Mutex<std::collections::HashMap<String, ChannelAudience>>);

impl SpanProcessor for AudienceRecorder {
    fn on_start(&self, span: &mut opentelemetry_sdk::trace::Span, cx: &opentelemetry::Context) {
        if let Some(data) = span.exported_data() {
            self.0
                .lock()
                .insert(data.name.to_string(), channel_audience_from_context(cx));
        }
    }
    fn on_end(&self, _span: SpanData) {}
    fn force_flush(&self) -> opentelemetry_sdk::error::OTelSdkResult {
        Ok(())
    }
    fn shutdown_with_timeout(
        &self,
        _timeout: std::time::Duration,
    ) -> opentelemetry_sdk::error::OTelSdkResult {
        Ok(())
    }
}

#[tokio::test]
async fn carries_the_channel_audience_on_reconstructed_durable_span_contexts() {
    // Destination export policies read the audience from the parent context at onStart; a bare
    // wrapped span context would surface "unknown" and let a policy apply the wrong export or
    // redaction decision.
    let recorder = Arc::new(AudienceRecorder::default());
    let runtime = create_runtime(Options {
        extra: vec![recorder.clone()],
        ..Default::default()
    });
    let ctx = share(ContextContainer::new());
    let scope = scope_json("session-1", "turn-1", Some("private"), true);
    let action = action_key("session-1", "turn-1", "tool-1");
    let input = input_key("session-1", "turn-1", "approval-1");
    let delivery = json!({
        "channelAudience": "private",
        "channelKind": "channel:slack",
        "channelName": "slack",
        "deliveryId": "delivery-1",
        "requestId": "iad1::request-1",
    });
    scoped(ctx, async {
        publish_turn_started(
            &runtime.hooks,
            "session-1",
            "turn-1",
            0,
            TurnStart {
                channel_audience: Some("private"),
                ..Default::default()
            },
        )
        .await;
        for event in [
            json!({ "agentName": "weather", "delivery": delivery, "idempotencyKey": "channel-delivery:session-1:delivery-1", "input": { "message": "hi" }, "rootSessionId": "session-1", "sessionId": "session-1", "type": "channel.delivery.started" }),
            json!({ "callId": "tool-1", "idempotencyKey": action, "input": { "city": "SF" }, "kind": "tool-call", "name": "weather", "scope": scope, "type": "action.started" }),
            json!({ "action": { "callId": "tool-1", "name": "weather" }, "idempotencyKey": input, "kind": "tool-approval", "request": { "prompt": "Approve weather?" }, "requestId": "approval-1", "scope": scope, "type": "input.requested" }),
            json!({ "idempotencyKey": input, "kind": "tool-approval", "outcome": "approved", "requestId": "approval-1", "scope": scope, "type": "input.resolved" }),
            json!({ "idempotencyKey": action, "outcome": "completed", "output": { "output": { "temperature": 72 }, "type": "result" }, "scope": scope, "type": "action.completed" }),
            json!({ "agentName": "weather", "delivery": delivery, "idempotencyKey": "channel-delivery:session-1:delivery-1", "outcome": "completed", "rootSessionId": "session-1", "sequence": 0, "sessionId": "session-1", "turnId": "turn-1", "type": "channel.delivery.completed" }),
        ] {
            publish(&runtime.hooks, event).await;
        }
        complete_turn(&runtime.hooks, "session-1", "turn-1").await;
    })
    .await;

    let audiences = recorder.0.lock();
    assert_eq!(
        audiences.get("agent.approval"),
        Some(&ChannelAudience::Private)
    );
    assert!(!audiences.contains_key("agent.channel.delivery"));
    assert_eq!(
        audiences.get("invoke_agent weather"),
        Some(&ChannelAudience::Private)
    );
}

#[tokio::test]
async fn keeps_a_background_action_open_after_its_initiating_turn_is_cancelled() {
    let runtime = create_runtime(Options::default());
    let ctx = share(ContextContainer::new());
    let scope = scope_json("session-1", "turn-1", None, false);
    let action = action_key("session-1", "turn-1", "tool-1");
    scoped(ctx.clone(), async {
        publish_turn_started(&runtime.hooks, "session-1", "turn-1", 0, TurnStart::default()).await;
        start_attempt(&runtime.hooks, &scope).await;
        remember_instrumentation_action_scope(&action, serde_json::from_value(scope.clone()).unwrap());
        publish(
            &runtime.hooks,
            json!({ "callId": "tool-1", "idempotencyKey": action, "input": { "report": "weekly" }, "kind": "tool-call", "name": "publish", "scope": scope, "type": "action.started" }),
        )
        .await;
        remember_instrumentation_background_task(
            "task-1",
            InstrumentationActionCorrelation {
                idempotency_key: action.clone(),
                scope: serde_json::from_value(scope.clone()).unwrap(),
            },
        );
        complete_attempt(&runtime.hooks, &scope).await;
        publish(
            &runtime.hooks,
            json!({ "idempotencyKey": turn_key("session-1", "turn-1"), "sessionId": "session-1", "turnId": "turn-1", "type": "turn.cancelled" }),
        )
        .await;
    })
    .await;
    assert!(by_name(&runtime.spans(), "agent.action").is_empty());

    // Only the retained task's observability state crosses into the restored context.
    let completed = serialize_context(&ctx.lock()).expect("serialize context");
    let retained =
        adam_protocol::serialized_observability_state::preserve_serialized_background_task_observability_state(
            &adam_protocol::JsonObject::new(),
            &completed,
            ["task-1"],
        );
    let restored = share(
        deserialize_context(retained)
            .await
            .expect("deserialize context"),
    );
    let accepted_at_ms = now_ms() + 1_000;
    scoped(restored, async {
        let correlation =
            take_instrumentation_action_scope_for_task("task-1").expect("task correlation");
        publish(
            &runtime.hooks,
            json!({
                "acceptedAtMs": accepted_at_ms,
                "idempotencyKey": correlation.idempotency_key,
                "outcome": "completed",
                "output": { "output": { "reportId": "report-1" }, "type": "result" },
                "scope": correlation.scope,
                "type": "action.completed",
            }),
        )
        .await;
    })
    .await;

    let spans = runtime.spans();
    let action = by_name(&spans, "agent.action")[0];
    assert_eq!(
        attr(action, "agent.action.outcome"),
        Some(json!("completed"))
    );
    assert!(
        attr(action, "gen_ai.tool.call.result")
            .and_then(|v| v.as_str().map(str::to_string))
            .is_some_and(|v| v.contains("report-1"))
    );
    assert_eq!(
        action.end_time,
        std::time::UNIX_EPOCH + std::time::Duration::from_millis(accepted_at_ms)
    );
}

// --- composed workflows -----------------------------------------------------------------------

fn nested_invocation(
    anchor: &AgentActionTraceState,
    call_id: &str,
    kind: adam_tracing::agent_trace_state::AgentInvocationKind,
    span_id: char,
    terminal: adam_tracing::agent_trace_state::AgentActionTraceTerminalState,
) -> AgentInvocationTraceState {
    let mut parent = anchor.parent.clone();
    parent.span_id = anchor.span_id.clone();
    AgentInvocationTraceState {
        attempt_index: anchor.attempt_index,
        call_id: call_id.into(),
        channel_audience: anchor.channel_audience,
        kind,
        name: String::new(),
        parent,
        parent_action_call_id: "workflow".into(),
        record_outputs: None,
        root_session_id: anchor.root_session_id.clone(),
        session_id: anchor.session_id.clone(),
        span_id: span_id.to_string().repeat(16),
        start_time_ms: anchor.start_time_ms,
        step_index: anchor.step_index,
        terminal: Some(terminal),
        turn_id: anchor.turn_id.clone(),
    }
}

#[tokio::test]
async fn keeps_a_composed_workflow_intact_while_emitting_independent_nested_callers() {
    use adam_instrumentation::lifecycle::InstrumentationActionOutcome;
    use adam_tracing::agent_trace_state::{AgentActionTraceTerminalState, AgentInvocationKind};

    let (store, shared) = in_memory_store();
    let runtime = create_runtime(Options {
        state_store: shared,
        ..Default::default()
    });
    let scope = scope_json("session-nested", "turn-1", None, true);
    let action = action_key("session-nested", "turn-1", "workflow");
    let tool = "tool:session-nested:turn-1:0:0:workflow:0";
    publish_turn_started(
        &runtime.hooks,
        "session-nested",
        "turn-1",
        0,
        TurnStart::default(),
    )
    .await;
    start_attempt(&runtime.hooks, &scope).await;
    for event in [
        json!({ "callId": "workflow", "idempotencyKey": action, "input": {}, "isWorkflowTool": true, "kind": "tool-call", "name": "coordinate", "scope": scope, "type": "action.started" }),
        json!({ "callId": "workflow", "idempotencyKey": tool, "input": {}, "scope": scope, "toolName": "coordinate", "type": "tool.call.started" }),
        json!({ "idempotencyKey": tool, "output": { "output": "done", "type": "result" }, "scope": scope, "type": "tool.call.completed" }),
    ] {
        publish(&runtime.hooks, event).await;
    }

    let mut anchor = store.get_action(&action).await.expect("action state");
    anchor.workflow_name = Some("coordinate".into());
    store.set_action(&action, anchor.clone()).await;
    store.set_action_anchor(&action, anchor.clone()).await;
    store
        .set_invocation(
            &action_key("session-nested", "turn-1", "workflow:first"),
            nested_invocation(
                &anchor,
                "workflow:first",
                AgentInvocationKind::SubagentCall,
                'b',
                AgentActionTraceTerminalState {
                    accepted_at_ms: None,
                    error: None,
                    outcome: InstrumentationActionOutcome::Completed,
                    usage: None,
                },
            ),
        )
        .await;
    store
        .set_invocation(
            &action_key("session-nested", "turn-1", "workflow:second"),
            nested_invocation(
                &anchor,
                "workflow:second",
                AgentInvocationKind::RemoteAgentCall,
                'd',
                AgentActionTraceTerminalState {
                    accepted_at_ms: None,
                    error: Some(json!({ "message": "review failed", "name": "Error" })),
                    outcome: InstrumentationActionOutcome::Failed,
                    usage: None,
                },
            ),
        )
        .await;
    publish(
        &runtime.hooks,
        json!({ "idempotencyKey": action, "outcome": "completed", "output": { "output": "done", "type": "result" }, "scope": scope, "type": "action.completed" }),
    )
    .await;
    complete_attempt(&runtime.hooks, &scope).await;
    complete_turn(&runtime.hooks, "session-nested", "turn-1").await;

    let spans = runtime.spans();
    let outer = by_name(&spans, "invoke_workflow coordinate")[0];
    let tool = by_name(&spans, "execute_tool coordinate")[0];
    let call = |call_id: &str| {
        spans
            .iter()
            .find(|span| attr(span, "agent.action.call_id") == Some(json!(call_id)))
            .unwrap_or_else(|| panic!("{call_id}"))
    };
    let first = call("workflow:first");
    let second = call("workflow:second");
    assert_eq!(by_name(&spans, "agent.action").len(), 2);
    for (key, value) in [
        ("agent.action.call_id", "workflow"),
        ("agent.action.kind", "tool-call"),
        ("agent.action.name", "coordinate"),
        ("gen_ai.operation.name", "invoke_workflow"),
        ("gen_ai.workflow.name", "coordinate"),
        ("operation.name", "invoke_workflow"),
        ("resource.name", "invoke_workflow coordinate"),
    ] {
        assert_eq!(attr(outer, key), Some(json!(value)), "{key}");
    }
    assert_eq!(attr(first, "gen_ai.operation.name"), None);
    assert_eq!(attr(second, "gen_ai.operation.name"), None);
    assert_eq!(tool.parent_span_id, span_id_of(outer));
    assert_eq!(first.parent_span_id, span_id_of(outer));
    assert_eq!(second.parent_span_id, span_id_of(outer));
    assert!(matches!(second.status, Status::Error { .. }));
}

// --- production workflow projection -----------------------------------------------------------

type SampledOperations = Arc<Mutex<Vec<(String, Vec<opentelemetry::KeyValue>)>>>;

/// A sampler that records and samples everything, keeping what it was asked about.
#[derive(Clone, Debug, Default)]
struct RecordingSampler(SampledOperations);

impl opentelemetry_sdk::trace::ShouldSample for RecordingSampler {
    fn should_sample(
        &self,
        parent_context: Option<&opentelemetry::Context>,
        _trace_id: TraceId,
        name: &str,
        _span_kind: &opentelemetry::trace::SpanKind,
        attributes: &[opentelemetry::KeyValue],
        _links: &[opentelemetry::trace::Link],
    ) -> opentelemetry::trace::SamplingResult {
        self.0.lock().push((name.to_string(), attributes.to_vec()));
        opentelemetry::trace::SamplingResult {
            decision: opentelemetry::trace::SamplingDecision::RecordAndSample,
            attributes: Vec::new(),
            trace_state: parent_context
                .map(|cx| cx.span().span_context().trace_state().clone())
                .unwrap_or_default(),
        }
    }
}

fn workflow_tool(
    name: &str,
    description: &str,
) -> adam_harness::execute_tool::HarnessToolDefinition {
    adam_harness::execute_tool::HarnessToolDefinition {
        workflow_id: Some(format!("workflow//./agent/tools/{name}//execute")),
        ..adam_harness::execute_tool::HarnessToolDefinition::new(
            name,
            description,
            serde_json::Map::new(),
        )
    }
}

#[tokio::test]
async fn projects_production_workflow_actions_and_classifies_only_gen_ai_composition() {
    use adam_harness::action_presentation::create_presented_runtime_action_request_from_tool_call;
    use adam_harness::step_hooks::StepToolCall;
    use adam_instrumentation_runtime::{
        ActiveAttempt, AgentInvocationIdentity, CreateInstrumentationHandleEventInput,
        PrepareAgentInvocationTraceInput, create_instrumentation_handle_event,
        prepare_agent_invocation_trace,
    };
    use adam_protocol::action_types::{RuntimeActionResult, SubagentResult};
    use adam_protocol::message::create_action_result_event;
    use adam_protocol::{ActionsRequestedData, StreamEventBody};

    let sampler = RecordingSampler::default();
    let ctx = share(ContextContainer::new());
    let scope = scope_json("session-workflow", "turn-1", None, true);
    let runtime = create_runtime(Options {
        sampler: Some(sampler.clone()),
        ..context_store_options()
    });
    let noop: adam_harness::types::HandleEventFn = Arc::new(|_, _| Box::pin(async { Ok(()) }));
    let handle_input = |get_attempt_scope| CreateInstrumentationHandleEventInput {
        agent_name: None,
        channel_kind: None,
        channel_audience: None,
        ctx: ctx.clone(),
        environment: ConversationEnvironment::Production,
        get_attempt_scope,
        handle_event: Some(noop.clone()),
        hooks: Some(runtime.hooks.clone()),
        parent_lineage: None,
        parent_trace_context: None,
        root_session_id: None,
        schedule_id: None,
        session_id: "session-workflow".into(),
        title: None,
        turn_id: None,
    };

    let settled = scoped(ctx.clone(), async {
        publish_turn_started(
            &runtime.hooks,
            "session-workflow",
            "turn-1",
            0,
            TurnStart::default(),
        )
        .await;
        start_attempt(&runtime.hooks, &scope).await;

        let tools: adam_harness::types::HarnessToolMap = [
            ("coordinate".to_string(), workflow_tool("coordinate", "Coordinate research.")),
            ("wait".to_string(), workflow_tool("wait", "Wait durably.")),
        ]
        .into_iter()
        .collect();
        let projections: Vec<_> = [
            json!({ "input": { "query": "review" }, "toolCallId": "workflow", "toolName": "coordinate" }),
            json!({ "input": { "delay": "1m" }, "toolCallId": "wait", "toolName": "wait" }),
        ]
        .into_iter()
        .map(|call| {
            let call: StepToolCall = serde_json::from_value(call).expect("tool call");
            create_presented_runtime_action_request_from_tool_call(&call, &tools)
                .expect("projects")
        })
        .collect();
        assert!(
            projections
                .iter()
                .all(|projection| projection.action.is_workflow_tool_action())
        );

        let attempt_scope: adam_instrumentation::lifecycle::InstrumentationAttemptScope =
            serde_json::from_value(scope.clone()).unwrap();
        let handle_event = create_instrumentation_handle_event(handle_input(Some(Arc::new(
            move || {
                Some(ActiveAttempt {
                    scope: attempt_scope.clone(),
                    runtime_context: Default::default(),
                })
            },
        ))))
        .expect("hooks wrap the handler");
        handle_event(
            StreamEventBody::ActionsRequested(ActionsRequestedData {
                actions: projections.into_iter().map(|p| p.action).collect(),
                presentation: None,
                sequence: 0,
                step_index: 0,
                turn_id: "turn-1".into(),
            }),
            None,
        )
        .await
        .expect("handled");

        let serialized = serialize_context(&ctx.lock()).expect("serialize context");
        let session_state = json!({
            "eve.workflowTool": {
                "version": 3,
                "runs": [{
                    "callId": "workflow",
                    "toolName": "coordinate",
                    "lifetime": "turn",
                    "origin": { "turnId": "turn-1", "stepIndex": 0 },
                    "address": { "runId": "workflow-run", "hookToken": "workflow-hook" },
                }],
            },
        });
        let nested = prepare_agent_invocation_trace(PrepareAgentInvocationTraceInput {
            conversation: None,
            invocation: AgentInvocationIdentity {
                call_id: "workflow:child".into(),
                kind: adam_tracing::agent_trace_state::AgentInvocationKind::SubagentCall,
                name: "research".into(),
            },
            owner_id: "workflow-run",
            serialized_context: &serialized,
            session_id: "session-workflow",
            session_state: session_state.as_object(),
            start_time_ms: 2.0,
            task_id: None,
            turn_id: "turn-1",
        });
        let failure: SubagentResult = serde_json::from_value(json!({
            "callId": "workflow:child",
            "isError": true,
            "kind": "subagent-result",
            "origin": "dispatch",
            "output": "unavailable",
            "subagentName": "research",
        }))
        .expect("subagent result");
        nested.fail(&failure, now_ms() as f64)
    })
    .await;

    let restored = share(
        deserialize_context(settled)
            .await
            .expect("restored context"),
    );
    scoped(restored.clone(), async {
        let terminal = create_instrumentation_handle_event(CreateInstrumentationHandleEventInput {
            ctx: restored.clone(),
            ..handle_input(None)
        })
        .expect("hooks wrap the handler");
        for (call_id, tool_name) in [("workflow", "coordinate"), ("wait", "wait")] {
            let result: RuntimeActionResult = serde_json::from_value(json!({
                "callId": call_id,
                "kind": "tool-result",
                "output": { "done": true },
                "toolName": tool_name,
            }))
            .expect("tool result");
            terminal(
                create_action_result_event(None, false, result, 0, 0, "turn-1"),
                None,
            )
            .await
            .expect("handled");
        }
        complete_attempt(&runtime.hooks, &scope).await;
        complete_turn(&runtime.hooks, "session-workflow", "turn-1").await;
    })
    .await;

    let spans = runtime.spans();
    let workflow = by_name(&spans, "invoke_workflow coordinate")[0];
    let wait = spans
        .iter()
        .find(|span| attr(span, "agent.action.call_id") == Some(json!("wait")))
        .expect("wait action");
    assert_eq!(
        attr(workflow, "gen_ai.operation.name"),
        Some(json!("invoke_workflow"))
    );
    assert_eq!(
        attr(workflow, "gen_ai.workflow.name"),
        Some(json!("coordinate"))
    );
    assert_eq!(wait.name, "agent.action");
    assert_eq!(attr(wait, "gen_ai.operation.name"), None);
    let sampled = sampler.0.lock();
    let (name, attributes) = sampled
        .iter()
        .find(|(_, attributes)| {
            attributes.iter().any(|kv| {
                kv.key.as_str() == "agent.action.call_id" && kv.value.as_str() == "workflow"
            })
        })
        .expect("the workflow action was sampled");
    assert_eq!(name, "agent.action");
    let sampled_attr = |key: &str| {
        attributes
            .iter()
            .find(|kv| kv.key.as_str() == key)
            .map(|kv| kv.value.to_string())
    };
    assert_eq!(
        sampled_attr("gen_ai.operation.name").as_deref(),
        Some("invoke_workflow")
    );
    assert_eq!(
        sampled_attr("gen_ai.workflow.name").as_deref(),
        Some("coordinate")
    );
}
