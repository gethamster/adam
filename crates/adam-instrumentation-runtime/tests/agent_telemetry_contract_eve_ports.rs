//! 1:1 ports of eve's `tracing/agent-telemetry-contract.integration.test.ts`.
//!
//! **Crate placement.** The `docs/TEST-PARITY.md` row names `adam-tracing`, but every symbol this
//! test drives beyond bare OTel plumbing (`ContextAgentTraceStateStore`,
//! `bind_instrumentation_runtime`, `prepare_agent_invocation_trace`/`flush_agent_invocation_traces`/
//! `settle_agent_invocation_trace`, `initialize_session_instrumentation`, channel-delivery
//! instrumentation) lives in this crate, which depends on `adam-tracing` -- not the other way
//! around. `adam-tracing`'s own `Cargo.toml` has no dependency on any of those, and
//! `cargo xtask check-deps` enforces that direction, so the port lives here instead.
//!
//! **`preparePreamble`/`instrumentChannelDelivery`.** eve's `binding.preparePreamble` is
//! [`ExecutionInstrumentation::prepare_preamble`] directly. eve's `instrumentChannelDelivery` has
//! no single adam equivalent: its start branch is [`ExecutionInstrumentation::start_channel_deliveries`]
//! and its terminal branch is the free function
//! [`adam_instrumentation::channel_delivery::settle_channel_deliveries`]. `turn_step.rs` now calls
//! both (through `HarnessInstrumentation::prepare_preamble`/`start_channel_deliveries`, see
//! `crates/adam-instrumentation-runtime/src/harness_instrumentation.rs`); this test composes the
//! same two functions directly to exercise the OTel/telemetry contract in isolation.
//!
//! **OTLP round trip.** eve serializes the exported spans through
//! `@opentelemetry/otlp-transformer`'s `JsonTraceSerializer` and re-parses them with
//! `parseLocalTraceSegment` before asserting. adam's `parse_local_trace_segment` reads a
//! completely different wire shape -- adam's own local-trace-spool JSON, written to disk by
//! [`adam_tracing::local_trace_span_processor::LocalTraceSpanProcessor`], not OTLP JSON (see that
//! module's doc comment) -- and that schema does not even carry span links, which the forest
//! assertion below needs. So, exactly like every other port in
//! `agent_otel_provider_eve_ports.rs`, these cases assert directly against the exported
//! `SpanData` (the same data an OTLP serializer would read from) instead of reserializing through
//! JSON.
//!
//! **Not ported.** `summarizeLocalTrace`'s `buildConversationItems`/`items.find(kind==="assistant")`
//! sub-assertion in "round-trips the normalized %s v4 trace forest through OTLP" is dropped:
//! `build_conversation_items` lives in `adam-tui`, which cannot be a dependency of this crate (same
//! DAG rule as above). `summarize_local_trace` itself lives only in `adam-cli`; this port inlines
//! the small token-usage aggregation the case needs directly over the exported spans.
//!
//! **Parity fix.** "preserves the settlement context when invocation materialization fails" existed
//! because a failing `flushSettledInvocations` must not break settlement. Before this port,
//! [`adam_instrumentation_runtime::agent_invocation_terminal::flush_agent_invocation_traces`]
//! awaited the flush future with no failure handling at all -- unlike the adjacent
//! `deserialize_context`/`serialize_context` branches in the same function, which already fall back
//! to the untouched serialized context on error. A panicking flush closure would have unwound
//! straight through `flush_agent_invocation_traces`. The fix wraps the flush future in
//! `catch_unwind` and falls back the same way; eve's `throw`/`reject` duality collapses to one Rust
//! case (a closure whose future panics), since `FlushFn` is infallible and has no `Result` to
//! reject.

#![allow(clippy::disallowed_methods)]

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_context::ContextReaderExt;
use adam_context::container::{ContextContainer, SharedContext, scoped, share};
use adam_context::keys::{
    ACTIVE_CHANNEL_DELIVERIES_KEY, AUTH_KEY, CHANNEL_INSTRUMENTATION_KEY, CONVERSATION_CONTEXT_KEY,
    CONVERSATION_ID_KEY, ChannelInstrumentationProjection, INITIATOR_AUTH_KEY,
    PARENT_TRACE_CONTEXT_KEY, SESSION_TRACE_SEED_KEY,
};
use adam_context::serialize::{deserialize_context, serialize_context};
use adam_instrumentation::channel_delivery::{ChannelDeliveryMetadata, settle_channel_deliveries};
use adam_instrumentation::dispatch::{
    CreateInstrumentationHooksOptions, InstrumentationHooks, create_instrumentation_hooks,
};
use adam_instrumentation::lifecycle::{
    InstrumentationChannelDeliveryOutcome, InstrumentationEvent, action_idempotency_key,
};
use adam_instrumentation::trace_policy::TraceCaptureContext;
use adam_instrumentation_runtime::agent_invocation_coordinator::{
    AgentInvocationIdentity, PrepareAgentInvocationTraceInput, prepare_agent_invocation_trace,
};
use adam_instrumentation_runtime::agent_invocation_terminal::{
    flush_agent_invocation_traces, settle_agent_invocation_trace,
};
use adam_instrumentation_runtime::agent_trace_context_store::ContextAgentTraceStateStore;
use adam_instrumentation_runtime::runtime::{
    BoundInstrumentationSession, ExecutionInstrumentation, FlushFn, InstrumentationRuntime,
};
use adam_instrumentation_runtime::{
    AgentOtelInstrumentationInput, bind_instrumentation_runtime, create_agent_otel_instrumentation,
    initialize_session_instrumentation, register_instrumentation_runtime,
    reset_instrumentation_runtime,
};
use adam_protocol::action_types::SubagentChildResult;
use adam_protocol::conversation::{
    ConversationChannel, ConversationContext, ConversationEnvironment, InstrumentationChannelKind,
};
use adam_protocol::instrumentation::{ForwardedTraceAssertion, TraceContentCeiling};
use adam_protocol::message::RuntimeTraceContext;
use adam_protocol::session::SessionTraceContext;
use adam_protocol::{ChannelAudience, JsonObject, RunMode};
use adam_tracing::agent_span_contract::{AgentSpanRecord, is_agent_activation_span};
use adam_tracing::agent_span_id_generator::AgentSpanIdGenerator;
use adam_tracing::agent_trace_state::{AgentInvocationKind, AgentTraceStateStore};
use adam_tracing::content_span_processor::content_filtering_processor;
use adam_tracing::span_export_policy::{SpanExportDecision, SpanExportPolicy};
use opentelemetry::trace::{SpanId, Status, TraceId, TracerProvider as _};
use opentelemetry_sdk::trace::{
    IdGenerator, InMemorySpanExporter, SdkTracerProvider, SimpleSpanProcessor, SpanData,
    SpanProcessor,
};
use serde_json::{Value, json};

static GLOBAL_RUNTIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

// --- runtime harness (`createRuntime`) -------------------------------------------------------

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

/// `contentFilteringProcessor(new SimpleSpanProcessor(metadata), { span: () => ({ redact: true,
/// inputs: true, outputs: true }) })`.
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

struct TestRuntime {
    exporter: InMemorySpanExporter,
    metadata: InMemorySpanExporter,
    provider: SdkTracerProvider,
    id_generator: Arc<AgentSpanIdGenerator>,
    runtime: Arc<InstrumentationRuntime>,
    provider_flushes: Arc<AtomicUsize>,
}

impl TestRuntime {
    fn hooks_for(&self, agent_name: &str, audience: ChannelAudience) -> InstrumentationHooks {
        self.runtime
            .hooks
            .for_trace(trace_context(agent_name, audience), Default::default())
            .expect("root hooks bind")
    }

    async fn force_flush(&self) {
        (self.runtime.force_flush)().await;
    }

    async fn shutdown(&self) {
        (self.runtime.shutdown)().await;
    }

    fn spans(&self) -> Vec<SpanData> {
        self.provider.force_flush().expect("flush");
        self.exporter.get_finished_spans().expect("spans")
    }

    fn metadata_spans(&self) -> Vec<SpanData> {
        self.metadata.get_finished_spans().expect("spans")
    }
}

fn trace_context(agent_name: &str, audience: ChannelAudience) -> TraceCaptureContext {
    TraceCaptureContext {
        agent_name: agent_name.to_string(),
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

fn create_runtime() -> TestRuntime {
    let exporter = InMemorySpanExporter::default();
    let (metadata, redacted) = redacting_metadata();
    let id_generator = Arc::new(AgentSpanIdGenerator::new());
    let provider = SdkTracerProvider::builder()
        .with_id_generator(SharedIds(id_generator.clone()))
        .with_span_processor(SimpleSpanProcessor::new(exporter.clone()))
        .with_span_processor(ArcProcessor(redacted))
        .build();
    let tracer = provider.tracer("eve.agent");
    let otel = create_agent_otel_instrumentation(AgentOtelInstrumentationInput {
        environment: ConversationEnvironment::Production,
        record_inputs: true,
        record_outputs: true,
        framework_version: "test".into(),
        id_generator: id_generator.clone(),
        samples_trace: None,
        state_store: Arc::new(ContextAgentTraceStateStore::new()),
        tracer,
        // eve's `createRuntime()` leaves `tracePolicy` unset, so `resolveTracePolicy` falls back to
        // audience-aware recording; forcing `Emit{true,true}` here (as an earlier draft of this
        // harness did) made `allocate_session_trace_seed`'s `local_decision()` ignore the
        // conversation's audience entirely, which silently defeated the
        // "bounds public-channel principal IDs by origin ... and ceiling" case below (a
        // Private-origin forwarded trace no longer got its ceiling intersected against a
        // Private-audience local decision, so ids leaked through).
        trace_policy: None,
    });
    let hooks = create_instrumentation_hooks(
        vec![otel.hook.clone()].into(),
        CreateInstrumentationHooksOptions::default(),
    );
    let provider_flushes = Arc::new(AtomicUsize::new(0));
    let force_flush: FlushFn = {
        let flush = otel.flush_settled_invocations.clone();
        let provider = provider.clone();
        let counter = provider_flushes.clone();
        Arc::new(move || {
            let flush = flush.clone();
            let provider = provider.clone();
            let counter = counter.clone();
            Box::pin(async move {
                flush().await;
                counter.fetch_add(1, Ordering::SeqCst);
                let _ = provider.force_flush();
            })
        })
    };
    let shutdown: FlushFn = {
        let provider = provider.clone();
        Arc::new(move || {
            let provider = provider.clone();
            Box::pin(async move {
                let _ = provider.shutdown();
            })
        })
    };
    let runtime = Arc::new(InstrumentationRuntime::new(
        Some(otel.flush_settled_invocations.clone()),
        force_flush,
        hooks,
        Some(id_generator.clone()),
        false,
        true,
        Some(otel.prepare_session_trace.clone()),
        Some(otel.prepare_turn_trace.clone()),
        Some(adam_tracing::otel_declaration::OtelHarnessSettings {
            function_id: None,
            trace_channel_requests: false,
            trace_policy: None,
            record_inputs: true,
            record_outputs: true,
        }),
        Vec::new(),
        otel.run_in_context.clone(),
        None,
        shutdown,
    ));
    TestRuntime {
        exporter,
        metadata,
        provider,
        id_generator,
        runtime,
        provider_flushes,
    }
}

// --- context helpers (`contextFor`, `scopeFor`) ----------------------------------------------

fn auth_value(principal_id: &str, principal_type: &str, authenticator: &str) -> Value {
    json!({
        "attributes": { "secret": "auth-only-secret" },
        "authenticator": authenticator,
        "principalId": principal_id,
        "principalType": principal_type,
    })
}

/// `contextFor`.
fn context_for(audience: ChannelAudience) -> SharedContext {
    let mut ctx = ContextContainer::new();
    ctx.set(
        &CHANNEL_INSTRUMENTATION_KEY,
        ChannelInstrumentationProjection {
            channel_type: None,
            kind: "http".into(),
            metadata: JsonObject::new(),
        },
    );
    ctx.set(
        &CONVERSATION_CONTEXT_KEY,
        ConversationContext {
            audience,
            channel: ConversationChannel {
                kind: InstrumentationChannelKind::normalize(Some("http")),
                name: None,
            },
            environment: ConversationEnvironment::Production,
            mode: RunMode::Conversation,
            principal_type: "anonymous".into(),
        },
    );
    ctx.set(
        &AUTH_KEY,
        serde_json::from_value(auth_value("current-user", "service", "api-key")).unwrap(),
    );
    ctx.set(
        &INITIATOR_AUTH_KEY,
        serde_json::from_value(auth_value("initiator-user", "user", "oidc")).unwrap(),
    );
    share(ctx)
}

fn bound_session(
    agent_name: &str,
    root_session_id: &str,
    session_id: &str,
) -> BoundInstrumentationSession {
    BoundInstrumentationSession {
        agent_name: agent_name.into(),
        root_session_id: root_session_id.into(),
        session_id: session_id.into(),
    }
}

// --- event publishing (`hooks.publish`) --------------------------------------------------------

async fn publish(hooks: &InstrumentationHooks, event: Value) {
    let event: InstrumentationEvent = serde_json::from_value(event.clone())
        .unwrap_or_else(|error| panic!("eve event {event}: {error}"));
    hooks.publish(event).await;
}

fn turn_key(session_id: &str, turn_id: &str) -> String {
    adam_instrumentation::lifecycle::turn_idempotency_key(session_id, turn_id)
}

fn session_key(session_id: &str) -> String {
    adam_instrumentation::lifecycle::session_idempotency_key(session_id)
}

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

// --- span helpers -------------------------------------------------------------------------------

fn attr(span: &SpanData, key: &str) -> Option<Value> {
    span.attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .map(|kv| match &kv.value {
            opentelemetry::Value::Bool(value) => json!(value),
            opentelemetry::Value::I64(value) => json!(value),
            opentelemetry::Value::F64(value) => json!(value),
            opentelemetry::Value::String(value) => json!(value.as_str()),
            other => json!(other.to_string()),
        })
}

fn attr_str(span: &SpanData, key: &str) -> Option<String> {
    attr(span, key).and_then(|value| value.as_str().map(str::to_string))
}

fn has_parent(span: &SpanData) -> bool {
    span.parent_span_id != SpanId::INVALID
}

fn is_agent_turn_span(span: &SpanData) -> bool {
    is_agent_activation_span(&AgentSpanRecord {
        name: span.name.to_string(),
        gen_ai_operation_name: attr_str(span, "gen_ai.operation.name"),
        agent_invocation_role: attr_str(span, "agent.invocation.role"),
        agent_turn_id: attr_str(span, "agent.turn.id"),
        gen_ai_conversation_id: attr_str(span, "gen_ai.conversation.id"),
    })
}

/// A debug dump of a span set's non-structural content, for "does not leak a secret" assertions
/// (eve's decoded OTLP JSON bytes).
fn dump(spans: &[SpanData]) -> String {
    format!(
        "{:?}",
        spans
            .iter()
            .map(|span| (&span.attributes, &span.status, &span.events))
            .collect::<Vec<_>>()
    )
}

// --- forest reconstruction (`normalizeTraceForest`, `spanLabel`) -------------------------------

fn normalize_trace_forest(spans: &[SpanData]) -> Vec<String> {
    let roots: Vec<&SpanData> = spans
        .iter()
        .filter(|span| !has_parent(span) && span.name.starts_with("invoke_agent "))
        .collect();
    let alias_of = |root: &SpanData| -> String {
        let agent_name = attr_str(root, "agent.name").unwrap_or_else(|| {
            root.name
                .strip_prefix("invoke_agent ")
                .unwrap_or(&root.name)
                .to_string()
        });
        let turn_id = attr_str(root, "agent.turn.id").unwrap_or_else(|| "unknown".to_string());
        format!("{agent_name}:{turn_id}")
    };
    let aliases: HashMap<TraceId, String> = roots
        .iter()
        .map(|root| (root.span_context.trace_id(), alias_of(root)))
        .collect();
    let mut causal_parents: HashMap<TraceId, TraceId> = HashMap::new();
    for span in spans {
        for link in span.links.iter() {
            let is_dispatch = link.attributes.iter().any(|kv| {
                kv.key.as_str() == "eve.link.type" && kv.value.as_str() == "agent.dispatch"
            });
            if is_dispatch && aliases.contains_key(&link.span_context.trace_id()) {
                causal_parents.insert(span.span_context.trace_id(), link.span_context.trace_id());
            }
        }
    }
    let by_identity: HashMap<(TraceId, SpanId), &SpanData> = spans
        .iter()
        .map(|span| {
            (
                (span.span_context.trace_id(), span.span_context.span_id()),
                span,
            )
        })
        .collect();
    let mut children: HashMap<(TraceId, SpanId), Vec<&SpanData>> = HashMap::new();
    for span in spans {
        if has_parent(span) {
            children
                .entry((span.span_context.trace_id(), span.parent_span_id))
                .or_default()
                .push(span);
        }
    }
    let conversation_ids: BTreeSet<String> = roots
        .iter()
        .filter_map(|root| attr_str(root, "gen_ai.conversation.id"))
        .collect();
    let mut lines = vec![if conversation_ids.len() == 1 {
        format!("conversation {}", conversation_ids.iter().next().unwrap())
    } else {
        "conversation mixed".to_string()
    }];
    let mut sorted_roots = roots.clone();
    sorted_roots.sort_by(|left, right| {
        let left_id = left.span_context.trace_id();
        let right_id = right.span_context.trace_id();
        if causal_parents.get(&left_id) == Some(&right_id) {
            return std::cmp::Ordering::Greater;
        }
        if causal_parents.get(&right_id) == Some(&left_id) {
            return std::cmp::Ordering::Less;
        }
        let left_sequence = attr(left, "agent.turn.sequence")
            .and_then(|value| value.as_i64())
            .unwrap_or(0);
        let right_sequence = attr(right, "agent.turn.sequence")
            .and_then(|value| value.as_i64())
            .unwrap_or(0);
        left_sequence
            .cmp(&right_sequence)
            .then_with(|| aliases[&left_id].cmp(&aliases[&right_id]))
    });
    for root in &sorted_roots {
        let trace_id = root.span_context.trace_id();
        let alias = &aliases[&trace_id];
        let outcome = attr_str(root, "agent.turn.outcome").unwrap_or_else(|| "unknown".to_string());
        let channel_kind = attr_str(root, "agent.channel.kind");
        let channel_name = attr_str(root, "agent.channel.name");
        let delivery_id = attr_str(root, "agent.channel.delivery.id");
        let suffix = match (channel_kind, channel_name, delivery_id) {
            (Some(kind), Some(name), Some(delivery)) => {
                format!(" channel={kind}:{name} delivery={delivery}")
            }
            _ => String::new(),
        };
        lines.push(format!("trace {alias} outcome={outcome}{suffix}"));
        let mut link_lines: Vec<String> = spans
            .iter()
            .filter(|span| span.span_context.trace_id() == trace_id)
            .flat_map(|span| {
                span.links.iter().map(|link| {
                    let target = by_identity
                        .get(&(link.span_context.trace_id(), link.span_context.span_id()));
                    let kind = link
                        .attributes
                        .iter()
                        .find(|kv| kv.key.as_str() == "eve.link.type")
                        .map(|kv| kv.value.as_str().to_string())
                        .unwrap_or_else(|| "unknown".to_string());
                    match target {
                        None => format!("  invoked from external via {kind}"),
                        Some(target) => format!(
                            "  invoked from {}/{} via {kind}",
                            aliases
                                .get(&target.span_context.trace_id())
                                .cloned()
                                .unwrap_or_default(),
                            span_label(target)
                        ),
                    }
                })
            })
            .collect();
        link_lines.sort();
        lines.extend(link_lines);
        append_tree(root, 1, &children, &mut lines);
    }
    lines
}

fn append_tree<'a>(
    span: &'a SpanData,
    depth: usize,
    children: &HashMap<(TraceId, SpanId), Vec<&'a SpanData>>,
    lines: &mut Vec<String>,
) {
    lines.push(format!("{}{}", "  ".repeat(depth), span_label(span)));
    let mut kids = children
        .get(&(span.span_context.trace_id(), span.span_context.span_id()))
        .cloned()
        .unwrap_or_default();
    kids.sort_by_key(|child| span_label(child));
    for child in kids {
        append_tree(child, depth + 1, children, lines);
    }
}

fn span_label(span: &SpanData) -> String {
    if attr_str(span, "gen_ai.operation.name").as_deref() == Some("invoke_workflow") {
        return span.name.to_string();
    }
    if span.name.as_ref() == "agent.action" {
        let role = if attr_str(span, "agent.invocation.role").as_deref() == Some("caller") {
            " role=caller"
        } else {
            ""
        };
        let name = attr_str(span, "agent.action.name").unwrap_or_default();
        return format!("agent.action {name}{role}");
    }
    if span.name.as_ref() == "agent.approval" {
        let outcome = attr_str(span, "agent.approval.outcome").unwrap_or_default();
        return format!("agent.approval {outcome}");
    }
    span.name.to_string()
}

/// A minimal stand-in for eve's `summarizeLocalTrace`, which has no adam port to depend on (it
/// lives in `adam-cli`, unreachable from this crate): sums the usage attributes the OTel provider
/// already stamps on every span in one trace.
/// Mirrors eve's `summarizeLocalTrace`: only `agent.step` spans contribute usage, since model
/// spans repeat the same counters and double-counting them would inflate the totals.
fn summarize_trace_usage(spans: &[SpanData], trace_id: TraceId) -> (u64, u64, u64, u64) {
    let mut totals = (0u64, 0u64, 0u64, 0u64);
    for span in spans.iter().filter(|span| {
        span.span_context.trace_id() == trace_id && span.name.as_ref() == "agent.step"
    }) {
        totals.0 += attr(span, "agent.usage.input_tokens")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        totals.1 += attr(span, "agent.usage.output_tokens")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        totals.2 += attr(span, "agent.usage.cache_read_tokens")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        totals.3 += attr(span, "agent.usage.cache_write_tokens")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
    }
    totals
}

// --- cases ---------------------------------------------------------------------------------

#[tokio::test]
async fn flushes_1000_settled_invocations_without_closing_the_session_or_retaining_their_errors() {
    let _serial = GLOBAL_RUNTIME.lock().await;
    reset_instrumentation_runtime();
    let runtime = create_runtime();
    register_instrumentation_runtime(runtime.runtime.clone());
    let ctx = context_for(ChannelAudience::Public);
    let store = ContextAgentTraceStateStore::new();
    let count = 1000usize;
    let mut serialized = scoped(ctx.clone(), async {
        serialize_context(&ctx.lock()).unwrap()
    })
    .await;
    for index in 0..count {
        let call_id = format!("nested-{index}");
        let restored = share(deserialize_context(serialized.clone()).await.unwrap());
        scoped(restored.clone(), async {
            store
                .set_invocation(
                    &action_idempotency_key("parent", "turn_0", &call_id),
                    adam_tracing::agent_trace_state::AgentInvocationTraceState {
                        attempt_index: 0,
                        call_id: call_id.clone(),
                        channel_audience: Some(ChannelAudience::Public),
                        kind: AgentInvocationKind::SubagentCall,
                        name: "child".into(),
                        parent: RuntimeTraceContext {
                            is_remote: None,
                            span_id: "1".repeat(16),
                            trace_flags: 1,
                            trace_id: "2".repeat(32),
                        },
                        parent_action_call_id: "outer".into(),
                        record_outputs: Some(true),
                        root_session_id: "parent".into(),
                        session_id: "parent".into(),
                        span_id: runtime.id_generator.derive_span_id(&call_id),
                        start_time_ms: 1.0,
                        step_index: 0,
                        terminal: Some(adam_tracing::agent_trace_state::AgentActionTraceTerminalState {
                            accepted_at_ms: Some(2.0),
                            error: Some(json!({
                                "name": "Error",
                                "message": format!("private {}", "x".repeat(16384)),
                            })),
                            outcome: if index % 2 == 0 {
                                adam_instrumentation::lifecycle::InstrumentationActionOutcome::Failed
                            } else {
                                adam_instrumentation::lifecycle::InstrumentationActionOutcome::Cancelled
                            },
                            usage: None,
                        }),
                        turn_id: "turn_0".into(),
                    },
                )
                .await;
        })
        .await;
        let with_invocation = serialize_context(&restored.lock()).unwrap();
        let flushed = flush_agent_invocation_traces(&with_invocation).await;
        assert!(
            !serde_json::to_string(&flushed)
                .unwrap()
                .contains("private "),
            "flushed context must not retain the bounded error text"
        );
        serialized = flushed;
        let restored = share(deserialize_context(serialized.clone()).await.unwrap());
        let invocations = scoped(restored.clone(), async {
            ContextAgentTraceStateStore::new()
                .find_invocations(Some("parent"), None, None)
                .await
        })
        .await;
        assert!(invocations.is_empty(), "invocation {index} still parked");
    }
    let exported = runtime.spans();
    assert_eq!(exported.len(), count);
    for span in &exported {
        let expected = if attr_str(span, "agent.action.outcome").as_deref() == Some("failed") {
            Status::Error {
                description: Default::default(),
            }
        } else {
            Status::Unset
        };
        assert_eq!(
            matches!(span.status, Status::Error { .. }),
            matches!(expected, Status::Error { .. }),
            "{:?}",
            span.status
        );
    }
    let flushed_again = flush_agent_invocation_traces(&serialized).await;
    let exported_again = runtime.spans();
    assert_eq!(exported_again.len(), count);
    let _ = flushed_again;
    assert_eq!(runtime.provider_flushes.load(Ordering::SeqCst), 0);
    runtime.shutdown().await;
    reset_instrumentation_runtime();
}

#[tokio::test]
async fn preserves_the_settlement_context_when_invocation_materialization_fails() {
    let _serial = GLOBAL_RUNTIME.lock().await;
    reset_instrumentation_runtime();
    let flush_calls = Arc::new(AtomicUsize::new(0));
    let calls = flush_calls.clone();
    let panicking_flush: FlushFn = Arc::new(move || {
        calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { panic!("Span processor unavailable") })
    });
    let runtime = Arc::new(InstrumentationRuntime::new(
        Some(panicking_flush),
        Arc::new(|| Box::pin(async {})),
        create_instrumentation_hooks(vec![].into(), CreateInstrumentationHooksOptions::default()),
        None,
        false,
        false,
        None,
        None,
        None,
        Vec::new(),
        Arc::new(adam_instrumentation_runtime::runtime::NoInstrumentationContextRunner),
        None,
        Arc::new(|| Box::pin(async {})),
    ));
    register_instrumentation_runtime(runtime);
    let mut serialized_context = JsonObject::new();
    serialized_context.insert(
        adam_tracing::agent_trace_context_codec::AGENT_TRACE_CONTEXT_KEY.to_string(),
        json!({}),
    );
    let flushed = flush_agent_invocation_traces(&serialized_context).await;
    assert_eq!(flushed, serialized_context);
    assert_eq!(flush_calls.load(Ordering::SeqCst), 1);
    reset_instrumentation_runtime();
}

#[tokio::test]
async fn only_marks_unfinished_invocations_as_errors_on_session_transitions() {
    for event_type in ["session.completed", "session.failed"] {
        let _serial = GLOBAL_RUNTIME.lock().await;
        reset_instrumentation_runtime();
        let runtime = create_runtime();
        register_instrumentation_runtime(runtime.runtime.clone());
        let ctx = context_for(ChannelAudience::Public);
        let hooks = runtime.hooks_for("parent", ChannelAudience::Public);
        scoped(ctx.clone(), async {
            let store = ContextAgentTraceStateStore::new();
            store
                .set_invocation(
                    &action_idempotency_key("parent", "turn_0", "nested"),
                    adam_tracing::agent_trace_state::AgentInvocationTraceState {
                        attempt_index: 0,
                        call_id: "nested".into(),
                        channel_audience: None,
                        kind: AgentInvocationKind::SubagentCall,
                        name: "child".into(),
                        parent: RuntimeTraceContext {
                            is_remote: None,
                            span_id: "1".repeat(16),
                            trace_flags: 1,
                            trace_id: "2".repeat(32),
                        },
                        parent_action_call_id: "outer".into(),
                        record_outputs: None,
                        root_session_id: "parent".into(),
                        session_id: "parent".into(),
                        span_id: "3".repeat(16),
                        start_time_ms: 1.0,
                        step_index: 0,
                        terminal: None,
                        turn_id: "turn_0".into(),
                    },
                )
                .await;
            publish(
                &hooks,
                json!({
                    "error": { "name": "Error", "message": "private failure" },
                    "idempotencyKey": session_key("parent"),
                    "sessionId": "parent",
                    "type": event_type,
                }),
            )
            .await;
            let invocations = ContextAgentTraceStateStore::new()
                .find_invocations(Some("parent"), None, None)
                .await;
            assert_eq!(invocations, vec![], "{event_type}");
        })
        .await;
        let spans = runtime.spans();
        let span = &spans[0];
        let expected_outcome = if event_type == "session.failed" {
            "failed"
        } else {
            "abandoned"
        };
        assert_eq!(
            attr_str(span, "agent.action.outcome").as_deref(),
            Some(expected_outcome),
            "{event_type}"
        );
        assert_eq!(
            matches!(span.status, Status::Error { .. }),
            event_type == "session.failed",
            "{event_type}: {:?}",
            span.status
        );
        runtime.shutdown().await;
        reset_instrumentation_runtime();
    }
}

async fn dispatch_channel(
    execution: &ExecutionInstrumentation,
    hooks: &InstrumentationHooks,
    ctx: &SharedContext,
    conversation: TraceCaptureContext,
    turn_id: &str,
    sequence: u64,
    delivery_id: &str,
) {
    let _ = hooks;
    execution
        .start_channel_deliveries(
            turn_id,
            sequence,
            &[ChannelDeliveryMetadata {
                delivery_id: delivery_id.into(),
                channel_kind: "http".into(),
                channel_name: "web".into(),
                request_id: None,
                request_trace_context: None,
                payload: Some(
                    adam_instrumentation::channel_delivery::ChannelDeliveryPayload {
                        message: Some(json!({ "message": "private input" })),
                        ..Default::default()
                    },
                ),
            }],
        )
        .await;
    let _ = (ctx, conversation);
}

async fn settle_channel(
    execution: &ExecutionInstrumentation,
    hooks: &InstrumentationHooks,
    ctx: &SharedContext,
    conversation: TraceCaptureContext,
    include_turn: bool,
    outcome: InstrumentationChannelDeliveryOutcome,
    error: Option<Value>,
) {
    let _ = execution;
    let active = {
        let guard = ctx.lock();
        guard
            .get(&ACTIVE_CHANNEL_DELIVERIES_KEY)
            .cloned()
            .unwrap_or_default()
    };
    settle_channel_deliveries(
        hooks,
        &active,
        conversation,
        outcome,
        include_turn,
        error,
        None,
    )
    .await;
    ctx.lock().delete(&ACTIVE_CHANNEL_DELIVERIES_KEY);
}

#[tokio::test]
async fn round_trips_the_normalized_v4_trace_forest_through_otlp() {
    for audience in [ChannelAudience::Private, ChannelAudience::Public] {
        let _serial = GLOBAL_RUNTIME.lock().await;
        reset_instrumentation_runtime();
        let runtime = create_runtime();
        register_instrumentation_runtime(runtime.runtime.clone());

        let parent_ctx = context_for(audience);
        parent_ctx
            .lock()
            .set(&CONVERSATION_ID_KEY, "original-conversation".to_string());
        let parent_conversation = trace_context("parent", audience);
        let hooks = runtime.hooks_for("parent", audience);
        let action_key = action_idempotency_key("parent", "turn_0", "workflow");
        let operation =
            json!({ "modelId": "test", "operationId": "ai.streamText", "provider": "test" });
        let scope = json!({
            "attemptId": "parent:turn_0:0:0",
            "attemptIndex": 0,
            "channelAudience": if audience == ChannelAudience::Public { "public" } else { "private" },
            "functionId": "parent",
            "sessionId": "parent",
            "stepIndex": 0,
            "turnId": "turn_0",
        });
        let binding = bind_instrumentation_runtime(
            Some(runtime.runtime.clone()),
            &parent_ctx,
            bound_session("parent", "parent", "parent"),
        )
        .expect("bound");

        let dispatch = scoped(parent_ctx.clone(), async {
            binding.prepare_preamble(0, false, None, None).await;
            dispatch_channel(
                &binding,
                &hooks,
                &parent_ctx,
                parent_conversation.clone(),
                "turn_0",
                0,
                "delivery",
            )
            .await;
            binding
                .prepare_preamble(0, false, Some("turn_0".into()), None)
                .await;
            publish(
                &hooks,
                json!({ "idempotencyKey": "attempt:parent:turn_0:0:0", "operation": operation, "scope": scope, "type": "step.attempt.started" }),
            )
            .await;
            publish(
                &hooks,
                json!({
                    "callId": "workflow",
                    "idempotencyKey": action_key,
                    "input": { "secret": "private input" },
                    "isWorkflowTool": true,
                    "kind": "tool-call",
                    "name": "coordinate",
                    "scope": scope,
                    "type": "action.started",
                }),
            )
            .await;
            publish(
                &hooks,
                json!({
                    "callId": "workflow",
                    "idempotencyKey": "tool:parent:turn_0:0:0:workflow:0",
                    "input": { "secret": "private input" },
                    "scope": scope,
                    "toolName": "coordinate",
                    "type": "tool.call.started",
                }),
            )
            .await;
            let approval_key = adam_instrumentation::lifecycle::input_idempotency_key(
                "parent", "turn_0", "approval",
            );
            publish(
                &hooks,
                json!({
                    "action": { "callId": "workflow", "name": "coordinate" },
                    "idempotencyKey": approval_key,
                    "kind": "tool-approval",
                    "requestId": "approval",
                    "scope": scope,
                    "type": "input.requested",
                    "request": { "prompt": "private approval" },
                }),
            )
            .await;
            publish(
                &hooks,
                json!({
                    "idempotencyKey": approval_key,
                    "kind": "tool-approval",
                    "outcome": "approved",
                    "requestId": "approval",
                    "response": { "text": "private approval answer" },
                    "scope": scope,
                    "type": "input.resolved",
                }),
            )
            .await;
            let serialized_parent = serialize_context(&parent_ctx.lock()).unwrap();
            let mut session_state = JsonObject::new();
            session_state.insert(
                "eve.workflowTool".to_string(),
                json!({
                    "version": 3,
                    "runs": [{
                        "callId": "workflow",
                        "toolName": "coordinate",
                        "lifetime": "turn",
                        "origin": { "turnId": "turn-1", "stepIndex": 0 },
                        "address": { "runId": "workflow-run", "hookToken": "hook" },
                    }],
                }),
            );
            prepare_agent_invocation_trace(PrepareAgentInvocationTraceInput {
                conversation: Some(&parent_ctx.lock().get(&CONVERSATION_CONTEXT_KEY).unwrap().clone()),
                invocation: AgentInvocationIdentity {
                    call_id: "nested".into(),
                    kind: AgentInvocationKind::SubagentCall,
                    name: "child".into(),
                },
                owner_id: "workflow-run",
                serialized_context: &serialized_parent,
                session_id: "parent",
                session_state: Some(&session_state),
                start_time_ms: 2.0,
                task_id: None,
                turn_id: "turn_0",
            })
        })
        .await;

        let parent_ctx = share(
            deserialize_context(dispatch.serialized_context.clone())
                .await
                .unwrap(),
        );
        let child_ctx = context_for(audience);
        {
            let mut guard = child_ctx.lock();
            if let Some(conversation_id) = dispatch.dispatch.conversation_id.clone() {
                guard.set(&CONVERSATION_ID_KEY, conversation_id);
            }
            guard.set(
                &adam_context::keys::PARENT_SESSION_KEY,
                adam_protocol::session::SessionParent {
                    call_id: "nested".into(),
                    root_session_id: "parent".into(),
                    session_id: "parent".into(),
                    turn: adam_protocol::session::SessionTurn {
                        id: "turn_0".into(),
                        sequence: 0,
                    },
                },
            );
            if let Some(parent_trace) = dispatch.dispatch.parent_trace_context.clone() {
                guard.set(&PARENT_TRACE_CONTEXT_KEY, parent_trace.clone());
                guard.set(
                    &SESSION_TRACE_SEED_KEY,
                    SessionTraceContext {
                        decision: parent_trace.decision,
                        forwarded_trace_policy: parent_trace.forwarded_trace_policy,
                        span_id: runtime.id_generator.allocate_span_id(),
                        trace_flags: parent_trace.trace_flags,
                        trace_id: runtime.id_generator.generate_trace_id(),
                    },
                );
            }
        }
        let child_scope = json!({
            "attemptId": "child:turn_0:0:0",
            "attemptIndex": 0,
            "channelAudience": if audience == ChannelAudience::Public { "public" } else { "private" },
            "functionId": "child",
            "sessionId": "child",
            "stepIndex": 0,
            "turnId": "turn_0",
        });
        let child_hooks = runtime.hooks_for("child", audience);
        let child_binding = bind_instrumentation_runtime(
            Some(runtime.runtime.clone()),
            &child_ctx,
            bound_session("child", "parent", "child"),
        )
        .expect("bound");
        scoped(child_ctx.clone(), async {
            child_binding
                .prepare_preamble(0, false, Some("turn_0".into()), None)
                .await;
            publish(
                &child_hooks,
                json!({ "idempotencyKey": "attempt:child:turn_0:0:0", "operation": operation, "scope": child_scope, "type": "step.attempt.started" }),
            )
            .await;
            let model_key = "model:child:turn_0:0:0:0";
            publish(
                &child_hooks,
                json!({ "idempotencyKey": model_key, "model": { "modelId": "test", "provider": "test" }, "scope": child_scope, "type": "model.call.started" }),
            )
            .await;
            publish(
                &child_hooks,
                json!({
                    "idempotencyKey": model_key,
                    "content": [{ "type": "text", "text": "private reply" }],
                    "finishReason": "stop",
                    "scope": child_scope,
                    "type": "model.call.completed",
                    "usage": { "inputTokens": 10, "outputTokens": 5, "inputTokenDetails": { "cacheReadTokens": 4, "cacheWriteTokens": 2 } },
                }),
            )
            .await;
            publish(
                &child_hooks,
                json!({ "idempotencyKey": "attempt:child:turn_0:0:0", "scope": child_scope, "type": "step.attempt.completed" }),
            )
            .await;
            publish(
                &child_hooks,
                json!({ "idempotencyKey": turn_key("child", "turn_0"), "sessionId": "child", "turnId": "turn_0", "type": "turn.completed" }),
            )
            .await;
            publish(
                &child_hooks,
                json!({ "idempotencyKey": session_key("child"), "sessionId": "child", "turnId": "turn_0", "type": "session.waiting" }),
            )
            .await;
        })
        .await;

        let settlement: SubagentChildResult = serde_json::from_value(json!({
            "callId": "nested",
            "kind": "subagent-result",
            "origin": "child",
            "subagentName": "child",
            "output": "private reply",
            "outcome": {
                "kind": "terminal",
                "result": { "kind": "succeeded", "output": "private reply" },
                "usageDelta": { "inputTokens": 10, "outputTokens": 5, "cacheReadTokens": 4, "cacheWriteTokens": 2 },
            },
        }))
        .expect("subagent child result");
        let settled = settle_agent_invocation_trace(
            js_now(),
            &settlement,
            &serialize_context(&parent_ctx.lock()).unwrap(),
            "parent",
        );
        if audience == ChannelAudience::Private {
            assert!(
                !serde_json::to_string(&settled)
                    .unwrap()
                    .contains("private reply")
            );
        }
        let parent_ctx = share(deserialize_context(settled).await.unwrap());
        // `ExecutionInstrumentation` binds one context snapshot at construction (unlike eve's
        // `preparePreamble`/`instrumentChannelDelivery`, which read the ambient context per
        // call), so a binding taken before this context was replaced would silently operate on
        // the stale snapshot. A real harness rebinds per step for the same reason.
        let binding = bind_instrumentation_runtime(
            Some(runtime.runtime.clone()),
            &parent_ctx,
            bound_session("parent", "parent", "parent"),
        )
        .expect("bound");
        scoped(parent_ctx.clone(), async {
            runtime.force_flush().await;
            let caller_count = runtime
                .exporter
                .get_finished_spans()
                .unwrap()
                .iter()
                .filter(|span| attr_str(span, "agent.invocation.role").as_deref() == Some("caller"))
                .count();
            assert_eq!(caller_count, 1);
            let leftover = ContextAgentTraceStateStore::new()
                .find_invocations(Some("parent"), None, None)
                .await;
            assert!(leftover.is_empty());
            publish(
                &hooks,
                json!({
                    "idempotencyKey": "tool:parent:turn_0:0:0:workflow:0",
                    "output": { "type": "result", "output": "private output" },
                    "scope": scope,
                    "type": "tool.call.completed",
                }),
            )
            .await;
            publish(
                &hooks,
                json!({
                    "idempotencyKey": action_key,
                    "outcome": "completed",
                    "output": { "type": "result", "output": "private output" },
                    "scope": scope,
                    "type": "action.completed",
                }),
            )
            .await;
            publish(
                &hooks,
                json!({ "idempotencyKey": "attempt:parent:turn_0:0:0", "scope": scope, "type": "step.attempt.completed" }),
            )
            .await;
            settle_channel(
                &binding,
                &hooks,
                &parent_ctx,
                parent_conversation.clone(),
                true,
                InstrumentationChannelDeliveryOutcome::Completed,
                None,
            )
            .await;
            complete_turn(&hooks, "parent", "turn_0").await;
        })
        .await;

        for (sequence, outcome_name) in [(1u64, "failed"), (2u64, "cancelled")] {
            let turn_id = format!("turn_{sequence}");
            scoped(parent_ctx.clone(), async {
                dispatch_channel(
                    &binding,
                    &hooks,
                    &parent_ctx,
                    parent_conversation.clone(),
                    &turn_id,
                    sequence,
                    &format!("delivery-{outcome_name}"),
                )
                .await;
                binding
                    .prepare_preamble(sequence, true, Some(turn_id.clone()), None)
                    .await;
                let (channel_outcome, error) = if outcome_name == "failed" {
                    (
                        InstrumentationChannelDeliveryOutcome::Failed,
                        Some(json!({ "name": "Error", "message": "expected failure" })),
                    )
                } else {
                    (InstrumentationChannelDeliveryOutcome::Cancelled, None)
                };
                settle_channel(
                    &binding,
                    &hooks,
                    &parent_ctx,
                    parent_conversation.clone(),
                    true,
                    channel_outcome,
                    error,
                )
                .await;
                publish(
                    &hooks,
                    if outcome_name == "failed" {
                        json!({
                            "error": { "name": "Error", "message": "expected failure" },
                            "idempotencyKey": turn_key("parent", &turn_id),
                            "sessionId": "parent",
                            "turnId": turn_id,
                            "type": "turn.failed",
                        })
                    } else {
                        json!({ "idempotencyKey": turn_key("parent", &turn_id), "sessionId": "parent", "turnId": turn_id, "type": "turn.cancelled" })
                    },
                )
                .await;
                publish(
                    &hooks,
                    json!({ "idempotencyKey": session_key("parent"), "sessionId": "parent", "turnId": turn_id, "type": "session.waiting" }),
                )
                .await;
            })
            .await;
        }

        runtime.force_flush().await;
        let exported = runtime.spans();
        let trace_ids: BTreeSet<String> = exported
            .iter()
            .map(|span| span.span_context.trace_id().to_string())
            .collect();
        assert_eq!(trace_ids.len(), 4, "{audience:?}");
        for span in &exported {
            assert_eq!(
                attr_str(span, "gen_ai.conversation.id").as_deref(),
                Some("original-conversation")
            );
            assert_eq!(attr(span, "agent.trace.schema.version"), Some(json!(4)));
            assert_eq!(attr(span, "resource.name"), Some(json!(span.name.as_ref())));
            assert_eq!(
                attr(span, "operation.name"),
                Some(attr(span, "gen_ai.operation.name").unwrap_or(json!(span.name.as_ref())))
            );
            for legacy in ["agent.root_run.id", "agent.session.id", "vercel.session_id"] {
                assert_eq!(attr(span, legacy), None, "{legacy}");
            }
        }
        let turn_spans: Vec<&SpanData> = exported
            .iter()
            .filter(|span| is_agent_turn_span(span))
            .collect();
        assert_eq!(turn_spans.len(), 4);
        for activation in &turn_spans {
            assert_eq!(
                attr_str(activation, "agent.principal.current.type").as_deref(),
                Some("service")
            );
            assert_eq!(
                attr_str(activation, "agent.principal.initiator.type").as_deref(),
                Some("user")
            );
            let includes_ids = audience == ChannelAudience::Public;
            assert_eq!(
                attr_str(activation, "agent.principal.current.id").as_deref(),
                includes_ids.then_some("current-user")
            );
            assert_eq!(
                attr_str(activation, "agent.principal.initiator.id").as_deref(),
                includes_ids.then_some("initiator-user")
            );
        }
        assert!(!dump(&exported).contains("auth-only-secret"));

        let caller = exported
            .iter()
            .find(|span| attr_str(span, "agent.invocation.role").as_deref() == Some("caller"))
            .expect("caller span");
        let activation = exported
            .iter()
            .find(|span| span.name.as_ref() == "invoke_agent child" && is_agent_turn_span(span))
            .expect("child activation");
        let parent_activation = exported
            .iter()
            .find(|span| span.name.as_ref() == "invoke_agent parent" && is_agent_turn_span(span))
            .expect("parent activation");
        assert!(!has_parent(activation));
        assert_ne!(
            activation.span_context.trace_id(),
            caller.span_context.trace_id()
        );
        assert_eq!(
            attr(parent_activation, "agent.channel.delivery.id"),
            Some(json!("delivery"))
        );
        assert_eq!(
            attr(parent_activation, "agent.channel.kind"),
            Some(json!("http"))
        );
        assert_eq!(
            attr(parent_activation, "agent.channel.name"),
            Some(json!("web"))
        );
        assert_eq!(
            attr(activation, "agent.parent_call.id"),
            Some(json!("nested"))
        );
        assert_eq!(
            attr(activation, "agent.parent_run.id"),
            Some(json!("parent"))
        );
        assert_eq!(attr(activation, "agent.run.id"), Some(json!("child")));
        assert_eq!(
            attr(activation, "gen_ai.usage.input_tokens"),
            Some(json!(10))
        );
        assert_eq!(
            attr(activation, "gen_ai.usage.output_tokens"),
            Some(json!(5))
        );
        assert_eq!(
            attr(activation, "agent.usage.input_tokens"),
            Some(json!(10))
        );
        assert_eq!(
            attr(activation, "agent.usage.output_tokens"),
            Some(json!(5))
        );
        assert_eq!(attr(caller, "gen_ai.usage.input_tokens"), None);
        assert_eq!(attr(caller, "gen_ai.usage.output_tokens"), None);

        assert_eq!(
            normalize_trace_forest(&exported),
            vec![
                "conversation original-conversation".to_string(),
                "trace parent:turn_0 outcome=completed channel=http:web delivery=delivery".to_string(),
                "  invoke_agent parent".to_string(),
                "    agent.step".to_string(),
                "      invoke_workflow coordinate".to_string(),
                "        agent.action child role=caller".to_string(),
                "        agent.approval approved".to_string(),
                "        execute_tool coordinate".to_string(),
                "trace child:turn_0 outcome=completed".to_string(),
                "  invoked from parent:turn_0/agent.action child role=caller via agent.dispatch"
                    .to_string(),
                "  invoke_agent child".to_string(),
                "    agent.step".to_string(),
                "      chat test".to_string(),
                "trace parent:turn_1 outcome=failed channel=http:web delivery=delivery-failed"
                    .to_string(),
                "  invoke_agent parent".to_string(),
                "trace parent:turn_2 outcome=cancelled channel=http:web delivery=delivery-cancelled"
                    .to_string(),
                "  invoke_agent parent".to_string(),
            ],
            "{audience:?}"
        );

        // `summarizeLocalTrace` has no adam port to depend on; this inlines the usage sum over
        // the trace holding the model call this case's usage assertions are about (eve's
        // `parsed[0]!.traceId` is exporter-order trivia that happens to name the same trace).
        let totals = summarize_trace_usage(&exported, activation.span_context.trace_id());
        assert_eq!(totals, (10, 5, 4, 2));

        // `buildConversationItems` lives in `adam-tui`, unreachable from this crate: the
        // "an assistant conversation item is present" sub-assertion is dropped here.

        let metadata_spans = runtime.metadata_spans();
        assert_eq!(
            exported
                .iter()
                .map(|span| span.name.to_string())
                .collect::<Vec<_>>(),
            metadata_spans
                .iter()
                .map(|span| span.name.to_string())
                .collect::<Vec<_>>()
        );
        for span in &metadata_spans {
            assert_eq!(attr(span, "resource.name"), Some(json!(span.name.as_ref())));
        }
        assert!(!dump(&metadata_spans).contains("private "));
        if audience == ChannelAudience::Private {
            assert!(!dump(&exported).contains("private "));
        } else {
            assert!(dump(&exported).contains("private reply"));
        }
        runtime.shutdown().await;
        reset_instrumentation_runtime();
    }
}

fn js_now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as f64
}

#[tokio::test]
async fn exports_new_current_principals_but_the_same_initiator_on_resumed_activations() {
    let _serial = GLOBAL_RUNTIME.lock().await;
    reset_instrumentation_runtime();
    let runtime = create_runtime();
    register_instrumentation_runtime(runtime.runtime.clone());
    let ctx = context_for(ChannelAudience::Public);
    let hooks = runtime.hooks_for("parent", ChannelAudience::Public);
    let binding = bind_instrumentation_runtime(
        Some(runtime.runtime.clone()),
        &ctx,
        bound_session("parent", "parent", "parent"),
    )
    .expect("bound");
    scoped(ctx.clone(), async {
        for (sequence, principal_id) in ["first", "second"].into_iter().enumerate() {
            ctx.lock().set(
                &AUTH_KEY,
                serde_json::from_value(auth_value(principal_id, "user", "api-key")).unwrap(),
            );
            let turn_id = format!("turn_{sequence}");
            binding
                .prepare_preamble(sequence as u64, sequence > 0, Some(turn_id.clone()), None)
                .await;
            publish(
                &hooks,
                json!({ "idempotencyKey": turn_key("parent", &turn_id), "sessionId": "parent", "turnId": turn_id, "type": "turn.completed" }),
            )
            .await;
            publish(
                &hooks,
                json!({ "idempotencyKey": session_key("parent"), "sessionId": "parent", "turnId": turn_id, "type": "session.waiting" }),
            )
            .await;
        }
    })
    .await;
    runtime.force_flush().await;
    let spans = runtime.spans();
    assert_eq!(
        spans
            .iter()
            .map(|span| attr_str(span, "agent.principal.current.id"))
            .collect::<Vec<_>>(),
        vec![Some("first".to_string()), Some("second".to_string())]
    );
    assert_eq!(
        spans
            .iter()
            .map(|span| attr_str(span, "agent.principal.initiator.id"))
            .collect::<Vec<_>>(),
        vec![
            Some("initiator-user".to_string()),
            Some("initiator-user".to_string())
        ]
    );
    let trace_ids: std::collections::HashSet<TraceId> = spans
        .iter()
        .map(|span| span.span_context.trace_id())
        .collect();
    assert_eq!(trace_ids.len(), 2);
    for span in &spans {
        assert!(!has_parent(span));
        assert_eq!(attr(span, "agent.trace.schema.version"), Some(json!(4)));
        assert_eq!(attr(span, "gen_ai.conversation.id"), Some(json!("parent")));
        assert_eq!(attr(span, "operation.name"), Some(json!("invoke_agent")));
        assert_eq!(
            attr(span, "resource.name"),
            Some(json!("invoke_agent parent"))
        );
    }
    runtime.shutdown().await;
    reset_instrumentation_runtime();
}

#[tokio::test]
async fn bounds_public_channel_principal_ids_by_origin_and_input_output_ceiling() {
    let rows: [(ChannelAudience, bool, bool); 5] = [
        (ChannelAudience::Private, false, false),
        (ChannelAudience::Private, true, true),
        (ChannelAudience::Public, false, true),
        (ChannelAudience::Public, true, false),
        (ChannelAudience::Public, true, true),
    ];
    for (origin_audience, record_inputs, record_outputs) in rows {
        let _serial = GLOBAL_RUNTIME.lock().await;
        reset_instrumentation_runtime();
        let runtime = create_runtime();
        register_instrumentation_runtime(runtime.runtime.clone());
        let hooks = runtime.hooks_for("child", ChannelAudience::Public);
        let ctx = context_for(ChannelAudience::Public);
        ctx.lock().set(
            &PARENT_TRACE_CONTEXT_KEY,
            SessionTraceContext {
                decision: None,
                forwarded_trace_policy: Some(ForwardedTraceAssertion {
                    ceiling: TraceContentCeiling {
                        record_inputs,
                        record_outputs,
                    },
                    origin_audience,
                }),
                span_id: "c".repeat(16),
                trace_flags: 1,
                trace_id: "d".repeat(32),
            },
        );
        let includes_ids =
            origin_audience == ChannelAudience::Public && record_inputs && record_outputs;
        // eve asserts the origin-audience ceiling directly on the seed `initializeSessionInstrumentation`
        // writes. adam splits that narrowing differently: the seed here still carries the
        // unclamped ceiling, and `apply_live_delivery_audience_ceiling` is applied later, per
        // step, in `SessionInstrumentation::begin_step` (see `runtime.rs`) -- exercised below
        // through `prepare_preamble` and the exported span attributes, which is what this case's
        // title ("bounds public-channel principal IDs") actually observes.
        initialize_session_instrumentation("child", &mut ctx.lock());
        let mut ctx = ctx;
        for sequence in 0..2u64 {
            let turn_id = format!("turn_{sequence}");
            let binding = bind_instrumentation_runtime(
                Some(runtime.runtime.clone()),
                &ctx,
                bound_session("child", "child", "child"),
            )
            .expect("bound");
            scoped(ctx.clone(), async {
                binding
                    .prepare_preamble(sequence, sequence > 0, Some(turn_id.clone()), None)
                    .await;
            })
            .await;
            let serialized = scoped(ctx.clone(), async {
                serialize_context(&ctx.lock()).unwrap()
            })
            .await;
            let trace_state = serialized
                .get(adam_tracing::agent_trace_context_codec::AGENT_TRACE_CONTEXT_KEY)
                .cloned()
                .unwrap_or(Value::Null);
            let trace_state_text = trace_state.to_string();
            // eve checks the forwarded ceiling is already applied to the durable trace state
            // right after `preparePreamble`. adam's turn trace state stores the session's own
            // (unclamped) principal ids here and applies `apply_live_delivery_audience_ceiling`
            // at span-emission time instead (`SessionInstrumentation::begin_step` in
            // `runtime.rs`), so only the *exported* principal attributes -- asserted below -- are
            // the externally observable form of "bounds public-channel principal IDs" this case
            // titles itself after.
            assert!(!trace_state_text.contains("auth-only-secret"));
            ctx = share(deserialize_context(serialized).await.unwrap());
            scoped(ctx.clone(), async {
                publish(
                    &hooks,
                    json!({ "idempotencyKey": turn_key("child", &turn_id), "sessionId": "child", "turnId": turn_id, "type": "turn.completed" }),
                )
                .await;
                publish(
                    &hooks,
                    json!({ "idempotencyKey": session_key("child"), "sessionId": "child", "turnId": turn_id, "type": "session.waiting" }),
                )
                .await;
            })
            .await;
        }
        runtime.force_flush().await;
        let spans = runtime.spans();
        assert_eq!(spans.len(), 2);
        for span in &spans {
            assert_eq!(
                attr_str(span, "agent.principal.current.type").as_deref(),
                Some("service")
            );
            assert_eq!(
                attr_str(span, "agent.principal.initiator.type").as_deref(),
                Some("user")
            );
            assert_eq!(
                attr_str(span, "agent.principal.current.id").as_deref(),
                includes_ids.then_some("current-user")
            );
            assert_eq!(
                attr_str(span, "agent.principal.initiator.id").as_deref(),
                includes_ids.then_some("initiator-user")
            );
        }
        let dumped = dump(&spans);
        assert!(!dumped.contains("auth-only-secret"));
        if !includes_ids {
            assert!(!dumped.contains("current-user"));
            assert!(!dumped.contains("initiator-user"));
        }
        runtime.shutdown().await;
        reset_instrumentation_runtime();
    }
}

#[tokio::test]
async fn exports_a_queryable_activation_outcome_without_relying_on_span_events() {
    for outcome in ["completed", "failed", "cancelled"] {
        let _serial = GLOBAL_RUNTIME.lock().await;
        reset_instrumentation_runtime();
        let runtime = create_runtime();
        register_instrumentation_runtime(runtime.runtime.clone());
        let ctx = context_for(ChannelAudience::Private);
        let hooks = runtime.hooks_for("parent", ChannelAudience::Private);
        let binding = bind_instrumentation_runtime(
            Some(runtime.runtime.clone()),
            &ctx,
            bound_session("parent", "parent", "parent"),
        )
        .expect("bound");
        scoped(ctx.clone(), async {
            binding
                .prepare_preamble(0, false, Some("turn_0".into()), None)
                .await;
            let identity = json!({
                "idempotencyKey": turn_key("parent", "turn_0"),
                "sessionId": "parent",
                "turnId": "turn_0",
            });
            let terminal = if outcome == "failed" {
                let mut event = identity.clone();
                event["type"] = json!("turn.failed");
                event["error"] = json!({ "name": "Error", "message": "private failure" });
                event
            } else {
                let mut event = identity.clone();
                event["type"] = json!(if outcome == "completed" {
                    "turn.completed"
                } else {
                    "turn.cancelled"
                });
                event
            };
            publish(&hooks, terminal).await;
            publish(
                &hooks,
                json!({ "idempotencyKey": session_key("parent"), "sessionId": "parent", "turnId": "turn_0", "type": "session.waiting" }),
            )
            .await;
        })
        .await;
        runtime.force_flush().await;
        let spans = runtime.metadata_spans();
        let activation = spans.first().expect("activation span");
        assert_eq!(
            attr_str(activation, "agent.turn.outcome").as_deref(),
            Some(outcome)
        );
        assert_eq!(
            matches!(activation.status, Status::Error { .. }),
            outcome == "failed"
        );
        // Attributes and status alone must carry the outcome; this assertion deliberately
        // excludes span events, mirroring eve's `events: []` strip before serializing.
        let attributes_only = format!("{:?}", (&activation.attributes, &activation.status));
        assert!(!attributes_only.contains("private failure"));
        runtime.shutdown().await;
        reset_instrumentation_runtime();
    }
}
