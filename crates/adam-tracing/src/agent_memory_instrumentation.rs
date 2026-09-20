//! Wraps memory operations in `agent.memory` spans, parented to the current session or turn
//! (`tracing/agent-memory-instrumentation.ts`).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use adam_instrumentation::memory::{
    InstrumentationMemoryOperationCompletedEvent, InstrumentationMemoryOperationFailedEvent,
    InstrumentationMemoryOperationStartedEvent,
};
use adam_protocol::conversation::ConversationEnvironment;
use opentelemetry::trace::{Span as _, SpanContext, SpanKind, TraceContextExt, Tracer as _};
use opentelemetry::{Context, KeyValue};

use crate::agent_otel_attributes::{AgentTraceIdentityValue, agent_trace_identity_attributes};
use crate::agent_otel_content::gen_ai_memory_records_attribute;
use crate::agent_span_error::{PolicyProjectedError, record_agent_span_error};
use crate::agent_span_naming::agent_span_naming_attributes;
use crate::agent_trace_context::mark_agent_trace_context;
use crate::agent_trace_state::AgentTraceStateStore;
use crate::channel_audience_context::with_channel_audience;
use crate::error_content_context::with_error_content;
use crate::sampled_trace::is_sampled_trace;

/// The identity one memory operation carries, common to its started/completed/failed events
/// (`InstrumentationMemoryOperationEvent`).
pub struct MemoryOperationIdentity<'a> {
    pub idempotency_key: &'a str,
    pub operation_name: &'a str,
    pub phase: &'a str,
    pub root_session_id: &'a str,
    pub session_id: &'a str,
    pub slot: &'a str,
    pub store_id: &'a str,
    pub turn_id: Option<&'a str>,
}

/// `runInContext`'s trusted operation identity (`InstrumentationMemoryExecutionOperation`).
pub struct MemoryExecutionOperation<'a> {
    pub idempotency_key: &'a str,
    pub session_id: &'a str,
    pub turn_id: Option<&'a str>,
}

pub struct AgentMemoryInstrumentationInput {
    pub environment: ConversationEnvironment,
    pub record_outputs: bool,
    pub state_store: Arc<dyn AgentTraceStateStore>,
    pub tracer: opentelemetry_sdk::trace::SdkTracer,
}

struct SpanState {
    context: Context,
    span: opentelemetry_sdk::trace::Span,
}

/// Memory-operation span lifecycle plus the trusted context runner a memory provider's own
/// operation body runs inside (`AgentMemoryInstrumentation`).
pub struct AgentMemoryInstrumentation {
    input: AgentMemoryInstrumentationInput,
    spans: Mutex<HashMap<String, SpanState>>,
}

fn context_from_span_context(span_context: SpanContext) -> Context {
    Context::new().with_remote_span_context(span_context)
}

fn memory_span_attributes(
    identity: &MemoryOperationIdentity,
    root_session_id: &str,
    session_id: &str,
) -> Vec<KeyValue> {
    let mut attributes = vec![
        KeyValue::new("agent.memory.phase", identity.phase.to_string()),
        KeyValue::new("agent.memory.slot", identity.slot.to_string()),
        KeyValue::new("gen_ai.memory.store.id", identity.store_id.to_string()),
        KeyValue::new("gen_ai.operation.name", identity.operation_name.to_string()),
    ];
    for (key, value) in
        agent_span_naming_attributes(identity.operation_name, Some(identity.operation_name))
    {
        attributes.push(KeyValue::new(key, value));
    }
    for (key, value) in agent_trace_identity_attributes(root_session_id, session_id) {
        attributes.push(match value {
            AgentTraceIdentityValue::String(s) => KeyValue::new(key, s),
            AgentTraceIdentityValue::Int(i) => KeyValue::new(key, i as i64),
        });
    }
    if let Some(turn_id) = identity.turn_id {
        attributes.push(KeyValue::new("agent.turn.id", turn_id.to_string()));
    }
    attributes
}

impl AgentMemoryInstrumentation {
    pub fn new(input: AgentMemoryInstrumentationInput) -> Self {
        Self {
            input,
            spans: Mutex::new(HashMap::new()),
        }
    }

    async fn parent_context(&self, session_id: &str, turn_id: Option<&str>) -> Option<Context> {
        let session = self.input.state_store.get_session(session_id).await;
        if let Some(turn_id) = turn_id
            && let Some(turn) = self.input.state_store.get_turn(session_id, turn_id).await
        {
            return Some(with_channel_audience(
                context_from_span_context(turn.context),
                session
                    .and_then(|s| s.channel_audience)
                    .unwrap_or(adam_protocol::ChannelAudience::Unknown),
            ));
        }
        let session = session?;
        let audience = session
            .channel_audience
            .unwrap_or(adam_protocol::ChannelAudience::Unknown);
        Some(with_channel_audience(
            context_from_span_context(session.context),
            audience,
        ))
    }

    pub async fn on_started(&self, event: &InstrumentationMemoryOperationStartedEvent) {
        let key = event.idempotency_key.clone();
        if self.spans.lock().expect("not poisoned").contains_key(&key) {
            return;
        }
        let Some(parent) = self
            .parent_context(&event.session_id, event.turn_id.as_deref())
            .await
        else {
            return;
        };
        let parent_span_context = parent.span().span_context().clone();
        if !is_sampled_trace(parent_span_context.trace_flags().to_u8() as u32) {
            return;
        }
        let identity = MemoryOperationIdentity {
            idempotency_key: &event.idempotency_key,
            operation_name: operation_name_str(event.operation_name),
            phase: &event.phase,
            root_session_id: &event.root_session_id,
            session_id: &event.session_id,
            slot: &event.slot,
            store_id: &event.store_id,
            turn_id: event.turn_id.as_deref(),
        };
        let span = self
            .input
            .tracer
            .span_builder(identity.operation_name.to_string())
            .with_attributes(memory_span_attributes(
                &identity,
                &event.root_session_id,
                &event.session_id,
            ))
            .with_kind(SpanKind::Client)
            .start_with_context(&self.input.tracer, &parent);
        let span_context = span.span_context().clone();
        self.spans.lock().expect("not poisoned").insert(
            key,
            SpanState {
                context: Context::new().with_span(SpanContextHolder(span_context)),
                span,
            },
        );
    }

    fn on_completed(&self, event: &InstrumentationMemoryOperationCompletedEvent) {
        let Some(mut state) = self
            .spans
            .lock()
            .expect("not poisoned")
            .remove(&event.idempotency_key)
        else {
            return;
        };
        if let Some(record_count) = event.record_count {
            state.span.set_attribute(KeyValue::new(
                "gen_ai.memory.record.count",
                record_count as i64,
            ));
        }
        if let Some(output_records) = &event.output_records {
            let json_records: Vec<serde_json::Value> = output_records
                .iter()
                .map(|r| serde_json::json!({"content": r.content, "id": r.id}))
                .collect();
            if let Some(records) = gen_ai_memory_records_attribute(&json_records) {
                state
                    .span
                    .set_attribute(KeyValue::new("gen_ai.memory.records", records));
            }
        }
        opentelemetry::trace::Span::end(&mut state.span);
    }

    fn on_failed(&self, event: &InstrumentationMemoryOperationFailedEvent) {
        let Some(mut state) = self
            .spans
            .lock()
            .expect("not poisoned")
            .remove(&event.idempotency_key)
        else {
            return;
        };
        match &event.error {
            Some(error) => record_agent_span_error(
                &mut state.span,
                PolicyProjectedError::WithContent {
                    name: "Error",
                    message: &error.to_string(),
                    stack: None,
                },
            ),
            None => record_agent_span_error(
                &mut state.span,
                PolicyProjectedError::TypeOnly {
                    error_type: "_OTHER",
                },
            ),
        }
        opentelemetry::trace::Span::end(&mut state.span);
    }

    pub async fn handle_terminal(&self, event: TerminalMemoryEvent) {
        match event {
            TerminalMemoryEvent::Completed(e) => self.on_completed(&e),
            TerminalMemoryEvent::Failed(e) => self.on_failed(&e),
        }
    }

    /// Runs a memory provider's own operation body under the memory span's context, so nested
    /// spans it creates parent correctly (`runInContext`).
    pub async fn run_in_context<T, F>(
        &self,
        operation: MemoryExecutionOperation<'_>,
        execute: F,
    ) -> T
    where
        F: std::future::Future<Output = T>,
    {
        let existing = self
            .spans
            .lock()
            .expect("not poisoned")
            .get(operation.idempotency_key)
            .map(|s| s.context.clone());
        let parent = match existing {
            Some(context) => Some(context),
            None => {
                self.parent_context(operation.session_id, operation.turn_id)
                    .await
            }
        };
        let Some(parent) = parent else {
            return execute.await;
        };
        let context =
            mark_agent_trace_context(with_error_content(parent, self.input.record_outputs));
        let _guard = context.attach();
        execute.await
    }
}

/// Terminal memory events, matching the two `on_terminal`-style handlers
/// (`InstrumentationMemoryOperationTerminalEvent`).
pub enum TerminalMemoryEvent {
    Completed(InstrumentationMemoryOperationCompletedEvent),
    Failed(InstrumentationMemoryOperationFailedEvent),
}

fn operation_name_str(
    name: adam_instrumentation::memory::InstrumentationMemoryOperationName,
) -> &'static str {
    use adam_instrumentation::memory::InstrumentationMemoryOperationName as N;
    match name {
        N::SearchMemory => "search_memory",
        N::UpsertMemory => "upsert_memory",
    }
}

/// A [`opentelemetry::trace::Span`] wrapper carrying a fixed, already-issued [`SpanContext`], for
/// re-attaching a memory span's identity as the active span in a rebuilt [`Context`] without
/// re-registering it with the tracer (`trace.setSpan(parent, span)`).
struct SpanContextHolder(SpanContext);

impl opentelemetry::trace::Span for SpanContextHolder {
    fn add_event_with_timestamp<T: Into<std::borrow::Cow<'static, str>>>(
        &mut self,
        _name: T,
        _timestamp: std::time::SystemTime,
        _attributes: Vec<KeyValue>,
    ) {
    }
    fn span_context(&self) -> &SpanContext {
        &self.0
    }
    fn is_recording(&self) -> bool {
        false
    }
    fn set_attribute(&mut self, _attribute: KeyValue) {}
    fn set_status(&mut self, _status: opentelemetry::trace::Status) {}
    fn update_name<T: Into<std::borrow::Cow<'static, str>>>(&mut self, _new_name: T) {}
    fn add_link(&mut self, _span_context: SpanContext, _attributes: Vec<KeyValue>) {}
    fn end_with_timestamp(&mut self, _timestamp: std::time::SystemTime) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_trace_state::{AgentSessionTraceState, InMemoryAgentTraceStateStore};
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SimpleSpanProcessor};

    #[tokio::test]
    async fn a_completed_memory_operation_produces_one_span() {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_span_processor(SimpleSpanProcessor::new(exporter.clone()))
            .build();
        let tracer = provider.tracer("test");
        let store = InMemoryAgentTraceStateStore::new();
        store
            .set_session(
                "s1",
                AgentSessionTraceState {
                    channel_audience: Some(adam_protocol::ChannelAudience::Public),
                    agent_name: None,
                    channel_kind: None,
                    channel_type: None,
                    context: SpanContext::new(
                        opentelemetry::trace::TraceId::from_hex(&"a".repeat(32)).unwrap(),
                        opentelemetry::trace::SpanId::from_hex(&"b".repeat(16)).unwrap(),
                        opentelemetry::trace::TraceFlags::SAMPLED,
                        false,
                        opentelemetry::trace::TraceState::default(),
                    ),
                    decision: None,
                    parent_lineage: None,
                    root_session_id: "s1".to_string(),
                    schedule_id: None,
                    title: None,
                },
            )
            .await;

        let instrumentation = AgentMemoryInstrumentation::new(AgentMemoryInstrumentationInput {
            environment: ConversationEnvironment::Production,
            record_outputs: true,
            state_store: Arc::new(store),
            tracer,
        });

        let started = InstrumentationMemoryOperationStartedEvent {
            idempotency_key: "mem:s1:1".into(),
            operation_name:
                adam_instrumentation::memory::InstrumentationMemoryOperationName::SearchMemory,
            phase: "recall".into(),
            slot: "notes".into(),
            store_id: "store-1".into(),
            turn_id: None,
            root_session_id: "s1".into(),
            session_id: "s1".into(),
        };
        instrumentation.on_started(&started).await;

        let completed = InstrumentationMemoryOperationCompletedEvent {
            idempotency_key: "mem:s1:1".into(),
            operation_name: started.operation_name,
            phase: "recall".into(),
            slot: "notes".into(),
            store_id: "store-1".into(),
            turn_id: None,
            root_session_id: "s1".into(),
            session_id: "s1".into(),
            record_count: Some(2),
            output_records: None,
        };
        instrumentation
            .handle_terminal(TerminalMemoryEvent::Completed(completed))
            .await;

        let spans = exporter.get_finished_spans().unwrap();
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].name, "search_memory");
    }
}
