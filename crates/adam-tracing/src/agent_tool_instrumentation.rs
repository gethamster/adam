//! Keeps SDK tool spans parented to actions even when SDK telemetry wins the event race
//! (`tracing/agent-tool-instrumentation.ts`).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use adam_instrumentation::lifecycle::{
    InstrumentationActionStartedEvent, InstrumentationToolCallCompletedEvent,
    InstrumentationToolCallFailedEvent, InstrumentationToolCallStartedEvent,
    action_idempotency_key,
};
use opentelemetry::trace::{Span as _, SpanContext, SpanKind, TraceContextExt, Tracer as _};
use opentelemetry::{Context, KeyValue};

use crate::agent_otel_attributes::{AgentTraceIdentityValue, agent_trace_identity_attributes};
use crate::agent_otel_content::content_attribute;

use crate::agent_span_id_generator::AgentSpanIdGenerator;
use crate::agent_span_naming::agent_span_naming_attributes;
use crate::channel_audience_context::with_channel_audience;

/// The terminal a tool call settled with, kept generic over completed/failed so callers do not
/// need two near-identical branches (`InstrumentationToolCallTerminalEvent`).
pub enum ToolTerminal {
    Completed(InstrumentationToolCallCompletedEvent),
    Failed(InstrumentationToolCallFailedEvent),
}

impl ToolTerminal {
    fn idempotency_key(&self) -> &str {
        match self {
            ToolTerminal::Completed(e) => &e.idempotency_key,
            ToolTerminal::Failed(e) => &e.idempotency_key,
        }
    }
    fn scope(&self) -> &adam_instrumentation::lifecycle::InstrumentationAttemptScope {
        match self {
            ToolTerminal::Completed(e) => &e.scope,
            ToolTerminal::Failed(e) => &e.scope,
        }
    }
}

pub type ResolveFallbackFn = Arc<
    dyn Fn(&InstrumentationToolCallStartedEvent) -> Option<(Context, SpanContext)> + Send + Sync,
>;

pub struct AgentToolInstrumentationInput {
    pub action_context_for: crate::agent_approval_instrumentation::ActionContextForFn,
    pub id_generator: Arc<AgentSpanIdGenerator>,
    pub record_inputs: bool,
    pub record_outputs: bool,
    pub resolve_fallback: ResolveFallbackFn,
    pub tracer: opentelemetry_sdk::trace::SdkTracer,
}

struct ToolSpanState {
    action_key: String,
    attempt_id: String,
    context: Context,
    event: InstrumentationToolCallStartedEvent,
    fallback_parent: Context,
    idempotency_key: String,
    span_id: opentelemetry::trace::SpanId,
    start_time: std::time::SystemTime,
    finished: bool,
    record_inputs: bool,
    record_outputs: bool,
    span: Option<opentelemetry_sdk::trace::Span>,
    terminal: Option<ToolTerminal>,
}

#[derive(Default)]
struct State {
    by_action: HashMap<String, String>,
    by_attempt: HashMap<String, HashMap<String, ToolSpanState>>,
}

/// `tool.call.*` handlers plus the `action.started`/attempt-drain hooks `agent-otel-provider.ts`
/// wires them through (`AgentToolInstrumentation`).
pub struct AgentToolInstrumentation {
    input: AgentToolInstrumentationInput,
    state: Mutex<State>,
}

fn tool_attributes(event: &InstrumentationToolCallStartedEvent) -> Vec<KeyValue> {
    let mut attributes = Vec::new();
    if let Some(function_id) = &event.scope.function_id {
        attributes.push(KeyValue::new("gen_ai.agent.name", function_id.clone()));
    }
    attributes.push(KeyValue::new("gen_ai.operation.name", "execute_tool"));
    attributes.push(KeyValue::new("gen_ai.tool.call.id", event.call_id.clone()));
    attributes.push(KeyValue::new("gen_ai.tool.name", event.tool_name.clone()));
    attributes.push(KeyValue::new("gen_ai.tool.type", "function"));
    let span_name = format!("execute_tool {}", event.tool_name);
    for (key, value) in agent_span_naming_attributes(&span_name, Some("execute_tool")) {
        attributes.push(KeyValue::new(key, value));
    }
    let root_session_id = event
        .scope
        .root_session_id
        .clone()
        .unwrap_or_else(|| event.scope.session_id.clone());
    for (key, value) in agent_trace_identity_attributes(&root_session_id, &event.scope.session_id) {
        attributes.push(match value {
            AgentTraceIdentityValue::String(s) => KeyValue::new(key, s),
            AgentTraceIdentityValue::Int(i) => KeyValue::new(key, i as i64),
        });
    }
    attributes
}

fn context_from_span_context(span_context: SpanContext) -> Context {
    Context::new().with_remote_span_context(span_context)
}

impl AgentToolInstrumentation {
    pub fn new(input: AgentToolInstrumentationInput) -> Self {
        Self {
            input,
            state: Mutex::new(State::default()),
        }
    }

    fn reserve(
        &self,
        event: InstrumentationToolCallStartedEvent,
        action_key: String,
        parent: (Context, SpanContext),
    ) {
        let span_id = self
            .input
            .id_generator
            .derive_span_id(&format!("tool:{}", event.idempotency_key));
        let span_id = opentelemetry::trace::SpanId::from_hex(&span_id)
            .unwrap_or(opentelemetry::trace::SpanId::INVALID);
        let context = with_channel_audience(
            context_from_span_context(SpanContext::new(
                parent.1.trace_id(),
                span_id,
                parent.1.trace_flags(),
                false,
                opentelemetry::trace::TraceState::default(),
            )),
            event
                .scope
                .channel_audience
                .unwrap_or(adam_protocol::ChannelAudience::Unknown),
        );
        let tool_state = ToolSpanState {
            action_key: action_key.clone(),
            attempt_id: event.scope.attempt_id.clone(),
            context,
            fallback_parent: parent.0,
            idempotency_key: event.idempotency_key.clone(),
            span_id,
            start_time: std::time::SystemTime::now(),
            finished: false,
            record_inputs: self.input.record_inputs,
            record_outputs: self.input.record_outputs,
            span: None,
            terminal: None,
            event,
        };
        let mut state = self.state.lock().expect("not poisoned");
        state
            .by_action
            .insert(action_key, tool_state.idempotency_key.clone());
        state
            .by_attempt
            .entry(tool_state.attempt_id.clone())
            .or_default()
            .insert(tool_state.idempotency_key.clone(), tool_state);
    }

    fn start_span_locked(&self, tool_state: &mut ToolSpanState, parent: &Context) {
        if tool_state.span.is_some() || tool_state.finished {
            return;
        }
        let span = self
            .input
            .tracer
            .span_builder(format!("execute_tool {}", tool_state.event.tool_name))
            .with_attributes(tool_attributes(&tool_state.event))
            .with_kind(SpanKind::Internal)
            .with_start_time(tool_state.start_time)
            .with_span_id(tool_state.span_id)
            .start_with_context(&self.input.tracer, parent);
        tool_state.span = Some(span);
    }

    fn finish_locked(&self, tool_state: &mut ToolSpanState, failure: Option<&serde_json::Value>) {
        let Some(span) = &mut tool_state.span else {
            return;
        };
        if tool_state.finished {
            return;
        }
        tool_state.finished = true;
        // Content is attached at the final capture boundary. A span reserved before a durable
        // wait must not keep arguments that a later accepted handoff has declined.
        if tool_state.record_inputs
            && let Some(args) = tool_state.event.input.as_ref().and_then(content_attribute)
        {
            span.set_attribute(KeyValue::new("gen_ai.tool.call.arguments", args));
        }
        if failure.is_some() {
            record_output_error(
                span,
                failure.filter(|_| tool_state.record_inputs && tool_state.record_outputs),
            );
        } else {
            match &tool_state.terminal {
                Some(ToolTerminal::Failed(e)) => record_output_error(
                    span,
                    e.error
                        .as_ref()
                        .filter(|_| tool_state.record_inputs && tool_state.record_outputs),
                ),
                Some(ToolTerminal::Completed(e)) => match &e.output {
                    adam_instrumentation::lifecycle::InstrumentationActionOutput::Error {
                        error,
                    } => {
                        record_output_error(
                            span,
                            error
                                .as_ref()
                                .filter(|_| tool_state.record_inputs && tool_state.record_outputs),
                        );
                    }
                    adam_instrumentation::lifecycle::InstrumentationActionOutput::Result {
                        output,
                    } => {
                        if tool_state.record_outputs
                            && let Some(result) = output.as_ref().and_then(content_attribute)
                        {
                            span.set_attribute(KeyValue::new("gen_ai.tool.call.result", result));
                        }
                    }
                },
                None => {}
            }
        }
        opentelemetry::trace::Span::end(span);
    }

    /// Narrows cached operations for this native session without changing their identities.
    pub fn narrow_session_capture(&self, session_id: &str, inputs: bool, outputs: bool) {
        let mut state = self.state.lock().expect("not poisoned");
        for tool in state
            .by_attempt
            .values_mut()
            .flat_map(|attempt| attempt.values_mut())
        {
            if tool.event.scope.session_id != session_id {
                continue;
            }
            tool.record_inputs &= inputs;
            tool.record_outputs &= outputs;
            if !tool.record_inputs {
                tool.event.input = None;
            }
            match &mut tool.terminal {
                Some(ToolTerminal::Failed(event))
                    if !(tool.record_inputs && tool.record_outputs) =>
                {
                    event.error = None
                }
                Some(ToolTerminal::Completed(event)) => match &mut event.output {
                    adam_instrumentation::lifecycle::InstrumentationActionOutput::Error {
                        error,
                    } if !(tool.record_inputs && tool.record_outputs) => *error = None,
                    adam_instrumentation::lifecycle::InstrumentationActionOutput::Result {
                        output,
                    } if !tool.record_outputs => *output = None,
                    _ => {}
                },
                _ => {}
            }
        }
    }

    /// Starts a real standalone tool execution under its native caller context, without
    /// requiring a synthetic action or model attempt. The caller owns this invocation's state.
    pub fn on_started_with_parent(
        &self,
        event: InstrumentationToolCallStartedEvent,
        parent: Context,
    ) -> Option<Context> {
        let attempt_id = event.scope.attempt_id.clone();
        let key = event.idempotency_key.clone();
        let action_key = action_idempotency_key(
            &event.scope.session_id,
            &event.scope.turn_id,
            &event.call_id,
        );
        self.reserve(
            event,
            action_key,
            (parent.clone(), parent.span().span_context().clone()),
        );
        let mut state = self.state.lock().expect("not poisoned");
        let tool = state.by_attempt.get_mut(&attempt_id)?.get_mut(&key)?;
        self.start_span_locked(tool, &parent);
        // For a root invocation the SDK, rather than reserve(), allocated the trace id.
        // Preserve the caller's native context values as well as the actual SDK span identity.
        let span = tool.span.as_ref()?;
        tool.context = with_channel_audience(
            parent.with_remote_span_context(span.span_context().clone()),
            tool.event
                .scope
                .channel_audience
                .unwrap_or(adam_protocol::ChannelAudience::Unknown),
        );
        Some(tool.context.clone())
    }

    pub async fn on_started(&self, event: InstrumentationToolCallStartedEvent) {
        let action_key = action_idempotency_key(
            &event.scope.session_id,
            &event.scope.turn_id,
            &event.call_id,
        );
        let fallback = (self.input.resolve_fallback)(&event);
        let action_parent = (self.input.action_context_for)(
            &event.scope.session_id,
            &event.scope.turn_id,
            &event.call_id,
        )
        .await;

        let parent = fallback.or_else(|| {
            action_parent
                .as_ref()
                .map(|p| (p.context.clone(), p.span_context.clone()))
        });
        let Some(parent) = parent else {
            return;
        };
        self.reserve(event, action_key.clone(), parent);
        if let Some(action_parent) = action_parent {
            let mut state = self.state.lock().expect("not poisoned");
            if let Some(key) = state.by_action.get(&action_key).cloned()
                && let Some(attempt_states) =
                    state.by_attempt.values_mut().find(|m| m.contains_key(&key))
                && let Some(tool_state) = attempt_states.get_mut(&key)
            {
                self.start_span_locked(tool_state, &action_parent.context);
            }
        }
    }

    pub async fn on_terminal(&self, terminal: ToolTerminal) {
        let attempt_id = terminal.scope().attempt_id.clone();
        let idempotency_key = terminal.idempotency_key().to_string();
        let needs_span = {
            let state = self.state.lock().expect("not poisoned");
            state
                .by_attempt
                .get(&attempt_id)
                .and_then(|m| m.get(&idempotency_key))
                .map(|s| s.span.is_none())
        };
        let Some(needs_span) = needs_span else {
            return;
        };
        let action_parent = if needs_span {
            let (session_id, turn_id, call_id) = {
                let state = self.state.lock().expect("not poisoned");
                let tool_state = &state.by_attempt[&attempt_id][&idempotency_key];
                (
                    tool_state.event.scope.session_id.clone(),
                    tool_state.event.scope.turn_id.clone(),
                    tool_state.event.call_id.clone(),
                )
            };
            (self.input.action_context_for)(&session_id, &turn_id, &call_id).await
        } else {
            None
        };

        let mut state = self.state.lock().expect("not poisoned");
        let Some(attempt_states) = state.by_attempt.get_mut(&attempt_id) else {
            return;
        };
        let Some(tool_state) = attempt_states.get_mut(&idempotency_key) else {
            return;
        };
        tool_state.terminal = Some(terminal);
        if let Some(action_parent) = action_parent {
            self.start_span_locked(tool_state, &action_parent.context);
        }
        if tool_state.span.is_some() {
            self.finish_locked(tool_state, None);
        }
    }

    pub async fn action_started(&self, event: &InstrumentationActionStartedEvent) {
        let ready = {
            let state = self.state.lock().expect("not poisoned");
            state.by_action.get(&event.idempotency_key).and_then(|key| {
                state
                    .by_attempt
                    .values()
                    .find_map(|m| m.get(key))
                    .map(|s| s.span.is_none() && !s.finished)
            })
        };
        if ready != Some(true) {
            return;
        }
        let Some(action_parent) = (self.input.action_context_for)(
            &event.scope.session_id,
            &event.scope.turn_id,
            &event.call_id,
        )
        .await
        else {
            return;
        };
        let mut state = self.state.lock().expect("not poisoned");
        let Some(key) = state.by_action.get(&event.idempotency_key).cloned() else {
            return;
        };
        if let Some(attempt_states) = state.by_attempt.values_mut().find(|m| m.contains_key(&key))
            && let Some(tool_state) = attempt_states.get_mut(&key)
        {
            self.start_span_locked(tool_state, &action_parent.context);
            if tool_state.terminal.is_some() {
                self.finish_locked(tool_state, None);
            }
        }
    }

    pub fn context_for(&self, attempt_id: &str, idempotency_key: &str) -> Option<Context> {
        let state = self.state.lock().expect("not poisoned");
        state
            .by_attempt
            .get(attempt_id)?
            .get(idempotency_key)
            .map(|s| s.context.clone())
    }

    /// Finishes every tool span still open for an attempt whose model call/attempt itself failed.
    pub fn drain(&self, attempt_id: &str, failure: Option<&serde_json::Value>) {
        let mut state = self.state.lock().expect("not poisoned");
        let Some(mut attempt_states) = state.by_attempt.remove(attempt_id) else {
            return;
        };
        for tool_state in attempt_states.values_mut() {
            if tool_state.finished {
                continue;
            }
            if tool_state.span.is_none() {
                let fallback = tool_state.fallback_parent.clone();
                self.start_span_locked(tool_state, &fallback);
            }
            self.finish_locked(tool_state, failure);
            state.by_action.remove(&tool_state.action_key);
        }
    }
}

fn record_output_error(
    span: &mut opentelemetry_sdk::trace::Span,
    error: Option<&serde_json::Value>,
) {
    crate::agent_span_error::record_serialized_span_error(span, error, None);
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_instrumentation::lifecycle::{
        InstrumentationActionOutput, InstrumentationAttemptScope,
    };
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SimpleSpanProcessor};

    fn scope() -> InstrumentationAttemptScope {
        InstrumentationAttemptScope {
            channel_audience: Some(adam_protocol::ChannelAudience::Public),
            attempt_id: "a1".into(),
            attempt_index: 0,
            function_id: None,
            root_session_id: Some("s1".into()),
            session_id: "s1".into(),
            step_index: 0,
            turn_id: "t1".into(),
        }
    }

    #[tokio::test]
    async fn a_started_then_completed_tool_call_produces_one_span_via_the_fallback_parent() {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_span_processor(SimpleSpanProcessor::new(exporter.clone()))
            .build();
        let tracer = provider.tracer("test");
        let parent_span_context = SpanContext::new(
            opentelemetry::trace::TraceId::from_hex(&"a".repeat(32)).unwrap(),
            opentelemetry::trace::SpanId::from_hex(&"b".repeat(16)).unwrap(),
            opentelemetry::trace::TraceFlags::SAMPLED,
            false,
            opentelemetry::trace::TraceState::default(),
        );
        let resolve_fallback: ResolveFallbackFn = Arc::new(move |_event| {
            Some((
                context_from_span_context(parent_span_context.clone()),
                parent_span_context.clone(),
            ))
        });
        let action_context_for: crate::agent_approval_instrumentation::ActionContextForFn =
            Arc::new(|_s, _t, _c| Box::pin(async { None }));
        let instrumentation = AgentToolInstrumentation::new(AgentToolInstrumentationInput {
            action_context_for,
            id_generator: Arc::new(AgentSpanIdGenerator::new()),
            record_inputs: true,
            record_outputs: true,
            resolve_fallback,
            tracer,
        });

        let started = InstrumentationToolCallStartedEvent {
            call_id: "c1".into(),
            idempotency_key: "tool:a1:c1:0".into(),
            input: Some(serde_json::json!({"q": "x"})),
            scope: scope(),
            tool_name: "search".into(),
        };
        instrumentation.on_started(started).await;

        let completed = InstrumentationToolCallCompletedEvent {
            idempotency_key: "tool:a1:c1:0".into(),
            output: InstrumentationActionOutput::Result {
                output: Some(serde_json::json!({"ok": true})),
            },
            scope: scope(),
        };
        instrumentation
            .on_terminal(ToolTerminal::Completed(completed))
            .await;
        // Neither `on_started` nor `on_terminal` ever saw an action parent in this test (the
        // stub `action_context_for` always returns `None`), so -- matching eve -- no span exists
        // yet; `drain()` is what falls back to `fallback_parent` when the attempt itself settles.
        instrumentation.drain("a1", None);

        let spans = exporter.get_finished_spans().unwrap();
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].name, "execute_tool search");
    }
}
