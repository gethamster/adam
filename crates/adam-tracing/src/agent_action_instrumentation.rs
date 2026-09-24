//! Builds durable `agent.action` spans around adam's runtime dispatch boundary
//! (`tracing/agent-action-instrumentation.ts`).

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use adam_instrumentation::lifecycle::{
    InstrumentationActionCompletedEvent, InstrumentationActionFailedEvent,
    InstrumentationActionKind, InstrumentationActionOutput, InstrumentationActionStartedEvent,
    InstrumentationAttemptScope, action_idempotency_key, attempt_idempotency_key,
};
use adam_protocol::channel_audience::normalize_channel_audience;
use opentelemetry::trace::{SpanContext, SpanKind, TraceContextExt, Tracer as _};
use opentelemetry::{Context, KeyValue};
use opentelemetry_sdk::trace::Span as SdkSpan;

use crate::agent_otel_attributes::agent_trace_identity_attributes;
use crate::agent_otel_content::{content_attribute, text_content_attribute};
use crate::agent_otel_usage::set_agent_usage;
use crate::agent_span_contract::{span_names, workflow_invocation_span_name};
use crate::agent_span_error::{
    PolicyProjectedError, record_agent_span_error, record_serialized_span_error,
};
use crate::agent_span_id_generator::AgentSpanIdGenerator;
use crate::agent_span_naming::agent_span_naming_attributes;
use crate::agent_trace_state::{
    AgentActionTraceState, AgentActionTraceTerminalState, AgentInvocationTraceState,
    AgentTraceStateStore,
};
use crate::channel_audience_context::with_channel_audience;
use crate::sampled_trace::is_sampled_trace;

pub type ResolveTraceContextFn = Arc<
    dyn Fn(
            &InstrumentationActionStartedEvent,
        ) -> adam_definitions::BoxFuture<'static, Option<SpanContext>>
        + Send
        + Sync,
>;

pub struct AgentActionInstrumentationInput {
    pub framework_version: String,
    pub id_generator: Arc<AgentSpanIdGenerator>,
    pub record_inputs: bool,
    pub record_outputs: bool,
    pub resolve_trace_context: ResolveTraceContextFn,
    pub state_store: Arc<dyn AgentTraceStateStore>,
    pub tracer: opentelemetry_sdk::trace::SdkTracer,
}

fn is_agent_invocation(kind: InstrumentationActionKind) -> bool {
    matches!(
        kind,
        InstrumentationActionKind::SubagentCall | InstrumentationActionKind::RemoteAgentCall
    )
}

/// The context a trace-state's own parent identity resolves to, with its channel audience
/// attached (`contextFromActionState`/`actionContext`'s shared parent-building logic).
fn context_from_trace_context(
    parent: &adam_instrumentation::lifecycle::InstrumentationTraceContext,
    channel_audience: adam_protocol::ChannelAudience,
) -> Context {
    let span_context = SpanContext::new(
        opentelemetry::trace::TraceId::from_hex(&parent.trace_id)
            .unwrap_or(opentelemetry::trace::TraceId::INVALID),
        opentelemetry::trace::SpanId::from_hex(&parent.span_id)
            .unwrap_or(opentelemetry::trace::SpanId::INVALID),
        opentelemetry::trace::TraceFlags::new(parent.trace_flags as u8),
        false,
        opentelemetry::trace::TraceState::default(),
    );
    with_channel_audience(
        Context::new().with_remote_span_context(span_context),
        channel_audience,
    )
}

pub struct AgentActionContext {
    pub context: Context,
    pub span_context: SpanContext,
}

fn action_context(state: &AgentActionTraceState) -> AgentActionContext {
    let span_context = SpanContext::new(
        opentelemetry::trace::TraceId::from_hex(&state.parent.trace_id)
            .unwrap_or(opentelemetry::trace::TraceId::INVALID),
        opentelemetry::trace::SpanId::from_hex(&state.span_id)
            .unwrap_or(opentelemetry::trace::SpanId::INVALID),
        opentelemetry::trace::TraceFlags::new(state.parent.trace_flags as u8),
        false,
        opentelemetry::trace::TraceState::default(),
    );
    let context = with_channel_audience(
        Context::new().with_remote_span_context(span_context.clone()),
        state
            .channel_audience
            .unwrap_or(adam_protocol::ChannelAudience::Unknown),
    );
    AgentActionContext {
        context,
        span_context,
    }
}

/// Which action state kind a caller passed `start_span` (`AgentActionTraceState`, or its
/// invocation extension).
pub enum ActionLikeState<'a> {
    Action(&'a AgentActionTraceState),
    Invocation(&'a AgentInvocationTraceState),
}

impl ActionLikeState<'_> {
    fn call_id(&self) -> &str {
        match self {
            ActionLikeState::Action(s) => &s.call_id,
            ActionLikeState::Invocation(s) => &s.call_id,
        }
    }
    fn kind(&self) -> InstrumentationActionKind {
        match self {
            ActionLikeState::Action(s) => s.kind,
            ActionLikeState::Invocation(s) => match s.kind {
                crate::agent_trace_state::AgentInvocationKind::RemoteAgentCall => {
                    InstrumentationActionKind::RemoteAgentCall
                }
                crate::agent_trace_state::AgentInvocationKind::SubagentCall => {
                    InstrumentationActionKind::SubagentCall
                }
            },
        }
    }
    fn name(&self) -> &str {
        match self {
            ActionLikeState::Action(s) => &s.name,
            ActionLikeState::Invocation(s) => &s.name,
        }
    }
    fn workflow_name(&self) -> Option<&str> {
        match self {
            ActionLikeState::Action(s) if s.kind == InstrumentationActionKind::ToolCall => {
                s.workflow_name.as_deref()
            }
            _ => None,
        }
    }
    fn attempt_index(&self) -> u32 {
        match self {
            ActionLikeState::Action(s) => s.attempt_index,
            ActionLikeState::Invocation(s) => s.attempt_index,
        }
    }
    fn step_index(&self) -> u32 {
        match self {
            ActionLikeState::Action(s) => s.step_index,
            ActionLikeState::Invocation(s) => s.step_index,
        }
    }
    fn turn_id(&self) -> &str {
        match self {
            ActionLikeState::Action(s) => &s.turn_id,
            ActionLikeState::Invocation(s) => &s.turn_id,
        }
    }
    fn root_session_id(&self) -> &str {
        match self {
            ActionLikeState::Action(s) => &s.root_session_id,
            ActionLikeState::Invocation(s) => &s.root_session_id,
        }
    }
    fn session_id(&self) -> &str {
        match self {
            ActionLikeState::Action(s) => &s.session_id,
            ActionLikeState::Invocation(s) => &s.session_id,
        }
    }
    fn span_id(&self) -> &str {
        match self {
            ActionLikeState::Action(s) => &s.span_id,
            ActionLikeState::Invocation(s) => &s.span_id,
        }
    }
    fn parent(&self) -> &adam_instrumentation::lifecycle::InstrumentationTraceContext {
        match self {
            ActionLikeState::Action(s) => &s.parent,
            ActionLikeState::Invocation(s) => &s.parent,
        }
    }
    fn start_time_ms(&self) -> f64 {
        match self {
            ActionLikeState::Action(s) => s.start_time_ms,
            ActionLikeState::Invocation(s) => s.start_time_ms,
        }
    }
    fn input_attribute(&self) -> Option<&str> {
        match self {
            ActionLikeState::Action(s) => s.input_attribute.as_deref(),
            ActionLikeState::Invocation(_) => None,
        }
    }
    fn channel_audience(&self) -> adam_protocol::ChannelAudience {
        let audience = match self {
            ActionLikeState::Action(s) => s.channel_audience,
            ActionLikeState::Invocation(s) => s.channel_audience,
        };
        audience.unwrap_or(adam_protocol::ChannelAudience::Unknown)
    }
}

pub struct AgentActionInstrumentation {
    input: AgentActionInstrumentationInput,
    by_attempt: Mutex<HashMap<String, HashSet<String>>>,
}

impl AgentActionInstrumentation {
    pub fn new(input: AgentActionInstrumentationInput) -> Self {
        Self {
            input,
            by_attempt: Mutex::new(HashMap::new()),
        }
    }

    pub async fn context_for(
        &self,
        session_id: &str,
        turn_id: &str,
        call_id: &str,
    ) -> Option<AgentActionContext> {
        let direct_key = action_idempotency_key(session_id, turn_id, call_id);
        if let Some(direct) = self.input.state_store.get_action(&direct_key).await {
            return Some(action_context(&direct));
        }
        let state = self
            .input
            .state_store
            .find_action(session_id, call_id)
            .await?;
        Some(action_context(&state))
    }

    pub async fn on_started(&self, event: &InstrumentationActionStartedEvent) {
        let Some(trace_context) = (self.input.resolve_trace_context)(event).await else {
            return;
        };
        if !is_sampled_trace(trace_context.trace_flags().to_u8() as u32) {
            return;
        }
        let existing = self
            .input
            .state_store
            .get_action(&event.idempotency_key)
            .await;
        let state = existing.unwrap_or_else(|| AgentActionTraceState {
            attempt_index: event.scope.attempt_index,
            call_id: event.call_id.clone(),
            channel_audience: Some(normalize_channel_audience(
                event
                    .scope
                    .channel_audience
                    .map(|a| serde_json::Value::String(a.as_str().to_string()))
                    .as_ref(),
            )),
            input_attribute: if self.input.record_inputs {
                event.input.as_ref().and_then(content_attribute)
            } else {
                None
            },
            is_workflow_tool: event.is_workflow_tool,
            kind: event.kind,
            name: event.name.clone(),
            parent: adam_instrumentation::lifecycle::InstrumentationTraceContext {
                is_remote: None,
                span_id: self
                    .input
                    .id_generator
                    .derive_span_id(&attempt_idempotency_key(&event.scope)),
                trace_flags: trace_context.trace_flags().to_u8() as u32,
                trace_id: trace_context.trace_id().to_string(),
            },
            root_session_id: event
                .scope
                .root_session_id
                .clone()
                .unwrap_or_else(|| event.scope.session_id.clone()),
            session_id: event.scope.session_id.clone(),
            span_id: self
                .input
                .id_generator
                .derive_span_id(&format!("action:{}", event.idempotency_key)),
            start_time_ms: now_ms(),
            step_index: event.scope.step_index,
            turn_id: event.scope.turn_id.clone(),
            workflow_name: None,
        });
        self.input
            .state_store
            .set_action(&event.idempotency_key, state.clone())
            .await;
        if event.is_workflow_tool == Some(true) {
            self.input
                .state_store
                .set_action_anchor(&event.idempotency_key, state)
                .await;
        }
        let mut by_attempt = self.by_attempt.lock().expect("not poisoned");
        by_attempt
            .entry(event.scope.attempt_id.clone())
            .or_default()
            .insert(event.idempotency_key.clone());
    }

    pub async fn on_completed(&self, event: &InstrumentationActionCompletedEvent) {
        let Some(state) = self
            .input
            .state_store
            .get_action(&event.idempotency_key)
            .await
        else {
            return;
        };
        self.finish_action_span_completed(&state, event);
        self.input
            .state_store
            .delete_action(&event.idempotency_key)
            .await;
        self.forget(&event.idempotency_key);
    }

    pub async fn on_failed(&self, event: &InstrumentationActionFailedEvent) {
        let Some(state) = self
            .input
            .state_store
            .get_action(&event.idempotency_key)
            .await
        else {
            return;
        };
        self.finish_action_span_failed(&state, event);
        self.input
            .state_store
            .delete_action(&event.idempotency_key)
            .await;
        self.forget(&event.idempotency_key);
    }

    pub async fn delete_for_session(&self, session_id: &str) {
        self.input
            .state_store
            .delete_actions(session_id, None)
            .await;
        self.input
            .state_store
            .delete_action_anchors(session_id)
            .await;
        self.input
            .state_store
            .delete_invocations(session_id, None)
            .await;
    }

    pub async fn fail_for_attempt(
        &self,
        scope: &InstrumentationAttemptScope,
        error: Option<&serde_json::Value>,
    ) {
        let keys: Vec<String> = {
            let mut by_attempt = self.by_attempt.lock().expect("not poisoned");
            by_attempt
                .remove(&scope.attempt_id)
                .map(|s| s.into_iter().collect())
                .unwrap_or_default()
        };
        for key in keys {
            let Some(state) = self.input.state_store.get_action(&key).await else {
                continue;
            };
            let mut span = self.start_span(ActionLikeState::Action(&state));
            record_serialized_span_error(&mut span, error, None);
            opentelemetry::trace::Span::end(&mut span);
            self.input.state_store.delete_action(&key).await;
        }
    }

    fn forget(&self, idempotency_key: &str) {
        let mut by_attempt = self.by_attempt.lock().expect("not poisoned");
        by_attempt.retain(|_, keys| {
            keys.remove(idempotency_key);
            !keys.is_empty()
        });
    }

    fn start_span(&self, state: ActionLikeState<'_>) -> SdkSpan {
        let invocation = is_agent_invocation(state.kind());
        let workflow_name = state.workflow_name();
        let span_name = match workflow_name {
            None => span_names::ACTION.to_string(),
            Some(name) => workflow_invocation_span_name(name),
        };

        let mut attributes = vec![
            KeyValue::new("agent.action.call_id", state.call_id().to_string()),
            KeyValue::new("agent.action.kind", action_kind_str(state.kind())),
            KeyValue::new("agent.action.name", state.name().to_string()),
            KeyValue::new("agent.framework.name", "eve"),
            KeyValue::new(
                "agent.framework.version",
                self.input.framework_version.clone(),
            ),
            KeyValue::new("agent.step.attempt", state.attempt_index() as i64),
            KeyValue::new("agent.step.index", state.step_index() as i64),
            KeyValue::new("agent.turn.id", state.turn_id().to_string()),
        ];
        for (key, value) in
            agent_span_naming_attributes(&span_name, workflow_name.map(|_| "invoke_workflow"))
        {
            attributes.push(KeyValue::new(key, value));
        }
        for (key, value) in
            agent_trace_identity_attributes(state.root_session_id(), state.session_id())
        {
            attributes.push(match value {
                crate::agent_otel_attributes::AgentTraceIdentityValue::String(s) => {
                    KeyValue::new(key, s)
                }
                crate::agent_otel_attributes::AgentTraceIdentityValue::Int(i) => {
                    KeyValue::new(key, i as i64)
                }
            });
        }
        if let Some(workflow_name) = workflow_name {
            attributes.push(KeyValue::new("gen_ai.operation.name", "invoke_workflow"));
            attributes.push(KeyValue::new(
                "gen_ai.workflow.name",
                workflow_name.to_string(),
            ));
        }
        if invocation {
            attributes.push(KeyValue::new("gen_ai.agent.name", state.name().to_string()));
            attributes.push(KeyValue::new("agent.invocation.role", "caller"));
        }

        let span_kind = if state.kind() == InstrumentationActionKind::RemoteAgentCall {
            SpanKind::Client
        } else {
            SpanKind::Internal
        };
        let start_time_ms = state.start_time_ms();
        let parent = state.parent();
        let mut builder = self
            .input
            .tracer
            .span_builder(span_names::ACTION.to_string())
            .with_attributes(attributes)
            .with_kind(span_kind)
            .with_start_time(
                std::time::UNIX_EPOCH + std::time::Duration::from_millis(start_time_ms as u64),
            );
        if let Ok(span_id) = opentelemetry::trace::SpanId::from_hex(state.span_id()) {
            builder = builder.with_span_id(span_id);
        }
        if let Ok(trace_id) = opentelemetry::trace::TraceId::from_hex(&parent.trace_id) {
            builder = builder.with_trace_id(trace_id);
        }
        let parent_cx = context_from_trace_context(parent, state.channel_audience());
        let mut span = builder.start_with_context(&self.input.tracer, &parent_cx);
        // eve starts every action as `agent.action` (what a sampler sees) and renames a workflow
        // tool's span to `invoke_workflow <name>` afterwards (`updateSpanName`).
        if workflow_name.is_some() {
            opentelemetry::trace::Span::update_name(&mut span, span_name);
        }
        if !invocation && let Some(input_attribute) = state.input_attribute() {
            opentelemetry::trace::Span::set_attribute(
                &mut span,
                KeyValue::new("gen_ai.tool.call.arguments", input_attribute.to_string()),
            );
        }
        span
    }

    fn finish_action_span_completed(
        &self,
        state: &AgentActionTraceState,
        event: &InstrumentationActionCompletedEvent,
    ) {
        let mut span = self.start_span(ActionLikeState::Action(state));
        opentelemetry::trace::Span::set_attribute(
            &mut span,
            KeyValue::new("agent.action.outcome", "completed"),
        );
        match &event.output {
            InstrumentationActionOutput::Error { error } => {
                record_action_error(&mut span, error.as_ref(), None);
            }
            InstrumentationActionOutput::Result { output } => {
                if let Some(usage) = &event.usage {
                    set_agent_usage(&mut span, usage);
                }
                if self.input.record_outputs && !is_agent_invocation(state.kind) {
                    let result = output.as_ref().and_then(content_attribute);
                    if let Some(result) = result {
                        opentelemetry::trace::Span::set_attribute(
                            &mut span,
                            KeyValue::new("gen_ai.tool.call.result", result),
                        );
                    }
                }
            }
        }
        opentelemetry::trace::Span::end_with_timestamp(
            &mut span,
            event
                .accepted_at_ms
                .map(|ms| std::time::UNIX_EPOCH + std::time::Duration::from_millis(ms as u64))
                .unwrap_or_else(std::time::SystemTime::now),
        );
    }

    fn finish_action_span_failed(
        &self,
        state: &AgentActionTraceState,
        event: &InstrumentationActionFailedEvent,
    ) {
        let mut span = self.start_span(ActionLikeState::Action(state));
        opentelemetry::trace::Span::set_attribute(
            &mut span,
            KeyValue::new("agent.action.outcome", outcome_str(event.outcome)),
        );
        if let Some(error_code) = &event.error_code {
            opentelemetry::trace::Span::set_attribute(
                &mut span,
                KeyValue::new("agent.action.error.code", error_code.clone()),
            );
        }
        record_action_error(&mut span, event.error.as_ref(), event.error_code.as_deref());
        opentelemetry::trace::Span::end_with_timestamp(
            &mut span,
            event
                .accepted_at_ms
                .map(|ms| std::time::UNIX_EPOCH + std::time::Duration::from_millis(ms as u64))
                .unwrap_or_else(std::time::SystemTime::now),
        );
    }

    pub fn finish_invocation_span(
        &self,
        state: &AgentInvocationTraceState,
        terminal: &AgentActionTraceTerminalState,
    ) {
        let mut span = self.start_span(ActionLikeState::Invocation(state));
        opentelemetry::trace::Span::set_attribute(
            &mut span,
            KeyValue::new("agent.action.outcome", outcome_str(terminal.outcome)),
        );
        if let Some(usage) = &terminal.usage {
            set_agent_usage(&mut span, usage);
        }
        if matches!(
            terminal.outcome,
            adam_instrumentation::lifecycle::InstrumentationActionOutcome::Failed
        ) {
            let error = if self.input.record_outputs && state.record_outputs == Some(true) {
                terminal.error.as_ref()
            } else {
                None
            };
            record_serialized_span_error(&mut span, error, None);
        }
        opentelemetry::trace::Span::end_with_timestamp(
            &mut span,
            terminal
                .accepted_at_ms
                .map(|ms| std::time::UNIX_EPOCH + std::time::Duration::from_millis(ms as u64))
                .unwrap_or_else(std::time::SystemTime::now),
        );
    }

    pub async fn flush_invocations(
        &self,
        session_id: Option<&str>,
        fallback: Option<&AgentActionTraceTerminalState>,
    ) {
        for invocation in self
            .input
            .state_store
            .find_invocations(session_id, None, None)
            .await
        {
            let terminal = invocation.terminal.as_ref().or(fallback);
            let Some(terminal) = terminal else {
                continue;
            };
            self.finish_invocation_span(&invocation, terminal);
            let key = action_idempotency_key(
                &invocation.session_id,
                &invocation.turn_id,
                &invocation.call_id,
            );
            self.input.state_store.delete_invocation(&key).await;
        }
    }
}

fn now_ms() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as f64)
        .unwrap_or(0.0)
}

fn action_kind_str(kind: InstrumentationActionKind) -> &'static str {
    match kind {
        InstrumentationActionKind::LoadSkill => "load-skill",
        InstrumentationActionKind::RemoteAgentCall => "remote-agent-call",
        InstrumentationActionKind::SubagentCall => "subagent-call",
        InstrumentationActionKind::ToolCall => "tool-call",
    }
}

fn outcome_str(
    outcome: adam_instrumentation::lifecycle::InstrumentationActionOutcome,
) -> &'static str {
    use adam_instrumentation::lifecycle::InstrumentationActionOutcome as O;
    match outcome {
        O::Abandoned => "abandoned",
        O::Cancelled => "cancelled",
        O::Completed => "completed",
        O::Failed => "failed",
        O::Rejected => "rejected",
    }
}

/// Keys a wire-serialized `Error` carries (`{ name, message, stack? }`, plus a `cause`).
const SERIALIZED_ERROR_KEYS: [&str; 4] = ["cause", "message", "name", "stack"];

/// Records an action's failure (`recordActionError`). An `Error` (on the wire, an object with
/// only its own `name`/`message`/`stack`/`cause`) is recorded as eve's `recordError` records it.
/// Any other serialized error, such as a background task's `{ code, message, detail }`, keeps its
/// detail: the status and `exception.message` carry the message followed by the capped JSON of
/// the whole value (`serializedErrorDetail`), named after the action's `errorCode`.
fn record_action_error(
    span: &mut impl opentelemetry::trace::Span,
    error: Option<&serde_json::Value>,
    error_type: Option<&str>,
) {
    let Some(error) = error else {
        record_serialized_span_error(span, None, error_type);
        return;
    };
    let is_error = error.as_object().is_some_and(|object| {
        object
            .get("message")
            .is_some_and(serde_json::Value::is_string)
            && object
                .keys()
                .all(|key| SERIALIZED_ERROR_KEYS.contains(&key.as_str()))
    });
    if is_error {
        record_serialized_span_error(span, Some(error), error_type);
        return;
    }
    match serialized_error_detail(error) {
        None => record_serialized_span_error(span, None, error_type),
        Some(detail) => record_agent_span_error(
            span,
            PolicyProjectedError::WithContent {
                name: error_type.unwrap_or("Error"),
                message: &detail,
                stack: None,
            },
        ),
    }
}

/// `serializedErrorDetail`.
fn serialized_error_detail(error: &serde_json::Value) -> Option<String> {
    if let Some(text) = error.as_str() {
        return text_content_attribute(text);
    }
    let serialized = content_attribute(error);
    let Some(message) = error
        .as_object()
        .and_then(|object| object.get("message"))
        .and_then(serde_json::Value::as_str)
    else {
        return serialized;
    };
    match serialized {
        None => text_content_attribute(message),
        Some(serialized) => text_content_attribute(&format!("{message}\n{serialized}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_instrumentation::lifecycle::InstrumentationAttemptScope;
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SimpleSpanProcessor};

    fn scope(session_id: &str, turn_id: &str, attempt_id: &str) -> InstrumentationAttemptScope {
        InstrumentationAttemptScope {
            channel_audience: Some(adam_protocol::ChannelAudience::Public),
            attempt_id: attempt_id.to_string(),
            attempt_index: 0,
            function_id: None,
            root_session_id: Some(session_id.to_string()),
            session_id: session_id.to_string(),
            step_index: 0,
            turn_id: turn_id.to_string(),
        }
    }

    fn sampled_context() -> SpanContext {
        SpanContext::new(
            opentelemetry::trace::TraceId::from_hex(&"a".repeat(32)).unwrap(),
            opentelemetry::trace::SpanId::from_hex(&"b".repeat(16)).unwrap(),
            opentelemetry::trace::TraceFlags::SAMPLED,
            false,
            opentelemetry::trace::TraceState::default(),
        )
    }

    fn instrumentation(
        exporter: InMemorySpanExporter,
    ) -> (AgentActionInstrumentation, Arc<dyn AgentTraceStateStore>) {
        let provider = SdkTracerProvider::builder()
            .with_span_processor(SimpleSpanProcessor::new(exporter))
            .build();
        let tracer = provider.tracer("test");
        let store: Arc<dyn AgentTraceStateStore> =
            Arc::new(crate::agent_trace_state::InMemoryAgentTraceStateStore::new());
        let resolve: ResolveTraceContextFn =
            Arc::new(|_event| Box::pin(async { Some(sampled_context()) }));
        (
            AgentActionInstrumentation::new(AgentActionInstrumentationInput {
                framework_version: "0.1.0".to_string(),
                id_generator: Arc::new(AgentSpanIdGenerator::new()),
                record_inputs: true,
                record_outputs: true,
                resolve_trace_context: resolve,
                state_store: store.clone(),
                tracer,
            }),
            store,
        )
    }

    #[tokio::test]
    async fn a_completed_tool_call_produces_one_span_with_the_expected_name_and_attributes() {
        let exporter = InMemorySpanExporter::default();
        let (instrumentation, _store) = instrumentation(exporter.clone());
        let scope = scope("s1", "t1", "a1");
        let started = InstrumentationActionStartedEvent {
            call_id: "c1".to_string(),
            idempotency_key: "action:s1:t1:c1".to_string(),
            input: Some(serde_json::json!({"query": "weather"})),
            is_workflow_tool: None,
            kind: InstrumentationActionKind::ToolCall,
            name: "get_weather".to_string(),
            scope: scope.clone(),
        };
        instrumentation.on_started(&started).await;

        let completed = InstrumentationActionCompletedEvent {
            accepted_at_ms: None,
            idempotency_key: "action:s1:t1:c1".to_string(),
            outcome: adam_instrumentation::InstrumentationActionCompletedOutcome::Completed,
            output: InstrumentationActionOutput::Result {
                output: Some(serde_json::json!({"tempF": 72})),
            },
            scope,
            usage: None,
        };
        instrumentation.on_completed(&completed).await;

        let spans = exporter.get_finished_spans().unwrap();
        assert_eq!(spans.len(), 1);
        let span = &spans[0];
        assert_eq!(span.name, span_names::ACTION);
        let has_call_id = span
            .attributes
            .iter()
            .any(|kv| kv.key.as_str() == "agent.action.call_id" && kv.value.as_str() == "c1");
        assert!(has_call_id);
        let has_outcome = span.attributes.iter().any(|kv| {
            kv.key.as_str() == "agent.action.outcome" && kv.value.as_str() == "completed"
        });
        assert!(has_outcome);
    }

    #[tokio::test]
    async fn an_unsampled_parent_never_starts_a_span() {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_span_processor(SimpleSpanProcessor::new(exporter.clone()))
            .build();
        let tracer = provider.tracer("test");
        let store: Arc<dyn AgentTraceStateStore> =
            Arc::new(crate::agent_trace_state::InMemoryAgentTraceStateStore::new());
        let unsampled_context = SpanContext::new(
            opentelemetry::trace::TraceId::from_hex(&"c".repeat(32)).unwrap(),
            opentelemetry::trace::SpanId::from_hex(&"d".repeat(16)).unwrap(),
            opentelemetry::trace::TraceFlags::default(),
            false,
            opentelemetry::trace::TraceState::default(),
        );
        let resolve: ResolveTraceContextFn = Arc::new(move |_event| {
            let context = unsampled_context.clone();
            Box::pin(async move { Some(context) })
        });
        let instrumentation = AgentActionInstrumentation::new(AgentActionInstrumentationInput {
            framework_version: "0.1.0".to_string(),
            id_generator: Arc::new(AgentSpanIdGenerator::new()),
            record_inputs: true,
            record_outputs: true,
            resolve_trace_context: resolve,
            state_store: store,
            tracer,
        });
        let started = InstrumentationActionStartedEvent {
            call_id: "c1".to_string(),
            idempotency_key: "action:s1:t1:c1".to_string(),
            input: None,
            is_workflow_tool: None,
            kind: InstrumentationActionKind::ToolCall,
            name: "get_weather".to_string(),
            scope: scope("s1", "t1", "a1"),
        };
        instrumentation.on_started(&started).await;
        assert!(exporter.get_finished_spans().unwrap().is_empty());
    }

    #[test]
    fn action_kind_and_outcome_strings_are_stable() {
        assert_eq!(
            action_kind_str(InstrumentationActionKind::ToolCall),
            "tool-call"
        );
        assert_eq!(
            outcome_str(adam_instrumentation::lifecycle::InstrumentationActionOutcome::Rejected),
            "rejected"
        );
    }
}
