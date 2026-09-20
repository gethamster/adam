//! Builds durable approval-wait spans under their originating runtime action
//! (`tracing/agent-approval-instrumentation.ts`).

use std::sync::Arc;

use adam_instrumentation::lifecycle::{
    InstrumentationHandlerContext, InstrumentationInputKind, InstrumentationInputOutcome,
    InstrumentationInputRequestedEvent, InstrumentationInputResolvedEvent,
};
use adam_protocol::ChannelAudience;
use adam_protocol::channel_audience::normalize_channel_audience;
use opentelemetry::trace::{Span as _, SpanContext, TraceContextExt, Tracer as _};
use opentelemetry::{Context, KeyValue};

use crate::agent_action_instrumentation::AgentActionContext;
use crate::agent_otel_attributes::{AgentTraceIdentityValue, agent_trace_identity_attributes};
use crate::agent_otel_content::content_attribute;
use crate::agent_span_contract::span_names;
use crate::agent_span_error::{PolicyProjectedError, record_agent_span_error};
use crate::agent_span_id_generator::AgentSpanIdGenerator;
use crate::agent_span_naming::agent_span_naming_attributes;
use crate::channel_audience_context::with_channel_audience;

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct AgentApprovalSpanState {
    action_call_id: String,
    action_name: String,
    attempt_index: u32,
    channel_audience: ChannelAudience,
    parent_span_id: String,
    parent_trace_flags: u32,
    parent_trace_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    request_attribute: Option<String>,
    request_id: String,
    root_session_id: String,
    session_id: String,
    start_time_ms: f64,
    step_index: u32,
    turn_id: String,
}

pub type ActionContextForFn = Arc<
    dyn Fn(&str, &str, &str) -> adam_definitions::BoxFuture<'static, Option<AgentActionContext>>
        + Send
        + Sync,
>;

pub struct AgentApprovalInstrumentationInput {
    pub action_context_for: ActionContextForFn,
    pub framework_version: String,
    pub id_generator: Arc<AgentSpanIdGenerator>,
    pub tracer: opentelemetry_sdk::trace::SdkTracer,
}

/// Handlers for `input.requested`/`input.resolved`, ready to register on a
/// [`adam_instrumentation::lifecycle::InstrumentationProviderDefinition`] (`createAgentApprovalInstrumentation`).
pub struct AgentApprovalInstrumentation {
    input: AgentApprovalInstrumentationInput,
}

impl AgentApprovalInstrumentation {
    pub fn new(input: AgentApprovalInstrumentationInput) -> Self {
        Self { input }
    }

    pub async fn on_requested(
        &self,
        event: &InstrumentationInputRequestedEvent,
        ctx: &InstrumentationHandlerContext,
    ) {
        if event.kind != InstrumentationInputKind::ToolApproval || ctx.state.get().is_some() {
            return;
        }
        let Some(parent) = (self.input.action_context_for)(
            &event.scope.session_id,
            &event.scope.turn_id,
            &event.action.call_id,
        )
        .await
        else {
            return;
        };
        let request_attribute = event
            .request
            .as_ref()
            .and_then(|r| content_attribute(&serde_json::to_value(r).unwrap_or_default()));
        let state = AgentApprovalSpanState {
            action_call_id: event.action.call_id.clone(),
            action_name: event.action.name.clone(),
            attempt_index: event.scope.attempt_index,
            channel_audience: normalize_channel_audience(
                event
                    .scope
                    .channel_audience
                    .map(|a| serde_json::Value::String(a.as_str().to_string()))
                    .as_ref(),
            ),
            parent_span_id: parent.span_context.span_id().to_string(),
            parent_trace_flags: parent.span_context.trace_flags().to_u8() as u32,
            parent_trace_id: parent.span_context.trace_id().to_string(),
            request_attribute,
            request_id: event.request_id.clone(),
            root_session_id: event
                .scope
                .root_session_id
                .clone()
                .unwrap_or_else(|| event.scope.session_id.clone()),
            session_id: event.scope.session_id.clone(),
            start_time_ms: now_ms(),
            step_index: event.scope.step_index,
            turn_id: event.scope.turn_id.clone(),
        };
        ctx.state.set(serde_json::to_value(state).ok());
    }

    pub fn on_resolved(
        &self,
        event: &InstrumentationInputResolvedEvent,
        ctx: &InstrumentationHandlerContext,
    ) {
        let Some(state) = ctx
            .state
            .get()
            .and_then(|v| serde_json::from_value::<AgentApprovalSpanState>(v).ok())
        else {
            return;
        };

        let mut attributes = vec![
            KeyValue::new("agent.action.call_id", state.action_call_id.clone()),
            KeyValue::new("agent.action.name", state.action_name.clone()),
            KeyValue::new("agent.approval.kind", "tool-approval"),
            KeyValue::new("agent.approval.outcome", outcome_str(event.outcome)),
            KeyValue::new("agent.approval.request_id", state.request_id.clone()),
            KeyValue::new("agent.framework.name", "eve"),
            KeyValue::new(
                "agent.framework.version",
                self.input.framework_version.clone(),
            ),
            KeyValue::new("agent.step.attempt", state.attempt_index as i64),
            KeyValue::new("agent.step.index", state.step_index as i64),
            KeyValue::new("agent.turn.id", state.turn_id.clone()),
        ];
        for (key, value) in agent_span_naming_attributes(span_names::APPROVAL, None) {
            attributes.push(KeyValue::new(key, value));
        }
        for (key, value) in
            agent_trace_identity_attributes(&state.root_session_id, &state.session_id)
        {
            attributes.push(match value {
                AgentTraceIdentityValue::String(s) => KeyValue::new(key, s),
                AgentTraceIdentityValue::Int(i) => KeyValue::new(key, i as i64),
            });
        }

        let span_id = self
            .input
            .id_generator
            .derive_span_id(&format!("approval:{}", event.idempotency_key));
        let parent_span_context = SpanContext::new(
            opentelemetry::trace::TraceId::from_hex(&state.parent_trace_id)
                .unwrap_or(opentelemetry::trace::TraceId::INVALID),
            opentelemetry::trace::SpanId::from_hex(&state.parent_span_id)
                .unwrap_or(opentelemetry::trace::SpanId::INVALID),
            opentelemetry::trace::TraceFlags::new(state.parent_trace_flags as u8),
            false,
            opentelemetry::trace::TraceState::default(),
        );
        let parent_cx = with_channel_audience(
            Context::new().with_remote_span_context(parent_span_context),
            state.channel_audience,
        );
        let builder = self
            .input
            .tracer
            .span_builder(span_names::APPROVAL.to_string())
            .with_attributes(attributes)
            .with_start_time(
                std::time::UNIX_EPOCH
                    + std::time::Duration::from_millis(state.start_time_ms as u64),
            )
            .with_span_id(span_id.parse_or_invalid());
        let mut span = builder.start_with_context(&self.input.tracer, &parent_cx);

        if let Some(request_attribute) = &state.request_attribute {
            span.set_attribute(KeyValue::new(
                "agent.approval.request",
                request_attribute.clone(),
            ));
        }
        if let Some(response) = &event.response
            && let Some(response_attribute) =
                content_attribute(&serde_json::to_value(response).unwrap_or_default())
        {
            span.set_attribute(KeyValue::new("agent.approval.response", response_attribute));
        }
        if event.outcome == InstrumentationInputOutcome::Failed {
            match &event.error {
                Some(error) => record_agent_span_error(
                    &mut span,
                    PolicyProjectedError::WithContent {
                        name: "Error",
                        message: &error.to_string(),
                        stack: None,
                    },
                ),
                None => record_agent_span_error(
                    &mut span,
                    PolicyProjectedError::TypeOnly {
                        error_type: "_OTHER",
                    },
                ),
            }
        }
        span.end();
    }
}

trait ParseOrInvalidSpanId {
    fn parse_or_invalid(&self) -> opentelemetry::trace::SpanId;
}

impl ParseOrInvalidSpanId for String {
    fn parse_or_invalid(&self) -> opentelemetry::trace::SpanId {
        opentelemetry::trace::SpanId::from_hex(self)
            .unwrap_or(opentelemetry::trace::SpanId::INVALID)
    }
}

fn now_ms() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as f64)
        .unwrap_or(0.0)
}

fn outcome_str(outcome: InstrumentationInputOutcome) -> &'static str {
    match outcome {
        InstrumentationInputOutcome::Answered => "answered",
        InstrumentationInputOutcome::Approved => "approved",
        InstrumentationInputOutcome::Cancelled => "cancelled",
        InstrumentationInputOutcome::Denied => "denied",
        InstrumentationInputOutcome::Failed => "failed",
        InstrumentationInputOutcome::Ignored => "ignored",
        InstrumentationInputOutcome::Invalid => "invalid",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_instrumentation::lifecycle::{
        InstrumentationAttemptScope, InstrumentationInputAction, InstrumentationInputResponse,
    };
    use adam_instrumentation::state::{InstrumentationStateOwner, instrumentation_state_slot};
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SimpleSpanProcessor};

    fn scope() -> InstrumentationAttemptScope {
        InstrumentationAttemptScope {
            channel_audience: Some(ChannelAudience::Public),
            attempt_id: "a1".into(),
            attempt_index: 0,
            function_id: None,
            root_session_id: Some("s1".into()),
            session_id: "s1".into(),
            step_index: 0,
            turn_id: "t1".into(),
        }
    }

    async fn in_scope<F: std::future::Future>(f: F) -> F::Output {
        use adam_context::container::{ContextContainer, scoped, share};
        scoped(share(ContextContainer::new()), f).await
    }

    #[tokio::test]
    async fn a_resolved_tool_approval_produces_one_span() {
        in_scope(async {
            let exporter = InMemorySpanExporter::default();
            let provider = SdkTracerProvider::builder()
                .with_span_processor(SimpleSpanProcessor::new(exporter.clone()))
                .build();
            let tracer = provider.tracer("test");
            let action_context_for: ActionContextForFn = Arc::new(|_session, _turn, _call| {
                Box::pin(async {
                    Some(AgentActionContext {
                        context: Context::new(),
                        span_context: SpanContext::new(
                            opentelemetry::trace::TraceId::from_hex(&"a".repeat(32)).unwrap(),
                            opentelemetry::trace::SpanId::from_hex(&"b".repeat(16)).unwrap(),
                            opentelemetry::trace::TraceFlags::SAMPLED,
                            false,
                            opentelemetry::trace::TraceState::default(),
                        ),
                    })
                })
            });
            let instrumentation =
                AgentApprovalInstrumentation::new(AgentApprovalInstrumentationInput {
                    action_context_for,
                    framework_version: "0.1.0".to_string(),
                    id_generator: Arc::new(AgentSpanIdGenerator::new()),
                    tracer,
                });

            let requested = InstrumentationInputRequestedEvent {
                action: InstrumentationInputAction {
                    call_id: "c1".into(),
                    name: "delete_file".into(),
                },
                idempotency_key: "input:s1:t1:r1".into(),
                kind: InstrumentationInputKind::ToolApproval,
                request: None,
                request_id: "r1".into(),
                scope: scope(),
            };
            let ctx = InstrumentationHandlerContext {
                state: instrumentation_state_slot(
                    "approvals",
                    "input:s1:t1:r1",
                    InstrumentationStateOwner::default(),
                ),
            };
            instrumentation.on_requested(&requested, &ctx).await;

            let resolved = InstrumentationInputResolvedEvent {
                error: None,
                idempotency_key: "input:s1:t1:r1".into(),
                kind: InstrumentationInputKind::ToolApproval,
                outcome: InstrumentationInputOutcome::Approved,
                request_id: "r1".into(),
                response: Some(InstrumentationInputResponse {
                    option_id: Some("yes".into()),
                    text: None,
                }),
                scope: scope(),
            };
            instrumentation.on_resolved(&resolved, &ctx);

            let spans = exporter.get_finished_spans().unwrap();
            assert_eq!(spans.len(), 1);
            assert_eq!(spans[0].name, span_names::APPROVAL);
            assert!(
                spans[0]
                    .attributes
                    .iter()
                    .any(|kv| kv.key.as_str() == "agent.approval.outcome"
                        && kv.value.as_str() == "approved")
            );
        })
        .await;
    }
}
