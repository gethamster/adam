//! Instrumentation for one model-free, policy-admitted compiled tool execution.

use std::sync::Arc;

use adam_context::{SharedContext, scoped};
use adam_definitions::BoxFuture;
use adam_definitions::tool::{ToolError, ToolOutcome};
use adam_instrumentation::dispatch::InstrumentationHooks;
use adam_instrumentation::lifecycle::{
    InstrumentationAttemptScope, InstrumentationEvent, InstrumentationToolCallCompletedEvent,
    InstrumentationToolCallFailedEvent, InstrumentationToolCallStartedEvent,
    InstrumentationToolOutput,
};
use adam_protocol::JsonValue;
use adam_protocol::instrumentation::{
    InstrumentationContentContext, InstrumentationDecision, apply_live_delivery_audience_ceiling,
    default_content_capture,
};
use adam_session::session::instrumentation::{
    BindStandaloneToolInput, StandaloneToolInstrumentation,
};
use adam_tracing::agent_tool_instrumentation::{
    AgentToolInstrumentation, AgentToolInstrumentationInput, ToolTerminal,
};
use opentelemetry::Context;
use opentelemetry::trace::{
    FutureExt, SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState,
};

use crate::runtime::{
    ExecutionInstrumentation, bind_session_instrumentation, resolve_step_instrumentation_decision,
};

pub(crate) fn bind(
    input: BindStandaloneToolInput<'_>,
) -> Option<Arc<dyn StandaloneToolInstrumentation>> {
    let execution = bind_session_instrumentation(
        input.ctx,
        input.agent_name,
        input.session_id,
        input.session_id,
    )?;
    let session = execution.read_session_context();
    let hooks = execution.bind_hooks(&session);
    let runtime = execution.runtime();
    let settings = runtime.otel_settings();
    let decision = resolve_step_instrumentation_decision(
        settings.as_ref(),
        input.agent_name,
        &session.conversation,
        session.trace_seed.as_ref(),
        None,
    )
    .map(|decision| {
        apply_live_delivery_audience_ceiling(
            decision,
            session.audience,
            session.forwarded_trace_policy.as_ref(),
            session.conversation.environment,
        )
    });
    let default = default_content_capture(
        InstrumentationContentContext {
            audience: session.audience,
            environment: session.conversation.environment,
        },
        session.forwarded_trace_policy.map(|policy| policy.ceiling),
    );
    let (inputs, outputs) = match decision {
        Some(InstrumentationDecision::Drop) => (false, false),
        Some(InstrumentationDecision::Record {
            record_inputs,
            record_outputs,
        }) => (record_inputs, record_outputs),
        None => (default.record_inputs, default.record_outputs),
    };
    let tools = if decision != Some(InstrumentationDecision::Drop) {
        runtime
            .standalone_tool_tracer()
            .zip(runtime.id_generator.clone())
            .map(|(tracer, id_generator)| {
                Arc::new(AgentToolInstrumentation::new(
                    AgentToolInstrumentationInput {
                        action_context_for: Arc::new(|_, _, _| Box::pin(async { None })),
                        resolve_fallback: Arc::new(|_| None),
                        id_generator,
                        record_inputs: inputs
                            && settings
                                .as_ref()
                                .is_some_and(|settings| settings.record_inputs),
                        record_outputs: outputs
                            && settings
                                .as_ref()
                                .is_some_and(|settings| settings.record_outputs),
                        tracer,
                    },
                ))
            })
    } else {
        None
    };
    // Capture the real caller before its actor is spawned. The initialized session seed is a
    // fallback only; it must not replace a currently executing tool's native parent.
    let mut parent = Context::current();
    if !parent.span().span_context().is_valid()
        && let Some(seed) = &session.trace_seed
        && let (Ok(trace), Ok(span)) = (
            TraceId::from_hex(&seed.trace_id),
            SpanId::from_hex(&seed.span_id),
        )
    {
        parent = parent.with_remote_span_context(SpanContext::new(
            trace,
            span,
            TraceFlags::new(seed.trace_flags as u8),
            true,
            TraceState::default(),
        ));
    }
    Some(Arc::new(StandaloneTool {
        ctx: input.ctx.clone(),
        execution,
        hooks,
        tools,
        parent,
        scope: InstrumentationAttemptScope {
            channel_audience: Some(session.audience),
            // This is one native invocation scope, not a fabricated durable turn or model event.
            attempt_id: format!("standalone:{}:{}", input.session_id, input.call_id),
            attempt_index: 0,
            function_id: Some(input.agent_name.to_owned()),
            root_session_id: Some(input.session_id.to_owned()),
            session_id: input.session_id.to_owned(),
            step_index: 0,
            turn_id: format!("standalone:{}", input.call_id),
        },
        key: format!("standalone:{}:{}:tool", input.session_id, input.call_id),
        call_id: input.call_id.to_owned(),
        tool_name: input.tool_name.to_owned(),
    }))
}

struct StandaloneTool {
    ctx: SharedContext,
    execution: ExecutionInstrumentation,
    hooks: InstrumentationHooks,
    tools: Option<Arc<AgentToolInstrumentation>>,
    parent: Context,
    scope: InstrumentationAttemptScope,
    key: String,
    call_id: String,
    tool_name: String,
}

// Dropping a caller cannot leave an SDK span open. This owns only this invocation's lookup map.
struct FinishTool(Option<Arc<AgentToolInstrumentation>>, String);
impl Drop for FinishTool {
    fn drop(&mut self) {
        if let Some(tools) = &self.0 {
            tools.drain(&self.1, None);
        }
    }
}

impl StandaloneToolInstrumentation for StandaloneTool {
    fn execute(
        &self,
        input: JsonValue,
        future: BoxFuture<'static, Result<ToolOutcome, ToolError>>,
    ) -> BoxFuture<'static, Result<ToolOutcome, ToolError>> {
        let (ctx, parent, hooks, tools) = (
            self.ctx.clone(),
            self.parent.clone(),
            self.hooks.clone(),
            self.tools.clone(),
        );
        let (scope, key, call_id, tool_name) = (
            self.scope.clone(),
            self.key.clone(),
            self.call_id.clone(),
            self.tool_name.clone(),
        );
        Box::pin(async move {
            let outer_parent = parent.clone();
            scoped(ctx, async move {
                let started = InstrumentationToolCallStartedEvent {
                    call_id,
                    idempotency_key: key.clone(),
                    scope: scope.clone(),
                    tool_name,
                    input: hooks
                        .captures_inputs
                        .unwrap_or(hooks.captures_content)
                        .then_some(input),
                };
                hooks
                    .publish(InstrumentationEvent::ToolCallStarted(started.clone()))
                    .await;
                let child = tools
                    .as_ref()
                    .and_then(|tools| tools.on_started_with_parent(started, parent.clone()))
                    .unwrap_or(parent);
                let _finish = FinishTool(tools.clone(), scope.attempt_id.clone());
                let result = match future.with_context(child).await {
                    Ok(ToolOutcome::Stream(_)) => Err(ToolError::message(
                        "standalone instrumentation requires a drained tool result",
                    )),
                    result => result,
                };
                // The owning execution path drains streams before returning. Never export an
                // unexpected stream or call it a completed value.
                let output = if hooks.captures_outputs.unwrap_or(hooks.captures_content) {
                    match &result {
                        Ok(ToolOutcome::Value(value)) => Some(value.clone()),
                        Ok(ToolOutcome::Authorization(signal)) => Some(
                            adam_harness::authorization::model_facing_authorization_output(signal),
                        ),
                        Ok(ToolOutcome::Stream(_)) | Err(_) => None,
                    }
                } else {
                    None
                };
                let terminal = match &result {
                    Ok(_) => ToolTerminal::Completed(InstrumentationToolCallCompletedEvent {
                        idempotency_key: key,
                        scope,
                        output: InstrumentationToolOutput::Result { output },
                    }),
                    // Native error ownership stays in the result. No exception text is exported.
                    Err(_) => ToolTerminal::Failed(InstrumentationToolCallFailedEvent {
                        idempotency_key: key,
                        scope,
                        error: None,
                    }),
                };
                if let Some(tools) = &tools {
                    // End execute timing before authored instrumentation handlers/outer cleanup.
                    let local = match &terminal {
                        ToolTerminal::Completed(event) => ToolTerminal::Completed(event.clone()),
                        ToolTerminal::Failed(event) => ToolTerminal::Failed(event.clone()),
                    };
                    tools.on_terminal(local).await;
                }
                hooks
                    .publish(match terminal {
                        ToolTerminal::Completed(event) => {
                            InstrumentationEvent::ToolCallCompleted(event)
                        }
                        ToolTerminal::Failed(event) => InstrumentationEvent::ToolCallFailed(event),
                    })
                    .await;
                result
            })
            .with_context(outer_parent)
            .await
        })
    }

    fn finish(&self) -> BoxFuture<'_, ()> {
        Box::pin(async { self.execution.flush().await })
    }
}
