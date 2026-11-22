//! eve's structural and GenAI span provider (`tracing/agent-otel-provider.ts`).
//!
//! [`create_agent_otel_instrumentation`] composes the five per-concern instrumentations
//! `adam-tracing` already ports (actions, approvals, tools, memory, channel deliveries) plus the
//! session/turn context into one [`InstrumentationProviderDefinition`], and owns the two span
//! families that only exist here: `agent.step` and `chat <model>`.
//!
//! Like eve's, the provider carries a `projectEvent` hook
//! ([`InstrumentationProviderDefinition::project_event`]) that the bus applies to the provider's
//! visible event before any handler runs (see `AgentOtelState::project_event`).

use std::collections::HashMap;
use std::sync::Arc;

use adam_context::keys::SESSION_TRACE_SEED_KEY;
use adam_context::{ContextReaderExt, current_context};
use adam_definitions::BoxFuture;
use adam_instrumentation::content::without_instrumentation_content;
use adam_instrumentation::content_policy::{
    InstrumentationEventForTraceDecisionOptions, instrumentation_event_for_trace_decision,
};
use adam_instrumentation::dispatch::InstrumentationHooks;
use adam_instrumentation::lifecycle::{
    InstrumentationActionOutcome, InstrumentationActionStartedEvent, InstrumentationAttemptScope,
    InstrumentationEvent, InstrumentationEventKind, InstrumentationHandlerContext,
    InstrumentationModelCallStartedEvent, InstrumentationProviderDefinition,
    InstrumentationSessionStartedEvent, InstrumentationStepAttemptMetadataEvent,
    InstrumentationStepAttemptStartedEvent, InstrumentationTraceSeed,
    InstrumentationTurnStartedEvent, attempt_idempotency_key,
};
use adam_instrumentation::trace_policy::{
    TraceCapturePolicy, TracePolicyDecision, resolve_trace_policy_decision,
};
use adam_protocol::ChannelAudience;
use adam_protocol::channel_audience::normalize_channel_audience;
use adam_protocol::conversation::ConversationEnvironment;
use adam_protocol::instrumentation::{
    InstrumentationContentContext, InstrumentationDecision, apply_live_delivery_audience_ceiling,
    intersect_instrumentation_decisions, read_instrumentation_decision,
    resolve_forwarded_trace_seed,
};
use adam_tracing::agent_action_instrumentation::{
    AgentActionInstrumentation, AgentActionInstrumentationInput,
};
use adam_tracing::agent_approval_instrumentation::{
    ActionContextForFn, AgentApprovalInstrumentation, AgentApprovalInstrumentationInput,
};
use adam_tracing::agent_channel_delivery_instrumentation::{
    AgentChannelDeliveryInstrumentation, AgentChannelDeliveryInstrumentationInput,
};
use adam_tracing::agent_memory_instrumentation::{
    AgentMemoryInstrumentation, AgentMemoryInstrumentationInput, TerminalMemoryEvent,
};
use adam_tracing::agent_otel_attributes::{
    AgentTraceIdentityValue, agent_trace_identity_attributes,
};
use adam_tracing::agent_otel_content::{
    content_attribute, gen_ai_input_messages_attribute, gen_ai_output_messages_attribute,
    gen_ai_system_instructions_attribute, system_prompt_attribute, text_content_attribute,
    tool_results_content_attribute,
};
use adam_tracing::agent_otel_runtime_context::{
    AgentActivationAttributesInput, SpanAttributeValue, agent_activation_attributes,
    runtime_context_attributes,
};
use adam_tracing::agent_otel_session_context::{
    AgentOtelSessionContext, AgentOtelSessionContextInput,
};
use adam_tracing::agent_otel_usage::{
    read_gateway_cost, set_agent_invocation_usage, set_agent_usage, set_gen_ai_usage,
};
use adam_tracing::agent_span_contract::{
    SamplesTraceFn, agent_invocation_span_name, model_span_name, span_names,
};
use adam_tracing::agent_span_error::{PolicyProjectedError, record_agent_span_error};
use adam_tracing::agent_span_id_generator::AgentSpanIdGenerator;
use adam_tracing::agent_span_naming::agent_span_naming_attributes;
use adam_tracing::agent_tool_instrumentation::{
    AgentToolInstrumentation, AgentToolInstrumentationInput, ToolTerminal,
};
use adam_tracing::agent_trace_context::mark_agent_trace_context;
use adam_tracing::agent_trace_state::{
    AgentActionTraceTerminalState, AgentTraceStateStore, AgentTurnTraceState,
    AgentTurnTraceTerminal, TurnSettledKind,
};
use adam_tracing::channel_audience_context::with_channel_audience;
use adam_tracing::error_content_context::with_error_content;
use adam_tracing::sampled_trace::is_sampled_trace;
use adam_tracing::suppress_tracing::suppress_tracing;
use opentelemetry::Context as OtelContext;
use opentelemetry::KeyValue;
use opentelemetry::trace::{
    Link, Span, SpanContext, SpanId, SpanKind, TraceContextExt, TraceFlags, TraceId, TraceState,
    Tracer,
};
use opentelemetry_sdk::trace::{SdkTracer, Span as SdkSpan};
use parking_lot::Mutex;

use crate::runtime::{
    FlushFn, InstrumentationContextRunner, InstrumentationOperation, PrepareSessionTraceFn,
    PrepareTurnTraceFn,
};

/// `AgentOtelInstrumentationInput`.
pub struct AgentOtelInstrumentationInput {
    pub environment: ConversationEnvironment,
    /// Whether any destination records model and tool inputs.
    pub record_inputs: bool,
    /// Whether any destination records model and tool outputs.
    pub record_outputs: bool,
    pub framework_version: String,
    pub id_generator: Arc<AgentSpanIdGenerator>,
    pub samples_trace: Option<SamplesTraceFn>,
    pub state_store: Arc<dyn AgentTraceStateStore>,
    pub tracer: SdkTracer,
    pub trace_policy: Option<TraceCapturePolicy>,
}

/// OTel event definition and its trusted framework context runner
/// (`AgentOtelInstrumentation`).
pub struct AgentOtelInstrumentation {
    pub hook: InstrumentationProviderDefinition,
    /// The memory-span lifecycle, exposed so a memory provider can run its own operation body
    /// under the span (`runInContext`'s `memory.operation` branch).
    pub memory: Arc<AgentMemoryInstrumentation>,
    pub prepare_session_trace: PrepareSessionTraceFn,
    pub prepare_turn_trace: PrepareTurnTraceFn,
    pub run_in_context: Arc<dyn InstrumentationContextRunner>,
    pub flush_settled_invocations: FlushFn,
}

struct SpanState {
    context: OtelContext,
    span: SdkSpan,
}

struct AgentOtelState {
    input: AgentOtelInstrumentationInput,
    actions: Arc<AgentActionInstrumentation>,
    approvals: AgentApprovalInstrumentation,
    tools: Arc<AgentToolInstrumentation>,
    memory: Arc<AgentMemoryInstrumentation>,
    channel_deliveries: AgentChannelDeliveryInstrumentation,
    session_context: Arc<AgentOtelSessionContext>,
    /// Attempt scopes seen on `step.attempt.started`, keyed by attempt id
    /// (eve's `attemptScopes` map).
    attempt_scopes: Mutex<HashMap<String, InstrumentationAttemptScope>>,
    /// The open `agent.step` span per attempt (eve's `steps` WeakMap).
    steps: Mutex<HashMap<String, SpanState>>,
    /// Open `chat <model>` spans per attempt, keyed by model-call idempotency key.
    model_spans: Mutex<HashMap<String, HashMap<String, SpanState>>>,
    /// The OTel context each in-flight model call runs inside (eve's `executionContexts`).
    execution_contexts: Mutex<HashMap<String, HashMap<String, OtelContext>>>,
}

/// Creates OTel instrumentation for eve's structural and GenAI spans
/// (`createAgentOtelInstrumentation`).
pub fn create_agent_otel_instrumentation(
    input: AgentOtelInstrumentationInput,
) -> AgentOtelInstrumentation {
    let state_store = input.state_store.clone();
    let actions_store = state_store.clone();
    let actions = Arc::new(AgentActionInstrumentation::new(
        AgentActionInstrumentationInput {
            framework_version: input.framework_version.clone(),
            id_generator: input.id_generator.clone(),
            record_inputs: input.record_inputs,
            record_outputs: input.record_outputs,
            resolve_trace_context: Arc::new(move |event: &InstrumentationActionStartedEvent| {
                let store = actions_store.clone();
                let session_id = event.scope.session_id.clone();
                let turn_id = event.scope.turn_id.clone();
                Box::pin(async move {
                    store
                        .get_turn(&session_id, &turn_id)
                        .await
                        .map(|turn| turn.context)
                })
            }),
            state_store: state_store.clone(),
            tracer: input.tracer.clone(),
        },
    ));
    let action_context_for: ActionContextForFn = {
        let actions = actions.clone();
        Arc::new(move |session_id: &str, turn_id: &str, call_id: &str| {
            let actions = actions.clone();
            let session_id = session_id.to_string();
            let turn_id = turn_id.to_string();
            let call_id = call_id.to_string();
            Box::pin(async move { actions.context_for(&session_id, &turn_id, &call_id).await })
        })
    };
    let approvals = AgentApprovalInstrumentation::new(AgentApprovalInstrumentationInput {
        action_context_for: action_context_for.clone(),
        framework_version: input.framework_version.clone(),
        id_generator: input.id_generator.clone(),
        tracer: input.tracer.clone(),
    });
    let steps: Mutex<HashMap<String, SpanState>> = Mutex::new(HashMap::new());
    let state = Arc::new_cyclic(|weak: &std::sync::Weak<AgentOtelState>| {
        let fallback_weak = weak.clone();
        let tools = Arc::new(AgentToolInstrumentation::new(
            AgentToolInstrumentationInput {
                action_context_for: action_context_for.clone(),
                id_generator: input.id_generator.clone(),
                record_inputs: input.record_inputs,
                record_outputs: input.record_outputs,
                resolve_fallback: Arc::new(move |event| {
                    let state = fallback_weak.upgrade()?;
                    let steps = state.steps.lock();
                    let step = steps.get(&event.scope.attempt_id)?;
                    Some((step.context.clone(), step.span.span_context().clone()))
                }),
                tracer: input.tracer.clone(),
            },
        ));
        let memory = Arc::new(AgentMemoryInstrumentation::new(
            AgentMemoryInstrumentationInput {
                environment: input.environment,
                record_outputs: input.record_outputs,
                state_store: state_store.clone(),
                tracer: input.tracer.clone(),
            },
        ));
        let channel_deliveries =
            AgentChannelDeliveryInstrumentation::new(AgentChannelDeliveryInstrumentationInput {
                record_inputs: input.record_inputs,
                state_store: state_store.clone(),
            });
        let session_context =
            Arc::new(AgentOtelSessionContext::new(AgentOtelSessionContextInput {
                environment: input.environment,
                framework_version: input.framework_version.clone(),
                id_generator: input.id_generator.clone(),
                samples_trace: input.samples_trace.clone(),
                state_store: state_store.clone(),
                trace_policy: input.trace_policy.clone(),
            }));
        AgentOtelState {
            input,
            actions,
            approvals,
            tools,
            memory,
            channel_deliveries,
            session_context,
            attempt_scopes: Mutex::new(HashMap::new()),
            steps,
            model_spans: Mutex::new(HashMap::new()),
            execution_contexts: Mutex::new(HashMap::new()),
        }
    });

    let hook = build_hook(state.clone());
    let prepare_session_state = state.clone();
    let prepare_turn_state = state.clone();
    let flush_state = state.clone();
    AgentOtelInstrumentation {
        hook,
        memory: state.memory.clone(),
        prepare_session_trace: Arc::new(move |event: InstrumentationSessionStartedEvent| {
            let state = prepare_session_state.clone();
            Box::pin(async move {
                let seed = state.session_context.prepare_session_trace(&event).await;
                state.narrow_tools(&event.session_id, seed.decision);
                seed
            })
        }),
        prepare_turn_trace: Arc::new(move |event: InstrumentationTurnStartedEvent| {
            let state = prepare_turn_state.clone();
            Box::pin(async move {
                let seed = state.session_context.prepare_turn_trace(&event).await;
                state.narrow_tools(&event.session_id, seed.decision);
                seed
            })
        }),
        run_in_context: state.clone(),
        flush_settled_invocations: Arc::new(move || {
            let state = flush_state.clone();
            Box::pin(async move { state.actions.flush_invocations(None, None).await })
        }),
    }
}

fn handler(
    state: Arc<AgentOtelState>,
    run: fn(
        Arc<AgentOtelState>,
        InstrumentationEvent,
        InstrumentationHandlerContext,
    ) -> BoxFuture<'static, ()>,
) -> adam_instrumentation::lifecycle::InstrumentationEventHandler {
    Arc::new(move |event, ctx| run(state.clone(), event, ctx))
}

fn build_hook(state: Arc<AgentOtelState>) -> InstrumentationProviderDefinition {
    let mut events: HashMap<
        InstrumentationEventKind,
        adam_instrumentation::lifecycle::InstrumentationEventHandler,
    > = HashMap::new();

    events.insert(
        InstrumentationEventKind::SessionStarted,
        handler(state.clone(), |state, event, _ctx| {
            Box::pin(async move {
                let InstrumentationEvent::SessionStarted(event) = event else {
                    return;
                };
                state.session_context.prepare_session_trace(&event).await;
            })
        }),
    );
    for kind in [
        InstrumentationEventKind::SessionCompleted,
        InstrumentationEventKind::SessionWaiting,
        InstrumentationEventKind::SessionFailed,
    ] {
        events.insert(
            kind,
            handler(state.clone(), |state, event, _ctx| {
                Box::pin(async move {
                    state.on_session_transition(event).await;
                })
            }),
        );
    }
    events.insert(
        InstrumentationEventKind::TurnStarted,
        handler(state.clone(), |state, event, _ctx| {
            Box::pin(async move {
                let InstrumentationEvent::TurnStarted(event) = event else {
                    return;
                };
                state.session_context.prepare_turn_trace(&event).await;
            })
        }),
    );
    for kind in [
        InstrumentationEventKind::TurnCompleted,
        InstrumentationEventKind::TurnCancelled,
        InstrumentationEventKind::TurnFailed,
    ] {
        events.insert(
            kind,
            handler(state.clone(), |state, event, _ctx| {
                Box::pin(async move {
                    state.on_turn_terminal(event).await;
                })
            }),
        );
    }
    events.insert(
        InstrumentationEventKind::StepAttemptStarted,
        handler(state.clone(), |state, event, _ctx| {
            Box::pin(async move {
                let InstrumentationEvent::StepAttemptStarted(event) = event else {
                    return;
                };
                state.on_step_started(event).await;
            })
        }),
    );
    for kind in [
        InstrumentationEventKind::StepAttemptCompleted,
        InstrumentationEventKind::StepAttemptFailed,
    ] {
        events.insert(
            kind,
            handler(state.clone(), |state, event, _ctx| {
                Box::pin(async move {
                    state.on_step_terminal(event).await;
                })
            }),
        );
    }
    events.insert(
        InstrumentationEventKind::StepAttemptMetadata,
        handler(state.clone(), |state, event, _ctx| {
            Box::pin(async move {
                let InstrumentationEvent::StepAttemptMetadata(event) = event else {
                    return;
                };
                state.on_step_metadata(&event);
            })
        }),
    );
    events.insert(
        InstrumentationEventKind::ModelCallStarted,
        handler(state.clone(), |state, event, _ctx| {
            Box::pin(async move {
                let InstrumentationEvent::ModelCallStarted(event) = event else {
                    return;
                };
                state.on_model_call_started(&event);
            })
        }),
    );
    for kind in [
        InstrumentationEventKind::ModelCallCompleted,
        InstrumentationEventKind::ModelCallFailed,
        InstrumentationEventKind::ModelCallAbandoned,
    ] {
        events.insert(
            kind,
            handler(state.clone(), |state, event, _ctx| {
                Box::pin(async move {
                    state.on_model_call_terminal(event).await;
                })
            }),
        );
    }
    events.insert(
        InstrumentationEventKind::ActionStarted,
        handler(state.clone(), |state, event, _ctx| {
            Box::pin(async move {
                let InstrumentationEvent::ActionStarted(event) = event else {
                    return;
                };
                state.actions.on_started(&event).await;
                state.tools.action_started(&event).await;
            })
        }),
    );
    events.insert(
        InstrumentationEventKind::ActionCompleted,
        handler(state.clone(), |state, event, _ctx| {
            Box::pin(async move {
                let InstrumentationEvent::ActionCompleted(event) = event else {
                    return;
                };
                state.actions.on_completed(&event).await;
            })
        }),
    );
    events.insert(
        InstrumentationEventKind::ActionFailed,
        handler(state.clone(), |state, event, _ctx| {
            Box::pin(async move {
                let InstrumentationEvent::ActionFailed(event) = event else {
                    return;
                };
                state.actions.on_failed(&event).await;
            })
        }),
    );
    events.insert(
        InstrumentationEventKind::ToolCallStarted,
        handler(state.clone(), |state, event, _ctx| {
            Box::pin(async move {
                let InstrumentationEvent::ToolCallStarted(event) = event else {
                    return;
                };
                state.tools.on_started(event).await;
            })
        }),
    );
    events.insert(
        InstrumentationEventKind::ToolCallCompleted,
        handler(state.clone(), |state, event, _ctx| {
            Box::pin(async move {
                let InstrumentationEvent::ToolCallCompleted(event) = event else {
                    return;
                };
                state
                    .tools
                    .on_terminal(ToolTerminal::Completed(event))
                    .await;
            })
        }),
    );
    events.insert(
        InstrumentationEventKind::ToolCallFailed,
        handler(state.clone(), |state, event, _ctx| {
            Box::pin(async move {
                let InstrumentationEvent::ToolCallFailed(event) = event else {
                    return;
                };
                state.tools.on_terminal(ToolTerminal::Failed(event)).await;
            })
        }),
    );
    events.insert(
        InstrumentationEventKind::InputRequested,
        handler(state.clone(), |state, event, ctx| {
            Box::pin(async move {
                let InstrumentationEvent::InputRequested(event) = event else {
                    return;
                };
                state.approvals.on_requested(&event, &ctx).await;
            })
        }),
    );
    events.insert(
        InstrumentationEventKind::InputResolved,
        handler(state.clone(), |state, event, ctx| {
            Box::pin(async move {
                let InstrumentationEvent::InputResolved(event) = event else {
                    return;
                };
                state.approvals.on_resolved(&event, &ctx);
            })
        }),
    );
    events.insert(
        InstrumentationEventKind::MemoryOperationStarted,
        handler(state.clone(), |state, event, _ctx| {
            Box::pin(async move {
                let InstrumentationEvent::MemoryOperationStarted(event) = event else {
                    return;
                };
                state.memory.on_started(&event).await;
            })
        }),
    );
    events.insert(
        InstrumentationEventKind::MemoryOperationCompleted,
        handler(state.clone(), |state, event, _ctx| {
            Box::pin(async move {
                let InstrumentationEvent::MemoryOperationCompleted(event) = event else {
                    return;
                };
                state
                    .memory
                    .handle_terminal(TerminalMemoryEvent::Completed(event))
                    .await;
            })
        }),
    );
    events.insert(
        InstrumentationEventKind::MemoryOperationFailed,
        handler(state.clone(), |state, event, _ctx| {
            Box::pin(async move {
                let InstrumentationEvent::MemoryOperationFailed(event) = event else {
                    return;
                };
                state
                    .memory
                    .handle_terminal(TerminalMemoryEvent::Failed(event))
                    .await;
            })
        }),
    );
    events.insert(
        InstrumentationEventKind::ChannelDeliveryStarted,
        handler(state.clone(), |state, event, ctx| {
            Box::pin(async move {
                let InstrumentationEvent::ChannelDeliveryStarted(event) = event else {
                    return;
                };
                state.channel_deliveries.on_started(&event, &ctx).await;
            })
        }),
    );
    for kind in [
        InstrumentationEventKind::ChannelDeliveryCompleted,
        InstrumentationEventKind::ChannelDeliveryCancelled,
        InstrumentationEventKind::ChannelDeliveryFailed,
    ] {
        events.insert(
            kind,
            handler(state.clone(), |state, event, ctx| {
                Box::pin(async move {
                    let (InstrumentationEvent::ChannelDeliveryCompleted(event)
                    | InstrumentationEvent::ChannelDeliveryCancelled(event)
                    | InstrumentationEvent::ChannelDeliveryFailed(event)) = event
                    else {
                        return;
                    };
                    let active = current_context()
                        .and_then(|ctx| {
                            let guard = ctx.lock();
                            guard
                                .get(&adam_context::keys::ACTIVE_CHANNEL_DELIVERIES_KEY)
                                .cloned()
                        })
                        .unwrap_or_default();
                    state
                        .channel_deliveries
                        .on_terminal(&event, &ctx, &active)
                        .await;
                })
            }),
        );
    }

    let flush_state = state.clone();
    let record_inputs = state.input.record_inputs;
    let record_outputs = state.input.record_outputs;
    let project_state = state.clone();
    InstrumentationProviderDefinition {
        name: "eve.otel".to_string(),
        state_namespace: None,
        project_event: Some(Arc::new(move |event| {
            let state = project_state.clone();
            Box::pin(async move { state.project_event(event).await })
        })),
        trace_policy: Some(Arc::new(move |_trace| {
            Ok(TracePolicyDecision::Emit {
                record_inputs,
                record_outputs,
            })
        })),
        events,
        flush: Some(Arc::new(move || {
            let state = flush_state.clone();
            Box::pin(async move { state.actions.flush_invocations(None, None).await })
        })),
        shutdown: None,
    }
}

impl InstrumentationContextRunner for AgentOtelState {
    fn operation_context<'a>(
        &'a self,
        operation: &'a InstrumentationOperation,
    ) -> BoxFuture<'a, Option<OtelContext>> {
        Box::pin(async move {
            // A memory operation's body runs under `AgentMemoryInstrumentation::run_in_context`,
            // which attaches the memory span's own context around the provider call. That
            // attachment holds a non-`Send` `ContextGuard` across the body, so it cannot be
            // expressed as "resolve a context, hand it back": the memory bridge calls it
            // directly (see [`AgentOtelInstrumentation::memory`]).
            if matches!(operation, InstrumentationOperation::MemoryOperation { .. }) {
                return None;
            }
            let (scope, idempotency_key, is_model_call) = match operation {
                InstrumentationOperation::ModelCall {
                    scope,
                    idempotency_key,
                } => (scope, idempotency_key, true),
                InstrumentationOperation::ToolCall {
                    scope,
                    idempotency_key,
                } => (scope, idempotency_key, false),
                InstrumentationOperation::MemoryOperation { .. } => unreachable!("handled above"),
            };
            let scope = self
                .attempt_scopes
                .lock()
                .get(&scope.attempt_id)
                .cloned()
                .unwrap_or_else(|| scope.clone());
            let mut parent = if is_model_call {
                self.execution_contexts
                    .lock()
                    .get(&scope.attempt_id)
                    .and_then(|contexts| contexts.get(idempotency_key).cloned())
            } else {
                self.tools.context_for(&scope.attempt_id, idempotency_key)
            };
            if parent.is_none()
                && let Some(turn) = self
                    .input
                    .state_store
                    .get_turn(&scope.session_id, &scope.turn_id)
                    .await
            {
                let mut context = with_channel_audience(
                    context_from_span_context(turn.context.clone()),
                    scope.channel_audience.unwrap_or(ChannelAudience::Unknown),
                );
                if !is_sampled_trace(turn.context.trace_flags().to_u8() as u32) {
                    context = suppress_tracing(context);
                }
                parent = Some(context);
            }
            let session = self.input.state_store.get_session(&scope.session_id).await;
            let seed = current_context()
                .and_then(|ctx| {
                    let guard = ctx.lock();
                    guard.get(&SESSION_TRACE_SEED_KEY).cloned()
                })
                .and_then(|seed| {
                    resolve_forwarded_trace_seed(
                        Some(&crate::prepare_trace_context::forwarded_seed_state(&seed)),
                        None,
                    )
                });
            let decision = seed
                .as_ref()
                .and_then(|state| state.decision)
                .or_else(|| session.as_ref().and_then(|session| session.decision));
            let decision = decision.map(|decision| {
                session
                    .as_ref()
                    .and_then(|session| session.decision)
                    .map_or(decision, |stored| {
                        intersect_instrumentation_decisions(decision, stored)
                    })
            });
            let effective = decision.map(|decision| {
                apply_live_delivery_audience_ceiling(
                    decision,
                    normalize_channel_audience(
                        scope
                            .channel_audience
                            .map(|audience| {
                                serde_json::Value::String(audience.as_str().to_string())
                            })
                            .as_ref(),
                    ),
                    seed.as_ref()
                        .and_then(|state| state.forwarded_trace_policy)
                        .as_ref(),
                    self.input.environment,
                )
            });
            let parent = parent?;
            let records_outputs = self.input.record_outputs
                && matches!(
                    effective,
                    Some(InstrumentationDecision::Record {
                        record_outputs: true,
                        ..
                    })
                );
            Some(mark_agent_trace_context(with_error_content(
                parent,
                records_outputs,
            )))
        })
    }
}

impl AgentOtelState {
    fn narrow_tools(&self, session_id: &str, decision: Option<InstrumentationDecision>) {
        let (inputs, outputs) = match decision {
            Some(InstrumentationDecision::Record {
                record_inputs,
                record_outputs,
            }) => (
                self.input.record_inputs && record_inputs,
                self.input.record_outputs && record_outputs,
            ),
            _ => (false, false),
        };
        self.tools
            .narrow_session_capture(session_id, inputs, outputs);
    }

    /// eve's provider-level `projectEvent`.
    async fn project_event(&self, event: InstrumentationEvent) -> InstrumentationEvent {
        let session_id = session_id_for_event(&event);
        let session = self.input.state_store.get_session(&session_id).await;
        let audience =
            audience_for_event(&event, session.as_ref().and_then(|s| s.channel_audience));
        let event_seed = trace_seed_for_event(&event);
        let context_seed = current_context().and_then(|ctx| {
            let guard = ctx.lock();
            guard.get(&SESSION_TRACE_SEED_KEY).cloned()
        });
        let context_trace_state = context_seed.as_ref().and_then(|seed| {
            resolve_forwarded_trace_seed(
                Some(&crate::prepare_trace_context::forwarded_seed_state(seed)),
                None,
            )
        });
        let event_trace_state = event_seed.as_ref().and_then(|seed| {
            resolve_forwarded_trace_seed(
                Some(&adam_protocol::instrumentation::ForwardedTraceSeedState {
                    decision: seed
                        .decision
                        .map(|d| serde_json::to_value(d).expect("decision serializes")),
                    forwarded_trace_policy: None,
                    trace_flags: seed.trace_flags,
                }),
                context_trace_state
                    .as_ref()
                    .and_then(|state| state.forwarded_trace_policy)
                    .as_ref(),
            )
        });
        let content = InstrumentationContentContext {
            audience,
            environment: self.input.environment,
        };
        let decision_for_flags = |trace_flags: u32| {
            resolve_trace_policy_decision(
                TracePolicyDecision::from(is_sampled_trace(trace_flags)),
                &adam_instrumentation::trace_policy::TraceCaptureContext {
                    agent_name: String::new(),
                    audience,
                    environment: self.input.environment,
                    ..Default::default()
                },
            )
        };
        let decision = event_trace_state
            .as_ref()
            .and_then(|state| state.decision)
            .or_else(|| {
                context_trace_state
                    .as_ref()
                    .and_then(|state| state.decision)
            })
            .or_else(|| {
                read_instrumentation_decision(
                    session
                        .as_ref()
                        .and_then(|s| s.decision)
                        .map(|d| serde_json::to_value(d).expect("decision serializes"))
                        .as_ref(),
                )
            })
            .or_else(|| {
                event_seed
                    .as_ref()
                    .map(|seed| decision_for_flags(seed.trace_flags))
            })
            .or_else(|| {
                context_seed
                    .as_ref()
                    .map(|seed| decision_for_flags(seed.trace_flags))
            })
            .or_else(|| {
                session
                    .as_ref()
                    .map(|s| decision_for_flags(s.context.trace_flags().to_u8() as u32))
            });
        let Some(decision) = decision else {
            self.narrow_tools(&session_id, None);
            return without_instrumentation_content(event);
        };
        let decision = session
            .as_ref()
            .and_then(|session| session.decision)
            .map_or(decision, |stored| {
                intersect_instrumentation_decisions(decision, stored)
            });
        // eve's `normalizedEvent`: an event-carried seed travels on with its resolved decision and
        // trace flags, so a malformed or ceiling-dropped seed cannot sample the activation trace.
        let event = match &event_trace_state {
            Some(resolved) => with_trace_seed_state(event, resolved.decision, resolved.trace_flags),
            None => event,
        };
        let bounded = match decision {
            InstrumentationDecision::Drop => InstrumentationDecision::Drop,
            InstrumentationDecision::Record {
                record_inputs,
                record_outputs,
            } => InstrumentationDecision::Record {
                record_inputs: self.input.record_inputs && record_inputs,
                record_outputs: self.input.record_outputs && record_outputs,
            },
        };
        self.narrow_tools(&session_id, Some(bounded));
        instrumentation_event_for_trace_decision(
            event,
            apply_live_delivery_audience_ceiling(
                bounded,
                audience,
                event_trace_state
                    .as_ref()
                    .and_then(|state| state.forwarded_trace_policy)
                    .or_else(|| {
                        context_trace_state
                            .as_ref()
                            .and_then(|state| state.forwarded_trace_policy)
                    })
                    .as_ref(),
                self.input.environment,
            ),
            content,
            InstrumentationEventForTraceDecisionOptions {
                apply_audience_ceiling: Some(false),
            },
        )
    }

    async fn on_step_started(&self, event: InstrumentationStepAttemptStartedEvent) {
        let Some(turn) = self
            .input
            .state_store
            .get_turn(&event.scope.session_id, &event.scope.turn_id)
            .await
        else {
            return;
        };
        if !is_sampled_trace(turn.context.trace_flags().to_u8() as u32) {
            return;
        }
        let turn_context = with_channel_audience(
            context_from_span_context(turn.context.clone()),
            event
                .scope
                .channel_audience
                .unwrap_or(ChannelAudience::Unknown),
        );
        let active_span_context = {
            let current = OtelContext::current();
            let span = current.span();
            let context = span.span_context().clone();
            if context.is_valid() {
                Some(context)
            } else {
                None
            }
        };
        let mut attributes = vec![
            KeyValue::new("agent.framework.name", "eve"),
            KeyValue::new(
                "agent.framework.version",
                self.input.framework_version.clone(),
            ),
            KeyValue::new("agent.step.attempt", event.scope.attempt_index as i64),
            KeyValue::new("agent.step.index", event.scope.step_index as i64),
            KeyValue::new("agent.turn.id", event.scope.turn_id.clone()),
        ];
        if let Some(function_id) = &event.scope.function_id {
            attributes.push(KeyValue::new("agent.name", function_id.clone()));
        }
        for (key, value) in agent_span_naming_attributes(span_names::STEP, None) {
            attributes.push(KeyValue::new(key, value));
        }
        for (key, value) in agent_trace_identity_attributes(
            event
                .scope
                .root_session_id
                .as_deref()
                .unwrap_or(&event.scope.session_id),
            &event.scope.session_id,
        ) {
            attributes.push(match value {
                AgentTraceIdentityValue::String(s) => KeyValue::new(key, s),
                AgentTraceIdentityValue::Int(i) => KeyValue::new(key, i as i64),
            });
        }
        for (key, value) in runtime_context_attributes(event.runtime_context.as_ref()) {
            attributes.push(span_attribute(key, value));
        }
        let links = match &active_span_context {
            Some(context) if context.trace_id() != turn.context.trace_id() => vec![Link::new(
                context.clone(),
                vec![KeyValue::new("eve.link.type", "workflow.delivery")],
                0,
            )],
            _ => Vec::new(),
        };
        let step_span_id = self
            .input
            .id_generator
            .derive_span_id(&attempt_idempotency_key(&event.scope));
        let mut builder = self
            .input
            .tracer
            .span_builder(span_names::STEP)
            .with_attributes(attributes)
            .with_span_id(SpanId::from_hex(&step_span_id).unwrap_or(SpanId::INVALID));
        if !links.is_empty() {
            builder = builder.with_links(links);
        }
        let mut span = builder.start_with_context(&self.input.tracer, &turn_context);
        span.add_event("step.started", Vec::new());
        let step_context = turn_context.with_remote_span_context(span.span_context().clone());
        self.steps.lock().insert(
            event.scope.attempt_id.clone(),
            SpanState {
                context: step_context,
                span,
            },
        );
        self.attempt_scopes
            .lock()
            .insert(event.scope.attempt_id.clone(), event.scope.clone());
    }

    async fn on_step_terminal(&self, event: InstrumentationEvent) {
        let (scope, error, failed) = match &event {
            InstrumentationEvent::StepAttemptCompleted(e) => (e.scope.clone(), None, false),
            InstrumentationEvent::StepAttemptFailed(e) => (e.scope.clone(), e.error.clone(), true),
            _ => return,
        };
        let resolved_scope = self
            .attempt_scopes
            .lock()
            .get(&scope.attempt_id)
            .cloned()
            .unwrap_or_else(|| scope.clone());
        self.execution_contexts.lock().remove(&scope.attempt_id);
        self.drain_open_spans(&scope.attempt_id, error.as_ref(), failed);
        self.tools.drain(
            &scope.attempt_id,
            if failed { error.as_ref() } else { None },
        );
        if failed {
            self.actions
                .fail_for_attempt(&resolved_scope, error.as_ref())
                .await;
        }
        self.attempt_scopes.lock().remove(&scope.attempt_id);
        let Some(mut attempt) = self.steps.lock().remove(&scope.attempt_id) else {
            return;
        };
        attempt.span.add_event(
            if failed {
                "step.failed"
            } else {
                "step.completed"
            },
            Vec::new(),
        );
        if failed {
            record_span_error(&mut attempt.span, error.as_ref());
        }
        attempt.span.end();
    }

    fn drain_open_spans(&self, attempt_id: &str, error: Option<&serde_json::Value>, failed: bool) {
        let Some(spans) = self.model_spans.lock().remove(attempt_id) else {
            return;
        };
        for (_, mut state) in spans {
            if failed {
                record_span_error(&mut state.span, error);
            }
            state.span.end();
        }
    }

    async fn on_turn_terminal(&self, event: InstrumentationEvent) {
        let (session_id, turn_id, terminal) = match &event {
            InstrumentationEvent::TurnCompleted(e) => (
                e.session_id.clone(),
                e.turn_id.clone(),
                AgentTurnTraceTerminal::Settled {
                    kind: TurnSettledKind::Completed,
                },
            ),
            InstrumentationEvent::TurnCancelled(e) => (
                e.session_id.clone(),
                e.turn_id.clone(),
                AgentTurnTraceTerminal::Settled {
                    kind: TurnSettledKind::Cancelled,
                },
            ),
            InstrumentationEvent::TurnFailed(e) => (
                e.session_id.clone(),
                e.turn_id.clone(),
                AgentTurnTraceTerminal::Failed {
                    error: e.error.clone().unwrap_or(serde_json::Value::Null),
                },
            ),
            _ => return,
        };
        self.input
            .state_store
            .update_turn(
                &session_id,
                &turn_id,
                Box::new(move |turn| AgentTurnTraceState {
                    terminal: Some(terminal),
                    ..turn
                }),
            )
            .await;
    }

    async fn on_session_transition(&self, event: InstrumentationEvent) {
        let (session_id, turn_id, error, failed) = match &event {
            InstrumentationEvent::SessionCompleted(e) | InstrumentationEvent::SessionWaiting(e) => {
                (e.session_id.clone(), e.turn_id.clone(), None, false)
            }
            InstrumentationEvent::SessionFailed(e) => (
                e.session_id.clone(),
                e.turn_id.clone(),
                e.error.clone(),
                true,
            ),
            _ => return,
        };
        // An invocation still unfinished when its session settles never gets its own terminal
        // event, so it needs a fallback here or `flush_invocations` silently drops it instead of
        // marking it: `abandoned` when the session simply settles, `failed` when it fails.
        let fallback = AgentActionTraceTerminalState {
            accepted_at_ms: None,
            error: failed.then(|| error.clone().unwrap_or(serde_json::Value::Null)),
            outcome: if failed {
                InstrumentationActionOutcome::Failed
            } else {
                InstrumentationActionOutcome::Abandoned
            },
            usage: None,
        };
        self.actions
            .flush_invocations(Some(&session_id), Some(&fallback))
            .await;
        if failed && let Some(turn_id) = &turn_id {
            let error = error.clone().unwrap_or(serde_json::Value::Null);
            self.input
                .state_store
                .update_turn(
                    &session_id,
                    turn_id,
                    Box::new(move |turn| {
                        let terminal = turn
                            .terminal
                            .clone()
                            .unwrap_or(AgentTurnTraceTerminal::Failed { error });
                        AgentTurnTraceState {
                            terminal: Some(terminal),
                            ..turn
                        }
                    }),
                )
                .await;
        }
        if let Some(turn_id) = &turn_id
            && let Some(turn) = self.input.state_store.get_turn(&session_id, turn_id).await
        {
            let session = self.input.state_store.get_session(&session_id).await;
            if is_sampled_trace(turn.context.trace_flags().to_u8() as u32) {
                self.emit_agent_invocation_span(&session_id, turn_id, &turn, session.as_ref());
            }
            self.input
                .state_store
                .delete_turn(&session_id, turn_id)
                .await;
        }
        // `session.waiting` is not terminal -- the session may resume with a new turn that still
        // needs its metadata -- so only release session-scoped state on terminal transitions.
        if matches!(
            event,
            InstrumentationEvent::SessionCompleted(_) | InstrumentationEvent::SessionFailed(_)
        ) {
            self.actions.delete_for_session(&session_id).await;
            self.input.state_store.delete_session(&session_id).await;
        }
    }

    fn emit_agent_invocation_span(
        &self,
        session_id: &str,
        turn_id: &str,
        turn: &AgentTurnTraceState,
        session: Option<&adam_tracing::agent_trace_state::AgentSessionTraceState>,
    ) {
        let agent_name = session
            .and_then(|session| session.agent_name.clone())
            .or_else(|| turn.subagent_name.clone());
        let parent_context = with_channel_audience(
            OtelContext::new(),
            session
                .and_then(|session| session.channel_audience)
                .unwrap_or(ChannelAudience::Unknown),
        );
        let attributes = agent_activation_attributes(AgentActivationAttributesInput {
            agent_name: agent_name.as_deref(),
            framework_version: &self.input.framework_version,
            session,
            session_id,
            turn_id,
            turn,
        });
        let mut key_values: Vec<KeyValue> = attributes
            .into_iter()
            .map(|(key, value)| span_attribute(key, value))
            .collect();
        key_values.sort_by(|a, b| a.key.as_str().cmp(b.key.as_str()));
        let mut builder = self
            .input
            .tracer
            .span_builder(agent_invocation_span_name(agent_name.as_deref()))
            .with_attributes(key_values)
            .with_kind(SpanKind::Internal)
            .with_start_time(ms_to_system_time(turn.start_time_ms))
            .with_trace_id(turn.context.trace_id())
            .with_span_id(turn.context.span_id());
        let links = agent_activation_links(turn);
        if !links.is_empty() {
            builder = builder.with_links(links);
        }
        let mut span = builder.start_with_context(&self.input.tracer, &parent_context);
        set_agent_invocation_usage(&mut span, turn.model_usage.as_ref());
        span.add_event_with_timestamp(
            "turn.started",
            ms_to_system_time(turn.start_time_ms),
            Vec::new(),
        );
        if let Some(terminal) = &turn.terminal {
            let (outcome, event_name) = match terminal {
                AgentTurnTraceTerminal::Settled {
                    kind: TurnSettledKind::Completed,
                } => ("completed", "turn.completed"),
                AgentTurnTraceTerminal::Settled {
                    kind: TurnSettledKind::Cancelled,
                } => ("cancelled", "turn.cancelled"),
                AgentTurnTraceTerminal::Failed { .. } => ("failed", "turn.failed"),
            };
            span.set_attribute(KeyValue::new("agent.turn.outcome", outcome));
            span.add_event(event_name, Vec::new());
            if let AgentTurnTraceTerminal::Failed { error } = terminal {
                record_span_error(&mut span, Some(error));
            }
        }
        span.end();
    }

    fn on_model_call_started(&self, event: &InstrumentationModelCallStartedEvent) {
        let mut steps = self.steps.lock();
        let Some(attempt) = steps.get_mut(&event.scope.attempt_id) else {
            return;
        };
        attempt.span.set_attribute(KeyValue::new(
            "agent.model.id",
            event.model.model_id.clone(),
        ));
        attempt.span.set_attribute(KeyValue::new(
            "agent.model.provider",
            event.model.provider.clone(),
        ));
        let name = model_span_name(&event.model.model_id);
        let mut attributes = vec![
            KeyValue::new(
                "gen_ai.agent.name",
                event.scope.function_id.clone().unwrap_or_default(),
            ),
            KeyValue::new("gen_ai.operation.name", "chat"),
            KeyValue::new("gen_ai.provider.name", event.model.provider.clone()),
            KeyValue::new("gen_ai.request.model", event.model.model_id.clone()),
        ];
        for (key, value) in agent_span_naming_attributes(&name, Some("chat")) {
            attributes.push(KeyValue::new(key, value));
        }
        for (key, value) in agent_trace_identity_attributes(
            event
                .scope
                .root_session_id
                .as_deref()
                .unwrap_or(&event.scope.session_id),
            &event.scope.session_id,
        ) {
            attributes.push(match value {
                AgentTraceIdentityValue::String(s) => KeyValue::new(key, s),
                AgentTraceIdentityValue::Int(i) => KeyValue::new(key, i as i64),
            });
        }
        for (key, value) in runtime_context_attributes(event.runtime_context.as_ref()) {
            attributes.push(span_attribute(key, value));
        }
        let mut span = self
            .input
            .tracer
            .span_builder(name)
            .with_attributes(attributes)
            .with_kind(SpanKind::Client)
            .start_with_context(&self.input.tracer, &attempt.context);
        if self.input.record_inputs
            && let Some(input) = &event.input
        {
            if let Some(messages) =
                gen_ai_input_messages_attribute(&serde_json::Value::Array(input.messages.clone()))
            {
                span.set_attribute(KeyValue::new("gen_ai.input.messages", messages));
            }
            if let Some(instructions) = &input.instructions {
                if let Some(system) = system_prompt_attribute(instructions) {
                    span.set_attribute(KeyValue::new("ai.prompt.system", system));
                }
                if let Some(system) = gen_ai_system_instructions_attribute(instructions) {
                    span.set_attribute(KeyValue::new("gen_ai.system_instructions", system));
                }
            }
        }
        let context = attempt
            .context
            .with_remote_span_context(span.span_context().clone());
        self.execution_contexts
            .lock()
            .entry(event.scope.attempt_id.clone())
            .or_default()
            .insert(event.idempotency_key.clone(), context.clone());
        self.model_spans
            .lock()
            .entry(event.scope.attempt_id.clone())
            .or_default()
            .insert(event.idempotency_key.clone(), SpanState { context, span });
    }

    async fn on_model_call_terminal(&self, event: InstrumentationEvent) {
        let (attempt_id, idempotency_key) = match &event {
            InstrumentationEvent::ModelCallCompleted(e) => {
                (e.scope.attempt_id.clone(), e.idempotency_key.clone())
            }
            InstrumentationEvent::ModelCallFailed(e) => {
                (e.scope.attempt_id.clone(), e.idempotency_key.clone())
            }
            InstrumentationEvent::ModelCallAbandoned(e) => {
                (e.scope.attempt_id.clone(), e.idempotency_key.clone())
            }
            _ => return,
        };
        if let Some(contexts) = self.execution_contexts.lock().get_mut(&attempt_id) {
            contexts.remove(&idempotency_key);
        }
        let state = {
            let mut spans = self.model_spans.lock();
            let scoped = spans.get_mut(&attempt_id);
            let taken = scoped.and_then(|scoped| scoped.remove(&idempotency_key));
            if spans.get(&attempt_id).is_some_and(|s| s.is_empty()) {
                spans.remove(&attempt_id);
            }
            taken
        };
        let Some(mut state) = state else {
            return;
        };
        match &event {
            InstrumentationEvent::ModelCallAbandoned(_) => {
                state.span.add_event("model.abandoned", Vec::new());
            }
            InstrumentationEvent::ModelCallFailed(e) => {
                record_span_error(&mut state.span, e.error.as_ref());
            }
            InstrumentationEvent::ModelCallCompleted(e) => {
                self.record_turn_usage(e).await;
                set_gen_ai_usage(&mut state.span, &e.usage);
                if let Some(response_id) = &e.response_id {
                    state
                        .span
                        .set_attribute(KeyValue::new("gen_ai.response.id", response_id.clone()));
                }
                if let Some(model_id) = &e.response_model_id {
                    state
                        .span
                        .set_attribute(KeyValue::new("gen_ai.response.model", model_id.clone()));
                }
                state.span.set_attribute(KeyValue::new(
                    "gen_ai.response.finish_reasons",
                    opentelemetry::Value::Array(opentelemetry::Array::String(vec![
                        e.finish_reason.clone().into(),
                    ])),
                ));
                {
                    let mut steps = self.steps.lock();
                    if let Some(attempt) = steps.get_mut(&attempt_id) {
                        set_agent_usage(&mut attempt.span, &e.usage);
                    }
                }
                if self.input.record_outputs {
                    state.span.set_attribute(KeyValue::new(
                        "ai.response.finish_reason",
                        e.finish_reason.clone(),
                    ));
                    if let Some(content) = &e.content {
                        self.record_model_output(&mut state.span, content, &e.finish_reason);
                    }
                }
            }
            _ => {}
        }
        state.span.end();
    }

    fn record_model_output(
        &self,
        span: &mut SdkSpan,
        content: &[adam_instrumentation::lifecycle::InstrumentationContentPart],
        finish_reason: &str,
    ) {
        use adam_instrumentation::lifecycle::InstrumentationContentPart as Part;
        let parts: Vec<serde_json::Value> = content
            .iter()
            .map(|part| serde_json::to_value(part).unwrap_or(serde_json::Value::Null))
            .collect();
        if let Some(messages) = gen_ai_output_messages_attribute(&parts, finish_reason) {
            span.set_attribute(KeyValue::new("gen_ai.output.messages", messages));
        }
        let reasoning: String = content
            .iter()
            .filter_map(|part| match part {
                Part::Reasoning { text } => Some(text.as_str()),
                _ => None,
            })
            .filter(|text| !text.trim().is_empty())
            .collect::<Vec<_>>()
            .join("\n");
        if let Some(reasoning) = text_content_attribute(&reasoning) {
            span.set_attribute(KeyValue::new("ai.response.reasoning", reasoning));
        }
        let text: String = content
            .iter()
            .filter_map(|part| match part {
                Part::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("");
        if let Some(text) = text_content_attribute(&text) {
            span.set_attribute(KeyValue::new("ai.response.text", text));
        }
        let tool_calls: Vec<serde_json::Value> = content
            .iter()
            .filter_map(|part| match part {
                Part::ToolCall {
                    call_id,
                    input,
                    tool_name,
                } => Some(serde_json::json!({
                    "callId": call_id,
                    "input": input,
                    "toolName": tool_name,
                })),
                _ => None,
            })
            .collect();
        if !tool_calls.is_empty()
            && let Some(json) = content_attribute(&serde_json::Value::Array(tool_calls))
        {
            span.set_attribute(KeyValue::new("ai.response.tool_calls", json));
        }
        // Provider-executed tools (e.g. web_search) run inside the model call, never reach the
        // tool loop, and so never get an execute_tool span. Their results only exist here.
        let tool_results: Vec<serde_json::Map<String, serde_json::Value>> = content
            .iter()
            .filter_map(|part| match part {
                Part::ToolResult {
                    call_id,
                    input,
                    output,
                    tool_name,
                } => Some(
                    serde_json::json!({
                        "callId": call_id,
                        "input": input,
                        "output": output,
                        "toolName": tool_name,
                    })
                    .as_object()
                    .cloned()
                    .expect("object"),
                ),
                Part::ToolError {
                    call_id,
                    error,
                    input,
                    tool_name,
                } => Some(
                    serde_json::json!({
                        "callId": call_id,
                        "error": error_text(error),
                        "input": input,
                        "toolName": tool_name,
                    })
                    .as_object()
                    .cloned()
                    .expect("object"),
                ),
                _ => None,
            })
            .collect();
        if !tool_results.is_empty()
            && let Some(json) = tool_results_content_attribute(&tool_results)
        {
            span.set_attribute(KeyValue::new("ai.response.tool_results", json));
        }
    }

    /// The bridge publishes at most one completion per physical execution; workflow retries
    /// restart from pre-step state, so abandoned additions are not merged.
    async fn record_turn_usage(
        &self,
        event: &adam_instrumentation::lifecycle::InstrumentationModelCallCompletedEvent,
    ) {
        if event.usage.input_tokens.is_none() && event.usage.output_tokens.is_none() {
            return;
        }
        let input_tokens = event.usage.input_tokens;
        let output_tokens = event.usage.output_tokens;
        self.input
            .state_store
            .update_turn(
                &event.scope.session_id,
                &event.scope.turn_id,
                Box::new(move |turn| {
                    let previous = turn.model_usage;
                    AgentTurnTraceState {
                        model_usage: Some(adam_tracing::agent_trace_state::AgentTurnModelUsage {
                            input_tokens: match input_tokens {
                                None => previous.and_then(|usage| usage.input_tokens),
                                Some(tokens) => Some(
                                    previous.and_then(|usage| usage.input_tokens).unwrap_or(0)
                                        + tokens,
                                ),
                            },
                            output_tokens: match output_tokens {
                                None => previous.and_then(|usage| usage.output_tokens),
                                Some(tokens) => Some(
                                    previous.and_then(|usage| usage.output_tokens).unwrap_or(0)
                                        + tokens,
                                ),
                            },
                        }),
                        ..turn
                    }
                }),
            )
            .await;
    }

    fn on_step_metadata(&self, event: &InstrumentationStepAttemptMetadataEvent) {
        let mut steps = self.steps.lock();
        let Some(attempt) = steps.get_mut(&event.scope.attempt_id) else {
            return;
        };
        // An AI gateway reports per-call cost in `providerMetadata.gateway`; attributes exist
        // only when it was actually the gateway serving the call.
        let Some(cost_attributes) = read_gateway_cost(&event.provider_metadata) else {
            return;
        };
        for (key, value) in cost_attributes {
            match value {
                serde_json::Value::String(text) => {
                    attempt.span.set_attribute(KeyValue::new(key, text));
                }
                value => {
                    if let Some(number) = value.as_f64() {
                        attempt.span.set_attribute(KeyValue::new(key, number));
                    }
                }
            }
        }
    }
}

fn agent_activation_links(turn: &AgentTurnTraceState) -> Vec<Link> {
    let mut links = Vec::new();
    if let Some(caller) = &turn.caller {
        links.push(Link::new(
            caller.clone(),
            vec![KeyValue::new("eve.link.type", "agent.dispatch")],
            0,
        ));
    }
    if let Some(delivery) = &turn.channel_delivery
        && let Some(request) = &delivery.request_trace_context
    {
        links.push(Link::new(
            request.clone(),
            vec![KeyValue::new("eve.link.type", "channel.request")],
            0,
        ));
    }
    links
}

fn session_id_for_event(event: &InstrumentationEvent) -> String {
    use InstrumentationEvent::*;
    match event {
        ChannelDeliveryStarted(e) => e.session_id.clone(),
        ChannelDeliveryCancelled(e) | ChannelDeliveryCompleted(e) | ChannelDeliveryFailed(e) => {
            e.session_id.clone()
        }
        StepAttemptStarted(e) => e.scope.session_id.clone(),
        StepAttemptCompleted(e) => e.scope.session_id.clone(),
        StepAttemptFailed(e) => e.scope.session_id.clone(),
        StepAttemptMetadata(e) => e.scope.session_id.clone(),
        ModelCallStarted(e) => e.scope.session_id.clone(),
        ModelCallCompleted(e) => e.scope.session_id.clone(),
        ModelCallFailed(e) => e.scope.session_id.clone(),
        ModelCallAbandoned(e) => e.scope.session_id.clone(),
        MemoryOperationStarted(e) => e.session_id.clone(),
        MemoryOperationCompleted(e) => e.session_id.clone(),
        MemoryOperationFailed(e) => e.session_id.clone(),
        InputRequested(e) => e.scope.session_id.clone(),
        InputResolved(e) => e.scope.session_id.clone(),
        SessionStarted(e) => e.session_id.clone(),
        SessionCompleted(e) | SessionWaiting(e) => e.session_id.clone(),
        SessionFailed(e) => e.session_id.clone(),
        TurnStarted(e) => e.session_id.clone(),
        TurnCompleted(e) | TurnCancelled(e) => e.session_id.clone(),
        TurnFailed(e) => e.session_id.clone(),
        ActionStarted(e) => e.scope.session_id.clone(),
        ActionCompleted(e) => e.scope.session_id.clone(),
        ActionFailed(e) => e.scope.session_id.clone(),
        ToolCallStarted(e) => e.scope.session_id.clone(),
        ToolCallCompleted(e) => e.scope.session_id.clone(),
        ToolCallFailed(e) => e.scope.session_id.clone(),
    }
}

fn audience_for_event(
    event: &InstrumentationEvent,
    session_audience: Option<ChannelAudience>,
) -> ChannelAudience {
    use InstrumentationEvent::*;
    let from_scope = match event {
        StepAttemptStarted(e) => e.scope.channel_audience,
        StepAttemptCompleted(e) => e.scope.channel_audience,
        StepAttemptFailed(e) => e.scope.channel_audience,
        StepAttemptMetadata(e) => e.scope.channel_audience,
        ModelCallStarted(e) => e.scope.channel_audience,
        ModelCallCompleted(e) => e.scope.channel_audience,
        ModelCallFailed(e) => e.scope.channel_audience,
        ModelCallAbandoned(e) => e.scope.channel_audience,
        InputRequested(e) => e.scope.channel_audience,
        InputResolved(e) => e.scope.channel_audience,
        ActionStarted(e) => e.scope.channel_audience,
        ActionCompleted(e) => e.scope.channel_audience,
        ActionFailed(e) => e.scope.channel_audience,
        ToolCallStarted(e) => e.scope.channel_audience,
        ToolCallCompleted(e) => e.scope.channel_audience,
        ToolCallFailed(e) => e.scope.channel_audience,
        ChannelDeliveryStarted(e) => e.delivery.channel_audience,
        ChannelDeliveryCancelled(e) | ChannelDeliveryCompleted(e) | ChannelDeliveryFailed(e) => {
            e.delivery.channel_audience
        }
        SessionStarted(e) => e.channel_audience,
        _ => None,
    };
    from_scope
        .or(session_audience)
        .unwrap_or(ChannelAudience::Unknown)
}

fn trace_seed_for_event(event: &InstrumentationEvent) -> Option<InstrumentationTraceSeed> {
    match event {
        InstrumentationEvent::SessionStarted(e) => e.trace_seed.clone(),
        InstrumentationEvent::ChannelDeliveryStarted(e) => e.trace_seed.clone(),
        InstrumentationEvent::ChannelDeliveryCancelled(e)
        | InstrumentationEvent::ChannelDeliveryCompleted(e)
        | InstrumentationEvent::ChannelDeliveryFailed(e) => e.trace_seed.clone(),
        _ => None,
    }
}

fn with_trace_seed_state(
    mut event: InstrumentationEvent,
    decision: Option<InstrumentationDecision>,
    trace_flags: u32,
) -> InstrumentationEvent {
    let seed = match &mut event {
        InstrumentationEvent::SessionStarted(e) => e.trace_seed.as_mut(),
        InstrumentationEvent::ChannelDeliveryStarted(e) => e.trace_seed.as_mut(),
        InstrumentationEvent::ChannelDeliveryCancelled(e)
        | InstrumentationEvent::ChannelDeliveryCompleted(e)
        | InstrumentationEvent::ChannelDeliveryFailed(e) => e.trace_seed.as_mut(),
        _ => None,
    };
    if let Some(seed) = seed {
        seed.decision = decision;
        seed.trace_flags = trace_flags;
    }
    event
}

fn context_from_span_context(span_context: SpanContext) -> OtelContext {
    OtelContext::new().with_remote_span_context(span_context)
}

fn span_attribute(key: String, value: SpanAttributeValue) -> KeyValue {
    match value {
        SpanAttributeValue::String(s) => KeyValue::new(key, s),
        SpanAttributeValue::Int(i) => KeyValue::new(key, i),
        SpanAttributeValue::Bool(b) => KeyValue::new(key, b),
        SpanAttributeValue::BoolArray(items) => KeyValue::new(
            key,
            opentelemetry::Value::Array(opentelemetry::Array::Bool(items)),
        ),
        SpanAttributeValue::StringArray(items) => KeyValue::new(
            key,
            opentelemetry::Value::Array(opentelemetry::Array::String(
                items.into_iter().map(Into::into).collect(),
            )),
        ),
        SpanAttributeValue::IntArray(items) => KeyValue::new(
            key,
            opentelemetry::Value::Array(opentelemetry::Array::I64(items)),
        ),
    }
}

fn record_span_error(span: &mut impl Span, error: Option<&serde_json::Value>) {
    match error {
        Some(error) => {
            let (name, message) = match error.as_object() {
                Some(object) => (
                    object
                        .get("name")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or("Error")
                        .to_string(),
                    object
                        .get("message")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_string)
                        .unwrap_or_else(|| error.to_string()),
                ),
                None => (
                    "Error".to_string(),
                    error
                        .as_str()
                        .map(str::to_string)
                        .unwrap_or_else(|| error.to_string()),
                ),
            };
            record_agent_span_error(
                span,
                PolicyProjectedError::WithContent {
                    name: &name,
                    message: &message,
                    stack: None,
                },
            );
        }
        None => record_agent_span_error(
            span,
            PolicyProjectedError::TypeOnly {
                error_type: "_OTHER",
            },
        ),
    }
}

fn error_text(error: &serde_json::Value) -> serde_json::Value {
    match error.as_object().and_then(|object| object.get("message")) {
        Some(message) => message.clone(),
        None => error.clone(),
    }
}

fn ms_to_system_time(ms: f64) -> std::time::SystemTime {
    std::time::UNIX_EPOCH + std::time::Duration::from_millis(ms.max(0.0) as u64)
}

/// Builds a span context from its three wire fields, for callers assembling a parent by hand.
pub fn span_context_from_parts(trace_id: &str, span_id: &str, trace_flags: u32) -> SpanContext {
    SpanContext::new(
        TraceId::from_hex(trace_id).unwrap_or(TraceId::INVALID),
        SpanId::from_hex(span_id).unwrap_or(SpanId::INVALID),
        TraceFlags::new(trace_flags as u8),
        false,
        TraceState::default(),
    )
}

/// Binds the OTel hook's own bus, for a caller that wants to publish straight into it.
pub fn otel_hook_hooks(hook: InstrumentationProviderDefinition) -> InstrumentationHooks {
    adam_instrumentation::dispatch::create_instrumentation_hooks(
        adam_instrumentation::lifecycle::InstrumentationHooksInput::Flat(vec![hook]),
        Default::default(),
    )
}

#[cfg(test)]
#[path = "agent_otel_provider/model_abandoned_tests.rs"]
mod model_abandoned_tests;
