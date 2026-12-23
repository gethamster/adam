//! The process instrumentation runtime and its per-session/per-step binding
//! (`instrumentation/runtime.ts`).
//!
//! [`InstrumentationRuntime`] is the process-wide value [`crate::runtime_global`] owns.
//! [`bind_instrumentation_runtime`] binds it to one session's ambient context, and
//! [`SessionInstrumentation::begin_step`] opens the `ai.eve.turn` span and the per-step scope the
//! harness drives through [`adam_harness::types::HarnessInstrumentation`].

use std::sync::Arc;

use adam_context::emission_state::get_harness_emission_state;
use adam_context::keys::{CONVERSATION_ID_KEY, PARENT_SESSION_KEY};
use adam_context::{ContextReaderExt, SharedContext};
use adam_definitions::BoxFuture;
use adam_harness::active_turn_id::active_turn_id;
use adam_harness::types::{HandleEventFn, HarnessEmitFn};
use adam_instrumentation::channel_delivery::{ChannelDeliveryMetadata, start_channel_deliveries};
use adam_instrumentation::dispatch::{InstrumentationHooks, InstrumentationTraceBindingOptions};
use adam_instrumentation::lifecycle::{
    InstrumentationAttemptScope, InstrumentationEvent, InstrumentationModelCallAbandonedEvent,
    InstrumentationModelCallFailedEvent, InstrumentationModelCallStartedEvent,
    InstrumentationModelRef, InstrumentationOperationRef, InstrumentationSessionStartedEvent,
    InstrumentationStepAttemptCompletedEvent, InstrumentationStepAttemptFailedEvent,
    InstrumentationStepAttemptStartedEvent, InstrumentationTraceSeed,
    InstrumentationTurnStartedEvent, attempt_idempotency_key, model_call_idempotency_key,
};
use adam_instrumentation::memory::MemoryInstrumentation;
use adam_instrumentation::trace_policy::{
    TraceCaptureContext, resolve_trace_policy, resolve_trace_policy_decision,
};
use adam_protocol::conversation::{ConversationContext, ConversationEnvironment};
use adam_protocol::instrumentation::{
    InstrumentationDecision, apply_live_delivery_audience_ceiling, default_content_capture,
    resolve_forwarded_trace_seed,
};
use adam_protocol::message::RuntimeTraceContext;
use adam_protocol::{ChannelAudience, JsonObject, JsonValue};
use adam_tracing::agent_span_contract::SamplesTraceFn;
use adam_tracing::agent_span_id_generator::AgentSpanIdGenerator;
use adam_tracing::agent_trace_context::mark_agent_trace_context;
use adam_tracing::error_content_context::with_error_content;
use adam_tracing::otel_declaration::{OtelHarnessSettings, RuntimeContextResolver};
use adam_tracing::sampled_trace::is_sampled_trace;
use opentelemetry::Context as OtelContext;
use opentelemetry::trace::{
    SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState, Tracer,
};
use parking_lot::{Mutex, RwLock};

use crate::agent_trace_context_store::read_session_trace_decision;
use crate::dev_environment::resolve_instrumentation_environment;
use crate::native_events::{
    CreateInstrumentationHandleEventInput, NativeModelTerminalClaims,
    create_instrumentation_handle_event_with_claims,
};
use crate::prepare_trace_context::{
    PrepareTracePrincipals, PrepareTraceSession, PrepareTurnTraceContextInput, TracePreparer,
    forwarded_seed_state, prepare_turn_trace_context,
};
use crate::runtime_context::{
    InstrumentationRuntimeContextSnapshot, snapshot_instrumentation_runtime_context,
};
use crate::session_context::{InstrumentationSessionContext, read_instrumentation_session_context};

/// The durable state slot the turn span's identity is parked in across a replayed step
/// (`TURN_TRACE_STATE_KEY`).
pub const TURN_TRACE_STATE_KEY: &str = "eve.harness.turnTrace";

pub type FlushFn = Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>;
pub type PrepareSessionTraceFn = Arc<
    dyn Fn(InstrumentationSessionStartedEvent) -> BoxFuture<'static, InstrumentationTraceSeed>
        + Send
        + Sync,
>;
pub type PrepareTurnTraceFn = Arc<
    dyn Fn(InstrumentationTurnStartedEvent) -> BoxFuture<'static, InstrumentationTraceSeed>
        + Send
        + Sync,
>;
/// The attempt the harness is currently inside, with the runtime context resolved for it.
#[derive(Clone, Debug)]
pub struct ActiveAttempt {
    pub scope: InstrumentationAttemptScope,
    pub runtime_context: JsonObject,
}

/// Reads the attempt the harness is currently inside, for the native-event wrapper
/// (`getAttemptScope`).
pub type AttemptScopeSource = Arc<dyn Fn() -> Option<ActiveAttempt> + Send + Sync>;

/// One trusted framework operation whose body should run inside its own span's context
/// (`InstrumentationContextOperation`).
#[derive(Clone, Debug)]
pub enum InstrumentationOperation {
    ModelCall {
        scope: InstrumentationAttemptScope,
        idempotency_key: String,
    },
    ToolCall {
        scope: InstrumentationAttemptScope,
        idempotency_key: String,
    },
    MemoryOperation {
        session_id: String,
        turn_id: Option<String>,
        idempotency_key: String,
    },
}

/// eve's `runInContext(operation, execute)` is generic over the body's return type, which a Rust
/// trait object cannot be. This port splits it: the runner *resolves* the [`OtelContext`] an
/// operation should execute inside, and the caller attaches it around its own future
/// (`let _guard = context.attach()`), which is the same thing `context.with(...)` does in eve.
pub trait InstrumentationContextRunner: Send + Sync {
    fn operation_context<'a>(
        &'a self,
        operation: &'a InstrumentationOperation,
    ) -> BoxFuture<'a, Option<OtelContext>>;
}

/// The runner a runtime with no OTel pipeline installs: every operation runs where it already is.
pub struct NoInstrumentationContextRunner;

impl InstrumentationContextRunner for NoInstrumentationContextRunner {
    fn operation_context<'a>(
        &'a self,
        _operation: &'a InstrumentationOperation,
    ) -> BoxFuture<'a, Option<OtelContext>> {
        Box::pin(async { None })
    }
}

/// Process-wide runtime consumed by every harness execution surface (`InstrumentationRuntime`).
pub struct InstrumentationRuntime {
    /// Materializes settled invocation spans without draining the exporter pipeline.
    pub flush_settled_invocations: Option<FlushFn>,
    pub force_flush: FlushFn,
    pub hooks: InstrumentationHooks,
    pub id_generator: Option<Arc<AgentSpanIdGenerator>>,
    pub memory_operations: bool,
    pub owns_agent_spans: bool,
    pub prepare_session_trace: Option<PrepareSessionTraceFn>,
    pub prepare_turn_trace: Option<PrepareTurnTraceFn>,
    otel_settings: RwLock<Option<OtelHarnessSettings>>,
    standalone_tool_tracer: Option<opentelemetry_sdk::trace::SdkTracer>,
    pub runtime_context_resolvers: Vec<RuntimeContextResolver>,
    pub run_in_context: Arc<dyn InstrumentationContextRunner>,
    /// Whether the installed OTel sampler would record a trace with this id.
    pub samples_trace: Option<SamplesTraceFn>,
    pub shutdown: FlushFn,
}

impl InstrumentationRuntime {
    pub(crate) fn with_standalone_tool_tracer(
        mut self,
        tracer: Option<opentelemetry_sdk::trace::SdkTracer>,
    ) -> Self {
        self.standalone_tool_tracer = tracer;
        self
    }

    pub(crate) fn standalone_tool_tracer(&self) -> Option<opentelemetry_sdk::trace::SdkTracer> {
        self.standalone_tool_tracer.clone()
    }

    pub fn otel_settings(&self) -> Option<OtelHarnessSettings> {
        self.otel_settings.read().clone()
    }
    pub fn set_otel_settings(&self, settings: Option<OtelHarnessSettings>) {
        *self.otel_settings.write() = settings;
    }
    /// Constructs a runtime with its `otelSettings` slot seeded.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        flush_settled_invocations: Option<FlushFn>,
        force_flush: FlushFn,
        hooks: InstrumentationHooks,
        id_generator: Option<Arc<AgentSpanIdGenerator>>,
        memory_operations: bool,
        owns_agent_spans: bool,
        prepare_session_trace: Option<PrepareSessionTraceFn>,
        prepare_turn_trace: Option<PrepareTurnTraceFn>,
        otel_settings: Option<OtelHarnessSettings>,
        runtime_context_resolvers: Vec<RuntimeContextResolver>,
        run_in_context: Arc<dyn InstrumentationContextRunner>,
        samples_trace: Option<SamplesTraceFn>,
        shutdown: FlushFn,
    ) -> Self {
        InstrumentationRuntime {
            flush_settled_invocations,
            force_flush,
            hooks,
            id_generator,
            memory_operations,
            owns_agent_spans,
            prepare_session_trace,
            prepare_turn_trace,
            otel_settings: RwLock::new(otel_settings),
            standalone_tool_tracer: None,
            runtime_context_resolvers,
            run_in_context,
            samples_trace,
            shutdown,
        }
    }
}

impl TracePreparer for InstrumentationRuntime {
    fn prepare_session_trace<'a>(
        &'a self,
        event: InstrumentationSessionStartedEvent,
    ) -> Option<BoxFuture<'a, InstrumentationTraceSeed>> {
        let prepare = self.prepare_session_trace.clone()?;
        Some(Box::pin(async move { prepare(event).await }))
    }
    fn prepare_turn_trace<'a>(
        &'a self,
        event: InstrumentationTurnStartedEvent,
    ) -> Option<BoxFuture<'a, InstrumentationTraceSeed>> {
        let prepare = self.prepare_turn_trace.clone()?;
        Some(Box::pin(async move { prepare(event).await }))
    }
}

/// The session identity a bound runtime carries for the lifetime of one run.
#[derive(Clone, Debug)]
pub struct BoundInstrumentationSession {
    pub agent_name: String,
    pub root_session_id: String,
    pub session_id: String,
}

/// Worker-bound instrumentation operations consumed by one session execution
/// (`ExecutionInstrumentation`).
#[derive(Clone)]
pub struct ExecutionInstrumentation {
    runtime: Arc<InstrumentationRuntime>,
    ctx: SharedContext,
    bound: BoundInstrumentationSession,
}

/// `bindInstrumentationRuntime`.
pub fn bind_instrumentation_runtime(
    runtime: Option<Arc<InstrumentationRuntime>>,
    ctx: &SharedContext,
    bound_session: BoundInstrumentationSession,
) -> Option<ExecutionInstrumentation> {
    {
        let mut guard = ctx.lock();
        if guard
            .get(&CONVERSATION_ID_KEY)
            .map(String::as_str)
            .and_then(|value| adam_tracing::conversation_context::read_conversation_id(Some(value)))
            .is_none()
        {
            let conversation_id = guard
                .get(&PARENT_SESSION_KEY)
                .map(|parent| parent.root_session_id.clone())
                .unwrap_or_else(|| bound_session.root_session_id.clone());
            guard.set(&CONVERSATION_ID_KEY, conversation_id);
        }
    }
    let runtime = runtime?;
    Some(ExecutionInstrumentation {
        runtime,
        ctx: ctx.clone(),
        bound: bound_session,
    })
}

/// `bindSessionInstrumentation`.
pub fn bind_session_instrumentation(
    ctx: &SharedContext,
    agent_name: &str,
    root_session_id: &str,
    session_id: &str,
) -> Option<ExecutionInstrumentation> {
    bind_instrumentation_runtime(
        crate::runtime_global::get_instrumentation_runtime(),
        ctx,
        BoundInstrumentationSession {
            agent_name: agent_name.to_string(),
            root_session_id: root_session_id.to_string(),
            session_id: session_id.to_string(),
        },
    )
}

impl ExecutionInstrumentation {
    pub fn runtime(&self) -> &Arc<InstrumentationRuntime> {
        &self.runtime
    }

    pub fn bound(&self) -> &BoundInstrumentationSession {
        &self.bound
    }

    pub fn read_session_context(&self) -> InstrumentationSessionContext {
        read_instrumentation_session_context(&self.ctx.lock())
    }

    /// Binds the process bus to one trace (`baseHooks.forTrace`).
    pub fn bind_hooks(
        &self,
        session_context: &InstrumentationSessionContext,
    ) -> InstrumentationHooks {
        self.runtime
            .hooks
            .for_trace(
                TraceCaptureContext::new(
                    self.bound.agent_name.clone(),
                    &session_context.conversation,
                ),
                InstrumentationTraceBindingOptions {
                    ceiling: session_context
                        .forwarded_trace_policy
                        .map(|policy| policy.ceiling),
                },
            )
            .unwrap_or_else(|| self.runtime.hooks.clone())
    }

    /// `preparePreamble`.
    pub async fn prepare_preamble(
        &self,
        sequence: u64,
        session_started: bool,
        turn_id: Option<String>,
        trace_context: Option<RuntimeTraceContext>,
    ) -> Option<RuntimeTraceContext> {
        let session_context = self.read_session_context();
        self.prepare_preamble_with(
            &session_context,
            sequence,
            session_started,
            turn_id,
            trace_context,
        )
        .await
    }

    async fn prepare_preamble_with(
        &self,
        session_context: &InstrumentationSessionContext,
        sequence: u64,
        session_started: bool,
        turn_id: Option<String>,
        trace_context: Option<RuntimeTraceContext>,
    ) -> Option<RuntimeTraceContext> {
        prepare_turn_trace_context(
            Some(self.runtime.as_ref() as &dyn TracePreparer),
            PrepareTurnTraceContextInput {
                session: PrepareTraceSession {
                    agent_name: Some(self.bound.agent_name.clone()),
                    channel_audience: Some(session_context.conversation.audience),
                    // OTel stores the normalized conversation kind; `$eve.trigger` retains the
                    // raw adapter kind.
                    channel_kind: Some(
                        session_context
                            .conversation
                            .channel
                            .kind
                            .as_str()
                            .to_string(),
                    ),
                    channel_type: session_context
                        .instrumentation
                        .as_ref()
                        .and_then(|projection| projection.channel_type.clone()),
                    parent_lineage: session_context.parent_lineage.clone(),
                    parent_trace_context: session_context
                        .parent_trace_context
                        .as_ref()
                        .map(session_trace_to_instrumentation),
                    root_session_id: session_context
                        .parent
                        .as_ref()
                        .map(|parent| parent.root_session_id.clone())
                        .unwrap_or_else(|| self.bound.root_session_id.clone()),
                    schedule_id: session_context.schedule_id.clone(),
                    session_id: self.bound.session_id.clone(),
                    title: session_context.title.clone(),
                    trace_seed: session_context.trace_seed.as_ref().map(trace_seed_of),
                },
                principals: PrepareTracePrincipals {
                    current_principal: session_context.principals.current_principal.clone(),
                    initiator_principal: session_context.principals.initiator_principal.clone(),
                },
                sequence,
                session_started,
                trace_context,
                turn_id,
            },
        )
        .await
    }

    /// `createHandleEvent` on the execution surface (no attempt scope: this wrapper is used
    /// outside a harness step, e.g. for the session preamble and epilogue).
    pub fn create_handle_event(
        &self,
        handle_event: Option<HandleEventFn>,
        turn_id: Option<String>,
    ) -> Option<HandleEventFn> {
        let session_context = self.read_session_context();
        let hooks = self.bind_hooks(&session_context);
        self.create_handle_event_with(&session_context, hooks, handle_event, turn_id, None, None)
    }

    fn create_handle_event_with(
        &self,
        session_context: &InstrumentationSessionContext,
        hooks: InstrumentationHooks,
        handle_event: Option<HandleEventFn>,
        turn_id: Option<String>,
        get_attempt_scope: Option<AttemptScopeSource>,
        model_terminals: Option<NativeModelTerminalClaims>,
    ) -> Option<HandleEventFn> {
        create_instrumentation_handle_event_with_claims(
            CreateInstrumentationHandleEventInput {
                agent_name: Some(self.bound.agent_name.clone()),
                channel_kind: Some(
                    session_context
                        .conversation
                        .channel
                        .kind
                        .as_str()
                        .to_string(),
                ),
                channel_audience: Some(session_context.conversation.audience),
                ctx: self.ctx.clone(),
                environment: session_context.conversation.environment,
                get_attempt_scope,
                handle_event,
                hooks: Some(hooks),
                parent_lineage: session_context.parent_lineage.clone(),
                parent_trace_context: session_context
                    .parent_trace_context
                    .as_ref()
                    .map(session_trace_to_instrumentation),
                root_session_id: session_context
                    .parent
                    .as_ref()
                    .map(|parent| parent.root_session_id.clone()),
                schedule_id: session_context.schedule_id.clone(),
                session_id: self.bound.session_id.clone(),
                title: session_context.title.clone(),
                turn_id,
            },
            model_terminals.unwrap_or_default(),
        )
    }

    /// `flush`.
    pub async fn flush(&self) {
        (self.runtime.force_flush)().await;
    }

    /// `instrumentChannelDelivery`, the start branch.
    #[allow(clippy::too_many_arguments)]
    pub async fn start_channel_deliveries(
        &self,
        turn_id: &str,
        sequence: u64,
        deliveries: &[ChannelDeliveryMetadata],
    ) -> Vec<adam_context::keys::ActiveChannelDelivery> {
        let session_context = self.read_session_context();
        let already_active = {
            let guard = self.ctx.lock();
            guard
                .get(&adam_context::keys::ACTIVE_CHANNEL_DELIVERIES_KEY)
                .cloned()
                .unwrap_or_default()
        };
        let started = start_channel_deliveries(
            &self.bind_hooks(&session_context),
            &already_active,
            TraceCaptureContext::new(self.bound.agent_name.clone(), &session_context.conversation),
            &self.bound.agent_name,
            Some(&self.bound.agent_name),
            session_context
                .instrumentation
                .as_ref()
                .and_then(|projection| projection.channel_type.as_deref()),
            &session_context
                .parent
                .as_ref()
                .map(|parent| parent.root_session_id.clone())
                .unwrap_or_else(|| self.bound.root_session_id.clone()),
            &self.bound.session_id,
            turn_id,
            sequence,
            session_context
                .parent_trace_context
                .as_ref()
                .map(session_trace_to_instrumentation),
            session_context.trace_seed.as_ref().map(trace_seed_of),
            deliveries,
        )
        .await;
        if !started.is_empty() {
            let mut guard = self.ctx.lock();
            let mut merged = guard
                .get(&adam_context::keys::ACTIVE_CHANNEL_DELIVERIES_KEY)
                .cloned()
                .unwrap_or_default();
            merged.extend(started.iter().cloned());
            guard.set(&adam_context::keys::ACTIVE_CHANNEL_DELIVERIES_KEY, merged);
        }
        started
    }

    /// `memory`: the memory-operation bridge, installed only when a provider or the OTel hook
    /// actually handles `memory.operation.*`.
    pub fn memory(&self) -> Option<MemoryInstrumentation> {
        if !self.runtime.memory_operations {
            return None;
        }
        let execution = self.clone();
        Some(MemoryInstrumentation::new(
            self.bound.session_id.clone(),
            move || {
                let session_context = execution.read_session_context();
                let hooks = execution.bind_hooks(&session_context);
                let root_session_id = session_context
                    .parent
                    .as_ref()
                    .map(|parent| parent.root_session_id.clone())
                    .unwrap_or_else(|| execution.bound.root_session_id.clone());
                (hooks, root_session_id)
            },
        ))
    }

    /// `publishBackgroundTaskSettlements`.
    pub async fn publish_background_task_settlements(
        &self,
        accepted_at_ms: Option<f64>,
        views: &[adam_protocol::TaskView],
    ) {
        let session_context = self.read_session_context();
        let hooks = self.bind_hooks(&session_context);
        crate::native_events::publish_background_task_settlements(&hooks, accepted_at_ms, views)
            .await;
    }

    /// `rememberBackgroundTasks`.
    pub fn remember_background_tasks(&self, tasks: &[(Option<String>, String)]) {
        crate::background_task_runtime::remember_background_tasks(
            &self.ctx,
            &self.bound.session_id,
            tasks,
        );
    }

    /// `publishInputResolutions`.
    pub async fn publish_input_resolutions(
        &self,
        batch: &adam_harness::input_request_resolution::ResolvedInputBatch,
        session_id: &str,
    ) {
        let session_context = self.read_session_context();
        let hooks = self.bind_hooks(&session_context);
        crate::native_events::publish_input_resolutions(&hooks, batch, session_id).await;
    }

    /// `prepareExecution`: captures the OTel settings this execution runs against, so a
    /// mid-session re-registration cannot change them under an in-flight turn.
    pub fn prepare_execution(&self) -> SessionInstrumentation {
        let otel_settings = self.runtime.otel_settings();
        SessionInstrumentation {
            execution: self.clone(),
            owns_agent_spans: self.runtime.owns_agent_spans,
            otel_settings,
            runtime_context_resolvers: self.runtime.runtime_context_resolvers.clone(),
        }
    }
}

/// One execution's captured OTel settings plus the step opener (`SessionInstrumentation`).
#[derive(Clone)]
pub struct SessionInstrumentation {
    execution: ExecutionInstrumentation,
    owns_agent_spans: bool,
    otel_settings: Option<OtelHarnessSettings>,
    runtime_context_resolvers: Vec<RuntimeContextResolver>,
}

/// `runStep`'s input.
pub struct StepInstrumentationInput {
    pub environment: String,
    pub adam_version: String,
    pub has_input: bool,
    pub session_id: String,
    pub session_state: Option<JsonObject>,
}

/// Directional content capture resolved once per step.
#[derive(Clone, Copy, Debug, Default)]
pub struct StepContentDecision {
    pub record_inputs: bool,
    pub record_outputs: bool,
}

impl SessionInstrumentation {
    /// Opens the `ai.eve.turn` span and the step scope the harness drives (`runStep`).
    pub async fn begin_step(
        &self,
        input: StepInstrumentationInput,
    ) -> Arc<InstrumentationStepScope> {
        let execution = &self.execution;
        let policy_context = execution.read_session_context();
        let hooks = execution.bind_hooks(&policy_context);
        let persisted =
            read_session_trace_decision(&execution.ctx.lock(), &execution.bound.session_id);
        let decision = resolve_step_instrumentation_decision(
            self.otel_settings.as_ref(),
            &execution.bound.agent_name,
            &policy_context.conversation,
            policy_context.trace_seed.as_ref(),
            persisted,
        );

        let tracer = self
            .otel_settings
            .as_ref()
            .map(|_| opentelemetry::global::tracer("eve"));
        let function_id = self
            .otel_settings
            .as_ref()
            .and_then(|settings| settings.function_id.clone())
            .unwrap_or_else(|| execution.bound.agent_name.clone());

        let mut turn_span = None;
        if let Some(tracer) = &tracer
            && !self.owns_agent_spans
            && decision != Some(InstrumentationDecision::Drop)
            && input.has_input
        {
            let mut attributes = vec![
                opentelemetry::KeyValue::new("eve.environment", input.environment.clone()),
                opentelemetry::KeyValue::new("eve.session.id", input.session_id.clone()),
                opentelemetry::KeyValue::new("eve.version", input.adam_version.clone()),
            ];
            if !function_id.is_empty() {
                attributes.push(opentelemetry::KeyValue::new(
                    "ai.telemetry.functionId",
                    function_id.clone(),
                ));
            }
            turn_span = Some(
                tracer
                    .span_builder("ai.eve.turn")
                    .with_attributes(attributes)
                    .start(tracer),
            );
        }
        let span_context = turn_span
            .as_ref()
            .map(|span| opentelemetry::trace::Span::span_context(span).clone());

        // A lost worker retries the whole turn step from entry; the span identity is parked on
        // session state so the retry re-parents onto the same turn span.
        let mut parent_context = span_context
            .as_ref()
            .map(|context| OtelContext::current().with_remote_span_context(context.clone()));
        if parent_context.is_none()
            && tracer.is_some()
            && let Some(stored) = input
                .session_state
                .as_ref()
                .and_then(|state| state.get(TURN_TRACE_STATE_KEY))
                .and_then(parse_stored_turn_trace)
        {
            parent_context = Some(OtelContext::current().with_remote_span_context(stored));
        }

        let session_context = execution.read_session_context();
        let runtime_context_snapshot =
            snapshot_instrumentation_runtime_context(Some(&execution.ctx.lock()));
        let conversation = session_context.conversation.clone();
        let audience = conversation.audience;
        let default_content = default_content_capture(
            adam_protocol::instrumentation::InstrumentationContentContext {
                audience,
                environment: conversation.environment,
            },
            session_context
                .forwarded_trace_policy
                .map(|policy| policy.ceiling),
        );
        let effective_decision = decision.map(|decision| {
            apply_live_delivery_audience_ceiling(
                decision,
                audience,
                session_context.forwarded_trace_policy.as_ref(),
                conversation.environment,
            )
        });
        let captures_runtime_context_input = match effective_decision {
            None => default_content.record_inputs,
            Some(InstrumentationDecision::Record { record_inputs, .. }) => record_inputs,
            Some(InstrumentationDecision::Drop) => false,
        };
        let drops_trace = decision == Some(InstrumentationDecision::Drop);
        let content = StepContentDecision {
            record_inputs: !drops_trace
                && match effective_decision {
                    Some(InstrumentationDecision::Record { record_inputs, .. }) => record_inputs,
                    _ => default_content.record_inputs,
                }
                && self
                    .otel_settings
                    .as_ref()
                    .map(|settings| settings.record_inputs)
                    .unwrap_or(false),
            record_outputs: !drops_trace
                && match effective_decision {
                    Some(InstrumentationDecision::Record { record_outputs, .. }) => record_outputs,
                    _ => default_content.record_outputs,
                }
                && self
                    .otel_settings
                    .as_ref()
                    .map(|settings| settings.record_outputs)
                    .unwrap_or(false),
        };

        let scope = Arc::new(InstrumentationStepScope {
            execution: execution.clone(),
            hooks,
            session_context,
            content,
            captures_runtime_context_input,
            runtime_context_snapshot,
            runtime_context_resolvers: self.runtime_context_resolvers.clone(),
            function_id,
            adam_version: input.adam_version.clone(),
            environment: input.environment.clone(),
            has_otel: self.otel_settings.is_some(),
            turn_span: Mutex::new(turn_span),
            parent_context,
            span_context,
            attempt: Mutex::new(None),
            model_terminals: NativeModelTerminalClaims::default(),
            active_turn_id: active_turn_id(&get_harness_emission_state(
                input.session_state.as_ref(),
            )),
        });
        scope.publish_prior_abandoned_models().await;
        scope
    }
}

fn parse_stored_turn_trace(value: &JsonValue) -> Option<SpanContext> {
    let object = value.as_object()?;
    let trace_id = TraceId::from_hex(object.get("traceId")?.as_str()?).ok()?;
    let span_id = SpanId::from_hex(object.get("spanId")?.as_str()?).ok()?;
    let trace_flags = object.get("traceFlags")?.as_u64()? as u8;
    Some(SpanContext::new(
        trace_id,
        span_id,
        TraceFlags::new(trace_flags),
        true,
        TraceState::default(),
    ))
}

/// One harness step's instrumentation scope (`InstrumentationStepScope`).
pub struct InstrumentationStepScope {
    pub execution: ExecutionInstrumentation,
    pub(crate) hooks: InstrumentationHooks,
    pub(crate) session_context: InstrumentationSessionContext,
    pub(crate) content: StepContentDecision,
    pub(crate) captures_runtime_context_input: bool,
    pub(crate) runtime_context_snapshot: InstrumentationRuntimeContextSnapshot,
    pub(crate) runtime_context_resolvers: Vec<RuntimeContextResolver>,
    pub(crate) function_id: String,
    pub(crate) adam_version: String,
    pub(crate) environment: String,
    pub(crate) has_otel: bool,
    turn_span: Mutex<Option<opentelemetry::global::BoxedSpan>>,
    pub(crate) parent_context: Option<OtelContext>,
    span_context: Option<SpanContext>,
    attempt: Mutex<Option<ActiveAttempt>>,
    model_terminals: NativeModelTerminalClaims,
    active_turn_id: String,
}

impl InstrumentationStepScope {
    /// The session-state patch carrying the turn span's identity across a replayed step
    /// (`TURN_TRACE_STATE_KEY`).
    pub fn session_state_patch(&self) -> Option<(String, JsonValue)> {
        let context = self.span_context.as_ref()?;
        Some((
            TURN_TRACE_STATE_KEY.to_string(),
            serde_json::json!({
                "spanId": context.span_id().to_string(),
                "traceFlags": context.trace_flags().to_u8(),
                "traceId": context.trace_id().to_string(),
            }),
        ))
    }

    /// The trace context stamped onto `session.started`/`turn.started` (`traceContext`).
    pub fn trace_context(&self) -> Option<RuntimeTraceContext> {
        let context = self.span_context.as_ref()?;
        if !context.is_valid() {
            return None;
        }
        Some(RuntimeTraceContext {
            is_remote: None,
            span_id: context.span_id().to_string(),
            trace_flags: context.trace_flags().to_u8() as u32,
            trace_id: context.trace_id().to_string(),
        })
    }

    /// The OTel context the whole step body executes inside (`otelContext.with(...)`).
    pub fn otel_context(&self) -> OtelContext {
        let base = self
            .parent_context
            .clone()
            .unwrap_or_else(OtelContext::current);
        with_error_content(base, self.content.record_outputs)
    }

    pub fn hooks(&self) -> &InstrumentationHooks {
        &self.hooks
    }

    pub fn content(&self) -> StepContentDecision {
        self.content
    }

    pub(crate) fn set_active_attempt(&self, attempt: Option<ActiveAttempt>) {
        *self.attempt.lock() = attempt;
    }

    pub(crate) fn attempt_scope_source(self: &Arc<Self>) -> AttemptScopeSource {
        let scope = Arc::downgrade(self);
        Arc::new(move || scope.upgrade().and_then(|s| s.attempt.lock().clone()))
    }

    /// Builds the attempt scope one model call runs under (`prepareAttempt`).
    pub(crate) fn build_attempt_scope(
        &self,
        turn_id: &str,
        step_index: u64,
        attempt_index: u32,
    ) -> InstrumentationAttemptScope {
        InstrumentationAttemptScope {
            attempt_id: adam_harness::usage_handoff::current_model_attempt_id(
                &self.execution.bound.session_id,
                turn_id,
                step_index,
                attempt_index,
            )
            .unwrap_or_else(|| {
                format!(
                    "{}:{turn_id}:{step_index}:{attempt_index}",
                    self.execution.bound.session_id
                )
            }),
            attempt_index,
            channel_audience: Some(self.session_context.conversation.audience),
            function_id: Some(self.function_id.clone()),
            root_session_id: Some(
                self.session_context
                    .parent
                    .as_ref()
                    .map(|parent| parent.root_session_id.clone())
                    .unwrap_or_else(|| self.execution.bound.session_id.clone()),
            ),
            session_id: self.execution.bound.session_id.clone(),
            step_index: step_index as u32,
            turn_id: turn_id.to_string(),
        }
    }

    async fn publish_prior_abandoned_models(&self) {
        for fact in adam_harness::usage_handoff::prior_model_attempts() {
            if fact.outcome != adam_harness::usage_handoff::ModelAttemptOutcome::Abandoned {
                continue;
            }
            self.publish_abandoned_model(&fact).await;
        }
    }

    pub(crate) async fn publish_abandoned_model(
        &self,
        fact: &adam_harness::usage_handoff::ModelAttemptFact,
    ) {
        if !self.model_terminals.claim(&fact.attempt_id) {
            return;
        }
        let mut scope =
            self.build_attempt_scope(&fact.turn_id, fact.step_index, fact.attempt_index);
        scope.attempt_id = fact.attempt_id.clone();
        self.hooks
            .publish(InstrumentationEvent::ModelCallAbandoned(
                InstrumentationModelCallAbandonedEvent {
                    idempotency_key: model_call_idempotency_key(&scope, scope.step_index),
                    scope: scope.clone(),
                },
            ))
            .await;
        self.publish_attempt_failed(
            &scope,
            Some(serde_json::json!({
                "name": "NativeStepFailed",
                "message": "The native Session writer failed before model completion was accepted."
            })),
        )
        .await;
        adam_harness::usage_handoff::record_model_projection(&scope.attempt_id);
    }

    pub(crate) async fn publish_native_model_failed(
        &self,
        scope: &InstrumentationAttemptScope,
        error: Option<JsonValue>,
    ) {
        if adam_harness::usage_handoff::failed_native_model_attempt(&scope.attempt_id).is_none()
            || !self.model_terminals.claim(&scope.attempt_id)
        {
            return;
        }
        self.hooks
            .publish(InstrumentationEvent::ModelCallFailed(
                InstrumentationModelCallFailedEvent {
                    error,
                    idempotency_key: model_call_idempotency_key(scope, scope.step_index),
                    scope: scope.clone(),
                },
            ))
            .await;
        adam_harness::usage_handoff::record_model_projection(&scope.attempt_id);
    }

    pub(crate) async fn publish_native_attempt_start(
        &self,
        scope: &InstrumentationAttemptScope,
        model_id: &str,
    ) {
        let provider = crate::native_events::model_provider(model_id);
        let runtime_context = self
            .attempt
            .lock()
            .as_ref()
            .filter(|active| active.scope.attempt_id == scope.attempt_id)
            .map(|active| active.runtime_context.clone())
            .filter(|context| !context.is_empty());
        self.hooks
            .publish(InstrumentationEvent::StepAttemptStarted(
                InstrumentationStepAttemptStartedEvent {
                    idempotency_key: attempt_idempotency_key(scope),
                    scope: scope.clone(),
                    operation: InstrumentationOperationRef {
                        model_id: model_id.to_string(),
                        provider: provider.clone(),
                        operation_id: "ai.streamText".into(),
                    },
                    runtime_context: runtime_context.clone(),
                },
            ))
            .await;
        self.hooks
            .publish(InstrumentationEvent::ModelCallStarted(
                InstrumentationModelCallStartedEvent {
                    idempotency_key: model_call_idempotency_key(scope, scope.step_index),
                    scope: scope.clone(),
                    model: InstrumentationModelRef {
                        model_id: model_id.to_string(),
                        provider,
                    },
                    input: None,
                    runtime_context,
                },
            ))
            .await;
    }

    pub(crate) async fn publish_attempt_completed(&self, scope: &InstrumentationAttemptScope) {
        self.hooks
            .publish(InstrumentationEvent::StepAttemptCompleted(
                InstrumentationStepAttemptCompletedEvent {
                    idempotency_key: attempt_idempotency_key(scope),
                    scope: scope.clone(),
                },
            ))
            .await;
    }

    pub(crate) async fn publish_attempt_failed(
        &self,
        scope: &InstrumentationAttemptScope,
        error: Option<JsonValue>,
    ) {
        self.hooks
            .publish(InstrumentationEvent::StepAttemptFailed(
                InstrumentationStepAttemptFailedEvent {
                    error,
                    idempotency_key: attempt_idempotency_key(scope),
                    scope: scope.clone(),
                },
            ))
            .await;
    }

    /// Records a failure on the turn span (`recordError`).
    pub(crate) fn record_error_on_turn_span(&self, message: &str) {
        let mut guard = self.turn_span.lock();
        if let Some(span) = guard.as_mut() {
            opentelemetry::trace::Span::set_status(
                span,
                opentelemetry::trace::Status::error(message.to_string()),
            );
            opentelemetry::trace::Span::add_event(
                span,
                "exception",
                vec![opentelemetry::KeyValue::new(
                    "exception.message",
                    message.to_string(),
                )],
            );
        }
    }

    pub(crate) fn set_turn_id_attribute(&self, turn_id: &str) {
        let mut guard = self.turn_span.lock();
        if let Some(span) = guard.as_mut() {
            opentelemetry::trace::Span::set_attribute(
                span,
                opentelemetry::KeyValue::new("eve.turn.id", turn_id.to_string()),
            );
        }
    }

    /// Ends the turn span. Idempotent, so a caller may finish explicitly and still drop safely.
    pub fn finish(&self) {
        if let Some(mut span) = self.turn_span.lock().take() {
            opentelemetry::trace::Span::end(&mut span);
        }
    }

    /// The publisher the session event sink routes every durably written event through.
    ///
    /// It is eve's `createInstrumentationHandleEvent` wrapper over a no-op emit: the event has
    /// already been written by the time the sink observes it, so the wrapper only publishes.
    ///
    /// A turn that calls a tool ends in a later step than the one that saw `turn.started`, so the
    /// turn id comes from session state; without it `session.waiting` settles no turn.
    pub fn event_publisher(self: &Arc<Self>) -> HarnessEmitFn {
        let noop: HarnessEmitFn = Arc::new(|_event, _messages| Box::pin(async { Ok(()) }));
        self.wrap_handle_event(noop, &self.active_turn_id)
    }

    /// The `handle_event` wrapper for this step, attributing every event to the active attempt.
    pub fn wrap_handle_event(
        self: &Arc<Self>,
        base: HarnessEmitFn,
        turn_id: &str,
    ) -> HarnessEmitFn {
        let source = self.attempt_scope_source();
        self.execution
            .create_handle_event_with(
                &self.session_context,
                self.hooks.clone(),
                Some(base.clone()),
                Some(turn_id.to_string()),
                Some(source),
                Some(self.model_terminals.clone()),
            )
            .unwrap_or(base)
    }

    /// Whether a runtime-context resolver may read this step's model input: the trace captures
    /// content and at least one resolver is registered.
    pub fn captures_model_input(&self) -> bool {
        self.captures_runtime_context_input && !self.runtime_context_resolvers.is_empty()
    }

    /// `resolveRuntimeContext`. `model_input` is eve's `{ instructions, messages }`; resolvers
    /// only see it when the trace captures content.
    pub fn resolve_runtime_context(
        &self,
        emission_state: &adam_context::emission_state::HarnessEmissionState,
        session_id: &str,
        model_input: Option<&JsonValue>,
    ) -> JsonObject {
        crate::runtime_context::build_telemetry_runtime_context(
            crate::runtime_context::BuildTelemetryRuntimeContextInput {
                agent_name: Some(&self.execution.bound.agent_name),
                captures_content: self.captures_runtime_context_input,
                model_input,
                context: Some(&self.runtime_context_snapshot),
                adam_version: &self.adam_version,
                emission_state,
                environment: &self.environment,
                provider_resolvers: &self.runtime_context_resolvers,
                session_id,
            },
        )
    }

    /// The telemetry options attached to one model call (`telemetry`).
    pub fn telemetry(&self, runtime_context: &JsonObject) -> Option<JsonObject> {
        if !self.has_otel {
            return None;
        }
        let mut include = JsonObject::new();
        for key in runtime_context.keys() {
            include.insert(key.clone(), JsonValue::Bool(true));
        }
        let mut telemetry = JsonObject::new();
        telemetry.insert(
            "functionId".into(),
            JsonValue::String(self.function_id.clone()),
        );
        telemetry.insert("includeRuntimeContext".into(), JsonValue::Object(include));
        telemetry.insert("isEnabled".into(), JsonValue::Bool(true));
        telemetry.insert(
            "recordInputs".into(),
            JsonValue::Bool(self.content.record_inputs),
        );
        telemetry.insert(
            "recordOutputs".into(),
            JsonValue::Bool(self.content.record_outputs),
        );
        Some(telemetry)
    }

    /// The OTel context one model call's body runs inside (`runInContext`).
    pub async fn operation_context(
        &self,
        operation: &InstrumentationOperation,
    ) -> Option<OtelContext> {
        let context = self
            .execution
            .runtime
            .run_in_context
            .operation_context(operation)
            .await?;
        Some(mark_agent_trace_context(context))
    }
}

impl Drop for InstrumentationStepScope {
    fn drop(&mut self) {
        if let Some(mut span) = self.turn_span.lock().take() {
            opentelemetry::trace::Span::end(&mut span);
        }
    }
}

/// `resolveStepInstrumentationDecision`.
pub fn resolve_step_instrumentation_decision(
    settings: Option<&OtelHarnessSettings>,
    agent_name: &str,
    conversation: &ConversationContext,
    trace_seed: Option<&adam_protocol::session::SessionTraceContext>,
    persisted: Option<InstrumentationDecision>,
) -> Option<InstrumentationDecision> {
    let settings = settings?;
    if let Some(seed) = trace_seed
        && let Some(decision) = seed.decision
    {
        return Some(decision);
    }
    if let Some(persisted) = persisted {
        return Some(persisted);
    }
    let trace = TraceCaptureContext::new(agent_name, conversation);
    if let Some(seed) = trace_seed {
        return Some(resolve_trace_policy_decision(
            is_sampled_trace(seed.trace_flags).into(),
            &trace,
        ));
    }
    Some(resolve_trace_policy(
        settings.trace_policy.as_ref(),
        &trace,
        |error| tracing::warn!(%error, "instrumentation trace policy failed"),
    ))
}

/// The environment label stamped on `eve.environment` (`resolveInstrumentationEnvironment`).
pub fn instrumentation_environment_label() -> String {
    match resolve_instrumentation_environment() {
        ConversationEnvironment::Development => "development",
        ConversationEnvironment::Preview => "preview",
        ConversationEnvironment::Production => "production",
    }
    .to_string()
}

pub(crate) fn session_trace_to_instrumentation(
    context: &adam_protocol::session::SessionTraceContext,
) -> RuntimeTraceContext {
    RuntimeTraceContext {
        is_remote: None,
        span_id: context.span_id.clone(),
        trace_flags: context.trace_flags,
        trace_id: context.trace_id.clone(),
    }
}

fn trace_seed_of(seed: &adam_protocol::session::SessionTraceContext) -> InstrumentationTraceSeed {
    // Re-resolve the coupled decision/assertion so a seed can never widen what it forwards.
    let resolved = resolve_forwarded_trace_seed(Some(&forwarded_seed_state(seed)), None);
    InstrumentationTraceSeed {
        decision: resolved.as_ref().and_then(|state| state.decision),
        span_id: seed.span_id.clone(),
        trace_flags: resolved
            .as_ref()
            .map(|state| state.trace_flags)
            .unwrap_or(seed.trace_flags),
        trace_id: seed.trace_id.clone(),
    }
}

/// Reads the audience a bound session's conversation resolved to, for callers that only need it.
pub fn bound_audience(session_context: &InstrumentationSessionContext) -> ChannelAudience {
    session_context.conversation.audience
}

/// Re-exported so callers can seed a session trace without importing the key module.
pub use adam_context::keys::SESSION_TRACE_SEED_KEY as SESSION_TRACE_SEED_CONTEXT_KEY;

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::conversation::{
        ConversationChannel, InstrumentationChannelKind, unknown_conversation_context,
    };

    #[test]
    fn no_otel_settings_means_no_decision() {
        assert_eq!(
            resolve_step_instrumentation_decision(
                None,
                "agent",
                &unknown_conversation_context(),
                None,
                None,
            ),
            None
        );
    }

    #[test]
    fn a_seeded_decision_wins_over_everything() {
        let settings = OtelHarnessSettings::default();
        let seed = adam_protocol::session::SessionTraceContext {
            decision: Some(InstrumentationDecision::Record {
                record_inputs: true,
                record_outputs: false,
            }),
            forwarded_trace_policy: None,
            span_id: "0000000000000001".into(),
            trace_flags: 1,
            trace_id: "00000000000000000000000000000001".into(),
        };
        assert_eq!(
            resolve_step_instrumentation_decision(
                Some(&settings),
                "agent",
                &unknown_conversation_context(),
                Some(&seed),
                Some(InstrumentationDecision::Drop),
            ),
            Some(InstrumentationDecision::Record {
                record_inputs: true,
                record_outputs: false
            })
        );
    }

    #[test]
    fn a_persisted_decision_wins_over_the_policy() {
        let settings = OtelHarnessSettings::default();
        assert_eq!(
            resolve_step_instrumentation_decision(
                Some(&settings),
                "agent",
                &unknown_conversation_context(),
                None,
                Some(InstrumentationDecision::Drop),
            ),
            Some(InstrumentationDecision::Drop)
        );
    }

    #[test]
    fn an_unsampled_seed_drops_the_step() {
        let settings = OtelHarnessSettings::default();
        let seed = adam_protocol::session::SessionTraceContext {
            decision: None,
            forwarded_trace_policy: None,
            span_id: "0000000000000001".into(),
            trace_flags: 0,
            trace_id: "00000000000000000000000000000001".into(),
        };
        assert_eq!(
            resolve_step_instrumentation_decision(
                Some(&settings),
                "agent",
                &ConversationContext {
                    channel: ConversationChannel {
                        kind: InstrumentationChannelKind::unknown(),
                        name: None,
                    },
                    ..unknown_conversation_context()
                },
                Some(&seed),
                None,
            ),
            Some(InstrumentationDecision::Drop)
        );
    }
}
