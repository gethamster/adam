//! The `HandleEventFn` wrapper that publishes eve-native lifecycle transitions
//! (`instrumentation/native-events.ts`, the half that needs `HandleEventFn` and the runtime
//! action/task types).
//!
//! `adam_instrumentation::native_events` already owns the *shaping* -- idempotency-key
//! correlation, directional redaction, usage projection, the `session.*`/`turn.*` point-event
//! mapping. This module is the part that could not live there: the wrapper around the harness's
//! own emit function, plus the channel-delivery and background-task settlement publishers that
//! read runtime-owned types.

use std::collections::HashSet;
use std::sync::Arc;

use adam_context::keys::ACTIVE_CHANNEL_DELIVERIES_KEY;
use adam_context::{ContextReaderExt, SharedContext};
use adam_harness::input_request_resolution::ResolvedInputBatch;
use adam_harness::runtime_action_settlement_state::RUNTIME_ACTION_SETTLEMENT_TIMES_KEY;
use adam_harness::types::{HandleEventFn, HarnessEmitFn};
use adam_harness::usage_handoff::{ModelAttemptOutcome, NativeModelStartClaims};
use adam_instrumentation::channel_delivery::settle_channel_deliveries;
use adam_instrumentation::dispatch::InstrumentationHooks;
use adam_instrumentation::lifecycle::{
    InstrumentationActionKind, InstrumentationActionOutcome, InstrumentationAttemptScope,
    InstrumentationChannelDeliveryOutcome, InstrumentationEvent, InstrumentationInputDisplay,
    InstrumentationInputKind, InstrumentationInputOption, InstrumentationInputOptionStyle,
    InstrumentationInputOutcome, InstrumentationInputRequest, InstrumentationInputResponse,
    InstrumentationModelCallCompletedEvent, InstrumentationModelCallFailedEvent,
    InstrumentationModelCallStartedEvent, InstrumentationModelRef, InstrumentationOperationRef,
    InstrumentationParentLineage, InstrumentationStepAttemptMetadataEvent,
    InstrumentationStepAttemptStartedEvent, InstrumentationTraceContext, InstrumentationUsage,
    action_idempotency_key, attempt_idempotency_key, input_idempotency_key,
    model_call_idempotency_key,
};
use adam_instrumentation::native_events::{
    NativeActionOutcome, NativeActionRequest, NativeBackgroundTaskOutcome, NativeEventScope,
    NativeInputRequest, NativeLifecycleTransition, action_started_event, action_terminal_event,
    background_task_settlement_event, find_action_correlation, input_requested_event,
    input_resolved_event, instrumentation_usage, to_lifecycle_event,
};
use adam_instrumentation::trace_policy::TraceCaptureContext;
use adam_protocol::action_types::{RuntimeActionRequest, RuntimeActionResult, SubagentResult};
use adam_protocol::conversation::ConversationEnvironment;
use adam_protocol::input::{InputDisplay, InputOptionStyle, InputRequest, InputRequestKind};
use adam_protocol::{
    ActionResultStatus, ChannelAudience, InputResolutionOutcome, StreamEventBody, TaskStatus,
    TaskView, TaskViewState,
};
use adam_tasks::task_id::{DeriveTaskIdInput, derive_task_id};
use parking_lot::Mutex;

use crate::runtime::{ActiveAttempt, AttemptScopeSource};

/// `CreateInstrumentationHandleEventInput`.
pub struct CreateInstrumentationHandleEventInput {
    pub agent_name: Option<String>,
    pub channel_kind: Option<String>,
    pub channel_audience: Option<ChannelAudience>,
    pub ctx: SharedContext,
    pub environment: ConversationEnvironment,
    pub get_attempt_scope: Option<AttemptScopeSource>,
    pub handle_event: Option<HandleEventFn>,
    pub hooks: Option<InstrumentationHooks>,
    pub parent_lineage: Option<InstrumentationParentLineage>,
    pub parent_trace_context: Option<InstrumentationTraceContext>,
    pub root_session_id: Option<String>,
    pub schedule_id: Option<String>,
    pub session_id: String,
    pub title: Option<String>,
    pub turn_id: Option<String>,
}

/// Publishes eve-native lifecycle transitions after durable event acceptance.
pub fn create_instrumentation_handle_event(
    input: CreateInstrumentationHandleEventInput,
) -> Option<HandleEventFn> {
    create_instrumentation_handle_event_with_claims(input, NativeModelTerminalClaims::default())
}

/// One publisher's direct callbacks and event-pump wrapper share this ephemeral claim only.
/// It is not a global model registry, provider authority, or durable delivery acknowledgement.
#[derive(Clone, Default)]
pub(crate) struct NativeModelTerminalClaims(Arc<Mutex<HashSet<String>>>);
impl NativeModelTerminalClaims {
    pub(crate) fn claim(&self, attempt_id: &str) -> bool {
        self.0.lock().insert(attempt_id.to_string())
    }
}

pub(crate) fn create_instrumentation_handle_event_with_claims(
    input: CreateInstrumentationHandleEventInput,
    model_terminals: NativeModelTerminalClaims,
) -> Option<HandleEventFn> {
    let Some(hooks) = input.hooks.clone() else {
        return input.handle_event;
    };
    let handle_event = input.handle_event.clone()?;
    let scope = Arc::new(NativeEventScope {
        agent_name: input.agent_name.clone(),
        channel_kind: input.channel_kind.clone(),
        channel_audience: input.channel_audience,
        parent_lineage: input.parent_lineage.clone(),
        parent_trace_context: input.parent_trace_context.clone(),
        root_session_id: input.root_session_id.clone(),
        schedule_id: input.schedule_id.clone(),
        session_id: input.session_id.clone(),
        title: input.title.clone(),
    });
    // The stream pump is a separate task; share only the native observation's start bit.
    let native_model_starts = adam_harness::usage_handoff::current_native_model_start_claims();
    let published_actions: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));
    let published_inputs: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));
    let published_attempts: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));
    // The model id the last `step.started` named. The harness emits `step.started` at the step
    // boundary, *before* it prepares the attempt, so the model-call events it implies can only be
    // published once an attempt exists to attribute them to.
    let last_model_id: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let active_turn_id: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(input.turn_id.clone()));
    let get_attempt_scope = input.get_attempt_scope.clone();
    let ctx = input.ctx.clone();
    let environment = input.environment;
    let session_id = input.session_id.clone();
    let policy_agent_name = input.agent_name.clone().unwrap_or_default();
    let audience = input.channel_audience.unwrap_or(ChannelAudience::Unknown);

    let wrapped: HarnessEmitFn = Arc::new(move |event, messages| {
        let handle_event = handle_event.clone();
        let hooks = hooks.clone();
        let scope = scope.clone();
        let published_actions = published_actions.clone();
        let published_inputs = published_inputs.clone();
        let published_attempts = published_attempts.clone();
        let native_model_starts = native_model_starts.clone();
        let model_terminals = model_terminals.clone();
        let last_model_id = last_model_id.clone();
        let active_turn_id = active_turn_id.clone();
        let get_attempt_scope = get_attempt_scope.clone();
        let ctx = ctx.clone();
        let session_id = session_id.clone();
        let policy_agent_name = policy_agent_name.clone();
        Box::pin(async move {
            handle_event(event.clone(), messages).await?;
            if let StreamEventBody::StepStarted(data) = &event {
                *last_model_id.lock() = Some(data.model_id.clone());
            }
            // Open the attempt's `agent.step` and `chat <model>` spans as soon as both halves
            // are known: the model id from `step.started` and the attempt from the harness's
            // `prepare_attempt`.
            let model_id = last_model_id.lock().clone();
            publish_attempt_start(
                &hooks,
                get_attempt_scope.as_ref(),
                model_id,
                &published_attempts,
                native_model_starts.as_ref(),
            )
            .await;
            let turn_id = active_turn_id.lock().clone();
            let lifecycle_event = native_lifecycle_event(&scope, &event, turn_id.as_deref());
            if let StreamEventBody::TurnStarted(data) = &event {
                *active_turn_id.lock() = Some(data.turn_id.clone());
            }
            settle_deliveries_for_terminal(
                &ctx,
                &hooks,
                &event,
                &policy_agent_name,
                audience,
                environment,
            )
            .await;
            if let Some(lifecycle_event) = lifecycle_event {
                hooks.publish(lifecycle_event).await;
            }
            match &event {
                StreamEventBody::ActionsRequested(data) => {
                    publish_action_starts(
                        &hooks,
                        &session_id,
                        &data.turn_id,
                        &data.actions,
                        get_attempt_scope.as_ref(),
                        &published_actions,
                    )
                    .await;
                }
                StreamEventBody::ActionResult(data) => {
                    publish_action_terminal(
                        &ctx,
                        &hooks,
                        &session_id,
                        &data.result,
                        data.status,
                        data.error.as_ref(),
                    )
                    .await;
                }
                StreamEventBody::StepCompleted(data) => {
                    publish_model_call_completed(
                        &hooks,
                        data,
                        get_attempt_scope.as_ref(),
                        native_model_starts.as_ref(),
                        &model_terminals,
                    )
                    .await;
                }
                StreamEventBody::StepFailed(data) => {
                    publish_model_call_failed(
                        &hooks,
                        data,
                        get_attempt_scope.as_ref(),
                        native_model_starts.as_ref(),
                        &model_terminals,
                    )
                    .await;
                }
                StreamEventBody::InputRequested(data) => {
                    publish_input_starts(
                        &hooks,
                        &session_id,
                        &data.turn_id,
                        &data.requests,
                        get_attempt_scope.as_ref(),
                        &published_inputs,
                    )
                    .await;
                }
                _ => {}
            }
            Ok(())
        })
    });
    Some(wrapped)
}

/// Maps one stream event to the native `session.*`/`turn.*` transition eve publishes for it
/// (`toLifecycleEvent`).
fn native_lifecycle_event(
    scope: &NativeEventScope,
    event: &StreamEventBody,
    active_turn_id: Option<&str>,
) -> Option<InstrumentationEvent> {
    let transition = match event {
        StreamEventBody::SessionStarted(_) => NativeLifecycleTransition::SessionStarted,
        StreamEventBody::SessionCompleted => NativeLifecycleTransition::SessionCompleted {
            turn_id: active_turn_id.map(str::to_string),
        },
        StreamEventBody::SessionWaiting(_) => NativeLifecycleTransition::SessionWaiting {
            turn_id: active_turn_id.map(str::to_string),
        },
        StreamEventBody::SessionFailed(data) => NativeLifecycleTransition::SessionFailed {
            turn_id: active_turn_id.map(str::to_string),
            message: data.message.clone(),
        },
        StreamEventBody::TurnStarted(data) => NativeLifecycleTransition::TurnStarted {
            turn_id: data.turn_id.clone(),
            sequence: data.sequence,
        },
        StreamEventBody::TurnCompleted(data) => NativeLifecycleTransition::TurnCompleted {
            turn_id: data.turn_id.clone(),
        },
        StreamEventBody::TurnCancelled(data) => NativeLifecycleTransition::TurnCancelled {
            turn_id: data.turn_id.clone(),
        },
        StreamEventBody::TurnFailed(data) => NativeLifecycleTransition::TurnFailed {
            turn_id: data.turn_id.clone(),
            message: data.message.clone(),
        },
        _ => return None,
    };
    Some(to_lifecycle_event(scope, transition))
}

/// Settles every still-active channel delivery when a turn or session reaches a terminal event.
async fn settle_deliveries_for_terminal(
    ctx: &SharedContext,
    hooks: &InstrumentationHooks,
    event: &StreamEventBody,
    policy_agent_name: &str,
    audience: ChannelAudience,
    environment: ConversationEnvironment,
) {
    let (outcome, include_turn, error, error_code) = match event {
        StreamEventBody::TurnCancelled(_) => (
            InstrumentationChannelDeliveryOutcome::Cancelled,
            true,
            None,
            None,
        ),
        StreamEventBody::TurnCompleted(_) => (
            InstrumentationChannelDeliveryOutcome::Completed,
            true,
            None,
            None,
        ),
        StreamEventBody::TurnFailed(data) => (
            InstrumentationChannelDeliveryOutcome::Failed,
            true,
            Some(serde_json::json!({ "message": data.message })),
            Some(data.code.clone()),
        ),
        StreamEventBody::SessionCompleted => (
            InstrumentationChannelDeliveryOutcome::Completed,
            false,
            None,
            None,
        ),
        StreamEventBody::SessionFailed(data) => (
            InstrumentationChannelDeliveryOutcome::Failed,
            true,
            Some(serde_json::json!({ "message": data.message })),
            Some(data.code.clone()),
        ),
        _ => return,
    };
    let active = {
        let guard = ctx.lock();
        guard.get(&ACTIVE_CHANNEL_DELIVERIES_KEY).cloned()
    };
    let Some(active) = active.filter(|active| !active.is_empty()) else {
        return;
    };
    settle_channel_deliveries(
        hooks,
        &active,
        TraceCaptureContext {
            agent_name: policy_agent_name.to_string(),
            audience,
            environment,
            ..Default::default()
        },
        outcome,
        include_turn,
        error,
        error_code,
    )
    .await;
    ctx.lock().delete(&ACTIVE_CHANNEL_DELIVERIES_KEY);
}

async fn publish_input_starts(
    hooks: &InstrumentationHooks,
    session_id: &str,
    turn_id: &str,
    requests: &[InputRequest],
    get_attempt_scope: Option<&AttemptScopeSource>,
    published: &Mutex<HashSet<String>>,
) {
    let Some(scope) = get_attempt_scope
        .and_then(|source| source())
        .map(|a| a.scope)
    else {
        return;
    };
    let captures_outputs = hooks.captures_outputs.unwrap_or(hooks.captures_content);
    for request in requests {
        let idempotency_key = input_idempotency_key(session_id, turn_id, &request.request_id);
        if !published.lock().insert(idempotency_key) {
            continue;
        }
        let event = input_requested_event(
            session_id,
            turn_id,
            scope.clone(),
            NativeInputRequest {
                request_id: request.request_id.clone(),
                call_id: request.action.call_id.clone(),
                tool_name: request.action.tool_name.clone(),
                kind: input_kind(request.kind),
                request: InstrumentationInputRequest {
                    allow_freeform: request.allow_freeform,
                    display: request.display.map(input_display),
                    options: request.options.as_ref().map(|options| {
                        options
                            .iter()
                            .map(|option| InstrumentationInputOption {
                                description: option.description.clone(),
                                id: option.id.clone(),
                                label: option.label.clone(),
                                style: option.style.map(input_option_style),
                            })
                            .collect()
                    }),
                    prompt: request.prompt.clone(),
                },
            },
            captures_outputs,
        );
        hooks.publish(event).await;
    }
}

/// Publishes accepted input resolutions against their original request scope
/// (`publishInputResolutions`).
pub async fn publish_input_resolutions(
    hooks: &InstrumentationHooks,
    batch: &ResolvedInputBatch,
    session_id: &str,
) {
    let captures_inputs = hooks.captures_inputs.unwrap_or(hooks.captures_content);
    for resolved in &batch.inputs {
        let event = input_resolved_event(
            session_id,
            &batch.event.turn_id,
            &resolved.request.request_id,
            input_kind(resolved.request.kind),
            input_outcome(resolved.outcome),
            resolved
                .response
                .as_ref()
                .map(|response| InstrumentationInputResponse {
                    option_id: response.option_id.clone(),
                    text: response.text.clone(),
                }),
            captures_inputs,
        );
        if let Some(event) = event {
            hooks.publish(event).await;
        }
    }
}

async fn publish_action_starts(
    hooks: &InstrumentationHooks,
    session_id: &str,
    turn_id: &str,
    actions: &[RuntimeActionRequest],
    get_attempt_scope: Option<&AttemptScopeSource>,
    published: &Mutex<HashSet<String>>,
) {
    let Some(scope) = get_attempt_scope
        .and_then(|source| source())
        .map(|a| a.scope)
    else {
        return;
    };
    let captures_inputs = hooks.captures_inputs.unwrap_or(hooks.captures_content);
    for action in actions {
        // Observational children do not own model-call correlation or settlement.
        if action.parent_call_id().is_some() {
            continue;
        }
        let idempotency_key = action_idempotency_key(session_id, turn_id, action.call_id());
        if !published.lock().insert(idempotency_key) {
            continue;
        }
        let event = action_started_event(
            session_id,
            turn_id,
            scope.clone(),
            NativeActionRequest {
                call_id: action.call_id().to_string(),
                input: Some(serde_json::Value::Object(action.input().clone())),
                is_workflow_tool: action.is_workflow_tool_action(),
                kind: action_kind(action),
                name: action_name(action),
            },
            captures_inputs,
        );
        hooks.publish(event).await;
    }
}

async fn publish_action_terminal(
    ctx: &SharedContext,
    hooks: &InstrumentationHooks,
    session_id: &str,
    result: &RuntimeActionResult,
    status: ActionResultStatus,
    error: Option<&adam_protocol::ActionResultError>,
) {
    if result.parent_call_id().is_some() {
        return;
    }
    let Some(correlation) = find_action_correlation(session_id, result.call_id()) else {
        return;
    };
    // An admitted background-task receipt is not a settlement: the action stays open until the
    // task itself settles (`publishBackgroundTaskSettlements`).
    if status == ActionResultStatus::Completed
        && read_background_task_receipt(result, &correlation.scope).is_some()
    {
        return;
    }
    let captures_outputs = hooks.captures_outputs.unwrap_or(hooks.captures_content);
    let accepted_at_ms = {
        let guard = ctx.lock();
        guard
            .get(&RUNTIME_ACTION_SETTLEMENT_TIMES_KEY)
            .and_then(|times| times.get(result.call_id()).copied())
            .map(|ms| ms as f64)
    };
    let outcome = if status == ActionResultStatus::Completed {
        NativeActionOutcome::Completed {
            output: Some(result.output().clone()),
            usage: action_usage(result),
        }
    } else {
        NativeActionOutcome::Settled {
            outcome: match status {
                ActionResultStatus::Rejected => InstrumentationActionOutcome::Rejected,
                _ => InstrumentationActionOutcome::Failed,
            },
            error: Some(match error {
                None => result.output().clone(),
                Some(error) => serde_json::json!({
                    "code": error.code,
                    "message": error.message,
                }),
            }),
            error_code: error.map(|error| error.code.clone()),
        }
    };
    let event = action_terminal_event(
        session_id,
        result.call_id(),
        accepted_at_ms,
        outcome,
        captures_outputs,
    );
    if let Some(event) = event {
        hooks.publish(event).await;
    }
}

/// Settles actions whose model-facing result was an admitted background-task receipt
/// (`publishBackgroundTaskSettlements`).
pub async fn publish_background_task_settlements(
    hooks: &InstrumentationHooks,
    accepted_at_ms: Option<f64>,
    views: &[TaskView],
) {
    let captures_outputs = hooks.captures_outputs.unwrap_or(hooks.captures_content);
    let accepted_at_ms = accepted_at_ms.unwrap_or_else(now_ms);
    for view in views {
        let outcome = match &view.state {
            TaskViewState::Completed { last_output } => NativeBackgroundTaskOutcome::Completed {
                output: Some(last_output.data.clone()),
                usage: task_usage(view),
            },
            TaskViewState::Failed { last_output } => NativeBackgroundTaskOutcome::Failed {
                output: Some(last_output.data.clone()),
            },
            TaskViewState::Cancelled => NativeBackgroundTaskOutcome::Cancelled,
            // Working and input-required tasks are not settlements.
            _ => continue,
        };
        debug_assert!(matches!(
            view.status(),
            TaskStatus::Completed | TaskStatus::Failed | TaskStatus::Cancelled
        ));
        let event = background_task_settlement_event(
            &view.task_id,
            accepted_at_ms,
            outcome,
            captures_outputs,
        );
        if let Some(event) = event {
            hooks.publish(event).await;
        }
    }
}

fn task_usage(view: &TaskView) -> Option<InstrumentationUsage> {
    let usage = view.usage.as_ref()?;
    Some(instrumentation_usage(
        Some(usage.input_tokens),
        Some(usage.output_tokens),
        Some(usage.cache_read_tokens),
        Some(usage.cache_write_tokens),
    ))
}

fn read_background_task_receipt(
    result: &RuntimeActionResult,
    scope: &InstrumentationAttemptScope,
) -> Option<String> {
    let output = result.output().as_object()?;
    if output.get("status").and_then(serde_json::Value::as_str) != Some("working") {
        return None;
    }
    let task_id = output.get("taskId")?.as_str()?;
    let expected = derive_task_id(DeriveTaskIdInput {
        call_id: result.call_id(),
        parent_session_id: &scope.session_id,
        parent_turn_id: &scope.turn_id,
    });
    (task_id == expected).then(|| task_id.to_string())
}

fn action_usage(result: &RuntimeActionResult) -> Option<InstrumentationUsage> {
    let RuntimeActionResult::SubagentResult(SubagentResult::Child(child)) = result else {
        return None;
    };
    // eve gates this on `origin === "child"`; adam's `ChildOrigin` is a literal marker, so the
    // variant itself already proves the result came from a child turn.
    let usage = child.usage.as_ref()?;
    Some(instrumentation_usage(
        Some(usage.input_tokens),
        Some(usage.output_tokens),
        Some(usage.cache_read_tokens),
        Some(usage.cache_write_tokens),
    ))
}

fn action_kind(action: &RuntimeActionRequest) -> InstrumentationActionKind {
    match action {
        RuntimeActionRequest::LoadSkill { .. } => InstrumentationActionKind::LoadSkill,
        RuntimeActionRequest::RemoteAgentCall { .. } => InstrumentationActionKind::RemoteAgentCall,
        RuntimeActionRequest::SubagentCall { .. } => InstrumentationActionKind::SubagentCall,
        // eve collapses a workflow tool call onto `tool-call`; `isWorkflowTool` carries the rest.
        RuntimeActionRequest::ToolCall { .. } | RuntimeActionRequest::WorkflowToolCall { .. } => {
            InstrumentationActionKind::ToolCall
        }
    }
}

fn action_name(action: &RuntimeActionRequest) -> String {
    match action {
        RuntimeActionRequest::ToolCall { tool_name, .. }
        | RuntimeActionRequest::WorkflowToolCall { tool_name, .. } => tool_name.clone(),
        RuntimeActionRequest::LoadSkill { .. } => "load_skill".to_string(),
        RuntimeActionRequest::RemoteAgentCall { name, .. }
        | RuntimeActionRequest::SubagentCall { name, .. } => name.clone(),
    }
}

fn input_kind(kind: InputRequestKind) -> InstrumentationInputKind {
    match kind {
        InputRequestKind::Question => InstrumentationInputKind::Question,
        InputRequestKind::SessionLimit => InstrumentationInputKind::SessionLimit,
        InputRequestKind::ToolApproval => InstrumentationInputKind::ToolApproval,
    }
}

fn input_display(display: InputDisplay) -> InstrumentationInputDisplay {
    match display {
        InputDisplay::Confirmation => InstrumentationInputDisplay::Confirmation,
        InputDisplay::Select => InstrumentationInputDisplay::Select,
        InputDisplay::Text => InstrumentationInputDisplay::Text,
    }
}

fn input_option_style(style: InputOptionStyle) -> InstrumentationInputOptionStyle {
    match style {
        InputOptionStyle::Danger => InstrumentationInputOptionStyle::Danger,
        InputOptionStyle::Default => InstrumentationInputOptionStyle::Default,
        InputOptionStyle::Primary => InstrumentationInputOptionStyle::Primary,
    }
}

fn input_outcome(outcome: InputResolutionOutcome) -> InstrumentationInputOutcome {
    match outcome {
        InputResolutionOutcome::Answered => InstrumentationInputOutcome::Answered,
        InputResolutionOutcome::Approved => InstrumentationInputOutcome::Approved,
        InputResolutionOutcome::Denied => InstrumentationInputOutcome::Denied,
        InputResolutionOutcome::Ignored => InstrumentationInputOutcome::Ignored,
        InputResolutionOutcome::Invalid => InstrumentationInputOutcome::Invalid,
    }
}

/// The wire spelling of a finish reason (`kebab-case`, as the protocol serializes it).
fn finish_reason_str(reason: adam_protocol::AssistantStepFinishReason) -> String {
    serde_json::to_value(reason)
        .ok()
        .and_then(|value| value.as_str().map(str::to_string))
        .unwrap_or_else(|| "other".to_string())
}

fn now_ms() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as f64)
        .unwrap_or(0.0)
}

// -------------------------------------------------------------------------------------------
// Model-call boundaries
//
// eve publishes `step.attempt.started` and the three `model.call.*` events from its AI SDK
// telemetry bridge (`instrumentation/ai-sdk-hook-bridge.ts`), which hooks callbacks the Vercel
// AI SDK invokes around each generation. adam has no AI SDK: the harness owns the model call
// itself and reports it on the durable stream as `step.started`/`step.completed`/`step.failed`,
// carrying exactly the same facts (model id, finish reason, usage, provider metadata). This
// module derives the same four instrumentation events from those, so the `agent.step` and
// `chat <model>` spans and their usage attributes are byte-identical to eve's.
//
// `instrumentation/ai-sdk-telemetry.ts` (`ai-sdk-telemetry.test.ts`) is the sibling module that
// wraps the npm `ai` package's own pluggable `Telemetry` plugin surface: a
// `globalThis.AI_SDK_TELEMETRY_INTEGRATIONS` array any third-party npm code can push onto,
// `registerTelemetry` from `ai`, and a `Proxy` over whichever `Telemetry` object is passed that
// intercepts `onError`/`onToolExecutionEnd` and replaces error content with a generic message
// before the AI SDK's own OTel integration exports a span. adam has no `ai` npm dependency and no
// equivalent pluggable global telemetry-integration registry for third-party code to extend, and
// adam's error sanitization happens the other way around: policy decides the projected error
// content *before* the span call (`adam-tracing::agent_span_error::record_agent_span_error`,
// exercised end-to-end with a real OTel exporter by
// `agent_otel_provider_eve_ports.rs`, which ports `tracing/agent-otel-provider.test.ts`), not by
// proxying a third-party SDK plugin's callbacks. All 6 titles are **adapted** (JS/npm/`ai`-SDK-
// plugin-only, no Rust equivalent):
// - "is empty when nothing has registered"
// - "reports the integrations in registration order"
// - "warns once when eve's integration cannot be identity-matched"
// - "replaces only eve's OTel integration in error-safe mode"
// - "replaces operation and tool errors without changing correlation"
// - "keeps sentinel errors out of real OpenTelemetry spans"
// -------------------------------------------------------------------------------------------

/// The provider half of a model id (`anthropic/claude-sonnet-4` -> `anthropic`).
pub(crate) fn model_provider(model_id: &str) -> String {
    match model_id.split_once('/') {
        Some((provider, _)) if !provider.is_empty() => provider.to_string(),
        _ => "unknown".to_string(),
    }
}

/// Publishes `step.attempt.started` and `model.call.started` for the active attempt, once.
async fn publish_attempt_start(
    hooks: &InstrumentationHooks,
    get_attempt_scope: Option<&AttemptScopeSource>,
    model_id: Option<String>,
    published_attempts: &Mutex<HashSet<String>>,
    native_model_starts: Option<&NativeModelStartClaims>,
) {
    let (Some(attempt), Some(model_id)) = (get_attempt_scope.and_then(|source| source()), model_id)
    else {
        return;
    };
    let ActiveAttempt {
        scope,
        runtime_context,
    } = attempt;
    if let Some(claims) = native_model_starts {
        if claims.claim(&scope.attempt_id) != Some(true) {
            return;
        }
    } else if adam_harness::usage_handoff::claim_native_model_start(&scope.attempt_id)
        == Some(false)
    {
        return;
    }
    let attempt_key = attempt_idempotency_key(&scope);
    if !published_attempts.lock().insert(attempt_key.clone()) {
        return;
    }
    hooks
        .publish(InstrumentationEvent::StepAttemptStarted(
            InstrumentationStepAttemptStartedEvent {
                idempotency_key: attempt_key,
                operation: InstrumentationOperationRef {
                    model_id: model_id.clone(),
                    operation_id: "ai.streamText".to_string(),
                    provider: model_provider(&model_id),
                },
                runtime_context: (!runtime_context.is_empty()).then(|| runtime_context.clone()),
                scope: scope.clone(),
            },
        ))
        .await;
    hooks
        .publish(InstrumentationEvent::ModelCallStarted(
            InstrumentationModelCallStartedEvent {
                idempotency_key: model_call_idempotency_key(&scope, scope.step_index),
                input: None,
                model: InstrumentationModelRef {
                    model_id: model_id.clone(),
                    provider: model_provider(&model_id),
                },
                runtime_context: (!runtime_context.is_empty()).then_some(runtime_context),
                scope,
            },
        ))
        .await;
}

fn allows_model_terminal(
    native: Option<&NativeModelStartClaims>,
    attempt_id: &str,
    outcome: ModelAttemptOutcome,
) -> bool {
    match native {
        Some(claims) => claims.allows_terminal(attempt_id, outcome) == Some(true),
        None => {
            adam_harness::usage_handoff::native_model_terminal_projection_allowed(
                attempt_id, outcome,
            ) != Some(false)
        }
    }
}

async fn publish_model_call_completed(
    hooks: &InstrumentationHooks,
    data: &adam_protocol::StepCompletedData,
    get_attempt_scope: Option<&AttemptScopeSource>,
    native_model_claims: Option<&NativeModelStartClaims>,
    model_terminals: &NativeModelTerminalClaims,
) {
    let Some(attempt) = get_attempt_scope.and_then(|source| source()) else {
        return;
    };
    let scope = attempt.scope;
    if !allows_model_terminal(
        native_model_claims,
        &scope.attempt_id,
        ModelAttemptOutcome::Completed,
    ) || (native_model_claims.is_some() && !model_terminals.claim(&scope.attempt_id))
    {
        return;
    }
    let usage = data
        .usage
        .as_ref()
        .map(|usage| {
            instrumentation_usage(
                usage.input_tokens,
                usage.output_tokens,
                usage.cache_read_tokens,
                usage.cache_write_tokens,
            )
        })
        .unwrap_or_default();
    hooks
        .publish(InstrumentationEvent::ModelCallCompleted(
            InstrumentationModelCallCompletedEvent {
                content: None,
                finish_reason: finish_reason_str(data.finish_reason),
                idempotency_key: model_call_idempotency_key(&scope, scope.step_index),
                response_model_id: None,
                response_id: None,
                scope: scope.clone(),
                usage,
            },
        ))
        .await;
    if let Some(metadata) = &data.provider_metadata
        && let Ok(serde_json::Value::Object(metadata)) = serde_json::to_value(metadata)
    {
        hooks
            .publish(InstrumentationEvent::StepAttemptMetadata(
                InstrumentationStepAttemptMetadataEvent {
                    idempotency_key: attempt_idempotency_key(&scope),
                    provider_metadata: metadata,
                    scope,
                },
            ))
            .await;
    }
}

async fn publish_model_call_failed(
    hooks: &InstrumentationHooks,
    data: &adam_protocol::StepFailedData,
    get_attempt_scope: Option<&AttemptScopeSource>,
    native_model_claims: Option<&NativeModelStartClaims>,
    model_terminals: &NativeModelTerminalClaims,
) {
    let Some(attempt) = get_attempt_scope.and_then(|source| source()) else {
        return;
    };
    let scope = attempt.scope;
    if !allows_model_terminal(
        native_model_claims,
        &scope.attempt_id,
        ModelAttemptOutcome::Failed,
    ) || (native_model_claims.is_some() && !model_terminals.claim(&scope.attempt_id))
    {
        return;
    }
    hooks
        .publish(InstrumentationEvent::ModelCallFailed(
            InstrumentationModelCallFailedEvent {
                error: Some(serde_json::json!({
                    "code": data.code,
                    "message": data.message,
                })),
                idempotency_key: model_call_idempotency_key(&scope, scope.step_index),
                scope,
            },
        ))
        .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::action_types::ToolCallActionRequest;

    #[test]
    fn terminal_claim_is_shared_only_with_its_own_publisher_pump() {
        let first = NativeModelTerminalClaims::default();
        let pump = first.clone();
        let independently_configured = NativeModelTerminalClaims::default();
        assert!(first.claim("native-attempt"));
        assert!(!pump.claim("native-attempt"));
        assert!(
            independently_configured.claim("native-attempt"),
            "a filtered or unregistered publisher cannot consume another runtime's terminal"
        );
        assert!(!first.claim("native-attempt"));
    }

    #[test]
    fn an_action_name_reads_the_tool_name() {
        let action = RuntimeActionRequest::ToolCall {
            parent_call_id: None,
            call_id: "c".into(),
            input: Default::default(),
            tool_name: "bash".into(),
        };
        assert_eq!(action_name(&action), "bash");
        assert_eq!(action_kind(&action), InstrumentationActionKind::ToolCall);
    }

    #[test]
    fn a_workflow_tool_call_is_still_a_tool_call_kind() {
        let action = RuntimeActionRequest::WorkflowToolCall {
            call_id: "c".into(),
            input: Default::default(),
            tool_name: "deploy".into(),
            workflow_id: "w".into(),
        };
        assert_eq!(action_kind(&action), InstrumentationActionKind::ToolCall);
        assert!(action.is_workflow_tool_action());
    }

    #[test]
    fn a_load_skill_action_is_named_load_skill() {
        let action = RuntimeActionRequest::LoadSkill {
            call_id: "c".into(),
            input: Default::default(),
        };
        assert_eq!(action_name(&action), "load_skill");
    }

    #[test]
    fn a_tool_result_that_is_not_a_receipt_settles_normally() {
        let scope = InstrumentationAttemptScope {
            attempt_id: "a".into(),
            attempt_index: 0,
            channel_audience: None,
            function_id: None,
            root_session_id: None,
            session_id: "s".into(),
            step_index: 0,
            turn_id: "t".into(),
        };
        let result =
            RuntimeActionResult::ToolResult(adam_protocol::action_types::ToolResultActionResult {
                parent_call_id: None,
                call_id: "c".into(),
                is_error: None,
                kind: adam_protocol::action_types::ToolResultKind,
                output: serde_json::json!({"ok": true}),
                tool_name: "bash".into(),
            });
        assert!(read_background_task_receipt(&result, &scope).is_none());
        let _ = ToolCallActionRequest {
            parent_call_id: None,
            call_id: "c".into(),
            input: Default::default(),
            kind: adam_protocol::action_types::ToolCallKind,
            tool_name: "bash".into(),
        };
    }
}
