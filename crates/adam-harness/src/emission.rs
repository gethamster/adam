//! Stream event emission for one harness step (`harness/emission.ts`).

mod attempt_calls;
pub use attempt_calls::AttemptCalls;

use adam_context::ContextReaderExt;
use std::collections::HashSet;
use std::sync::Arc;

use adam_protocol::{
    ActionInputAppendedData, ActionPartialData, ActionsRequestedData, AssistantStepFinishReason,
    FailureEnvelope, JsonObject, MessageAppendedData, MessageCompletedData, ModelMessage,
    ReasoningAppendedData, ReasoningCompletedData, RunMode, RuntimeIdentity, RuntimeTraceContext,
    SessionFailedData, SessionStartedData, StepFailedData, StepStartedData, StreamEventBody,
    ToolContentPart, ToolResultActionResult, TurnCompletedData, TurnFailedData, TurnStartedData,
    create_action_result_event, create_message_received_event, create_session_waiting_event,
};
use futures::StreamExt;
use futures::stream::BoxStream;

use crate::action_presentation::{
    RuntimeActionRequestProjection, collect_action_presentation,
    create_presented_runtime_action_request_from_tool_call,
};
use crate::action_result_helpers::{
    create_runtime_tool_result_from_step_result, create_runtime_tool_result_from_tool_error,
    create_tool_result_message_part_from_tool_error,
};
use crate::emission_state::HarnessEmissionState;
use crate::error::{HarnessError, HarnessResult};
use crate::finish_reason::normalize_assistant_step_finish_reason;
use crate::inline_tool_authorization::is_inline_authorization_tool_result;
use crate::interruptible_stream::interrupt_stream_on_failure;
use crate::messages::framework_message_kind_for_step_input;
use crate::model_call::HarnessStreamPart;
use crate::ordered_stream_emitter::OrderedStreamEmitter;
use crate::step_hooks::{StepToolCall, StepToolResult};
use crate::stream_actions::ProviderStreamActionBatch;
use crate::tool_call_input_errors::{
    create_invalid_tool_call_input_error, is_invalid_tool_call, resolve_provider_tool_call_request,
};
use crate::tool_presentation::{project_delta_presentation, project_result_presentation};
use crate::types::{HarnessEmitFn, HarnessToolMap, StepInput};
use crate::usage_handoff::{
    ProviderCallDescriptor, ProviderCallEmitFn, ProviderCallLookup, current_session_delivery_sink,
};

pub use crate::emission_state::{
    get_harness_emission_state, is_harness_between_turns, set_harness_emission_state,
};

/// The `session.waiting` event for a session's continuation token.
pub fn session_waiting_event(continuation_token: &str) -> StreamEventBody {
    create_session_waiting_event(continuation_token)
}

pub(crate) fn service_message_author(auth: &adam_protocol::SessionAuthContext) -> Option<String> {
    let namespace = auth.authenticator.strip_suffix("-service")?;
    let actor = auth.attributes.get(&format!("{namespace}_actor_id"))?;
    if auth
        .attributes
        .keys()
        .filter(|key| key.ends_with("_actor_id") && !key.ends_with("_initiating_actor_id"))
        .count()
        != 1
    {
        return None;
    }
    match actor {
        adam_protocol::AuthAttributeValue::One(actor) => Some(actor.clone()),
        _ => None,
    }
}

#[cfg(test)]
mod service_author_tests {
    use super::service_message_author;
    use adam_protocol::{AuthAttributeValue, SessionAuthContext};

    #[test]
    fn canonical_message_authors_require_one_unambiguous_actor() {
        let mut auth: SessionAuthContext = serde_json::from_value(serde_json::json!({
            "authenticator":"studio-service", "principalId":"conversation",
            "principalType":"service", "attributes":{"studio_actor_id":"actor"}
        }))
        .unwrap();
        assert_eq!(service_message_author(&auth).as_deref(), Some("actor"));
        auth.attributes.insert(
            "other_actor_id".into(),
            AuthAttributeValue::One("other".into()),
        );
        assert_eq!(service_message_author(&auth), None);
        auth.attributes.remove("other_actor_id");
        auth.authenticator = "other-service".into();
        assert_eq!(service_message_author(&auth), None);
        auth.attributes.clear();
        auth.attributes.insert(
            "other_actor_id".into(),
            AuthAttributeValue::One("actor".into()),
        );
        assert_eq!(service_message_author(&auth).as_deref(), Some("actor"));
    }
    #[test]
    fn automation_authors_use_the_current_actor_not_the_audit_initiator() {
        let mut auth: SessionAuthContext = serde_json::from_value(serde_json::json!({
            "authenticator":"studio-service",
            "principalId":"[\"https://identity.example\",\"runtime\"]",
            "principalType":"service", "issuer":"https://identity.example", "subject":"runtime",
            "attributes":{
                "studio_actor_id":"current-actor",
                "studio_organization_id":"organization",
                "studio_conversation_id":"conversation",
                "studio_automation_grant_id":"automation",
                "studio_invocation_id":"invocation",
                "studio_initiating_actor_id":"initiating-actor"
            }
        }))
        .unwrap();
        assert_eq!(
            service_message_author(&auth).as_deref(),
            Some("current-actor")
        );
        auth.attributes.insert(
            "other_actor_id".into(),
            AuthAttributeValue::One("other".into()),
        );
        assert_eq!(service_message_author(&auth), None);
    }
}

/// Emits `session.started` (once), `turn.started`, and `message.received` at the beginning of a
/// new turn. Returns updated emission state.
pub async fn emit_turn_preamble(
    emit: &HarnessEmitFn,
    input: &StepInput,
    state: &HarnessEmissionState,
    messages: Vec<ModelMessage>,
    runtime_identity: Option<&RuntimeIdentity>,
    trace_context: Option<&RuntimeTraceContext>,
) -> HarnessResult<HarnessEmissionState> {
    // Steering re-enters an open turn: keep its id and step index and skip `turn.started`.
    let steering = !state.turn_id.is_empty();
    let turn_id = if steering {
        state.turn_id.clone()
    } else {
        format!("turn_{}", state.sequence)
    };
    if !state.session_started {
        emit(
            StreamEventBody::SessionStarted(SessionStartedData {
                invocation: None,
                runtime: runtime_identity.cloned(),
                trace: trace_context.cloned(),
            }),
            None,
        )
        .await?;
    }
    if !steering {
        emit(
            StreamEventBody::TurnStarted(TurnStartedData {
                sequence: state.sequence,
                turn_id: turn_id.clone(),
                trace: trace_context.cloned(),
            }),
            Some(messages),
        )
        .await?;
    }
    if let Some(message) = &input.message {
        let kind = framework_message_kind_for_step_input(Some(input));
        let mut received = create_message_received_event(
            (kind == Some(adam_protocol::UserMessageKind::ExecutionBackgroundTask))
                .then_some(adam_protocol::BackgroundTaskInputKind),
            message,
            state.sequence,
            turn_id.clone(),
        );
        let author = adam_context::current_context().and_then(|ctx| {
            let ctx = ctx.lock();
            let auth = ctx.get(&adam_context::keys::AUTH_KEY)?.as_ref()?;
            service_message_author(auth)
        });
        if let StreamEventBody::MessageReceived(data) = &mut received {
            data.author_id = author;
        }
        emit(received, None).await?;
    }
    Ok(HarnessEmissionState {
        assistant_output_started: (steering && state.assistant_output_started == Some(true))
            .then_some(true),
        session_started: true,
        sequence: state.sequence,
        step_index: if steering { state.step_index } else { 0 },
        turn_id,
    })
}

/// Emits `step.started` for one model call.
pub async fn emit_step_started(
    emit: &HarnessEmitFn,
    state: &HarnessEmissionState,
    model_id: &str,
    messages: Option<Vec<ModelMessage>>,
) -> HarnessResult<()> {
    emit(
        StreamEventBody::StepStarted(StepStartedData {
            model_id: model_id.to_string(),
            sequence: state.sequence,
            step_index: state.step_index,
            turn_id: state.turn_id.clone(),
        }),
        messages,
    )
    .await
}

async fn emit_step_and_turn_failed(
    emit: &HarnessEmitFn,
    state: &HarnessEmissionState,
    code: &str,
    details: Option<JsonObject>,
    message: &str,
    failure: Option<&FailureEnvelope>,
) -> HarnessResult<()> {
    emit(
        StreamEventBody::StepFailed(StepFailedData {
            code: code.to_string(),
            details: details.clone(),
            message: message.to_string(),
            sequence: state.sequence,
            step_index: state.step_index,
            turn_id: state.turn_id.clone(),
        }),
        None,
    )
    .await?;
    emit(
        StreamEventBody::TurnFailed(TurnFailedData {
            code: code.to_string(),
            details,
            failure: failure.cloned(),
            message: message.to_string(),
            sequence: state.sequence,
            turn_id: state.turn_id.clone(),
        }),
        None,
    )
    .await
}

/// The terminal failure cascade: `step.failed` → `turn.failed` → `session.failed`.
///
/// This ends the session. A failed model call in a conversation does not use it: that turn
/// parks with [`emit_recoverable_failed_turn`]. `failure` is the typed failure on `turn.failed`.
pub async fn emit_failed_step(
    emit: &HarnessEmitFn,
    state: &HarnessEmissionState,
    code: &str,
    details: Option<JsonObject>,
    message: &str,
    session_id: &str,
    failure: Option<&FailureEnvelope>,
) -> HarnessResult<()> {
    emit_step_and_turn_failed(emit, state, code, details.clone(), message, failure).await?;
    emit(
        StreamEventBody::SessionFailed(SessionFailedData {
            code: code.to_string(),
            details,
            message: message.to_string(),
            session_id: session_id.to_string(),
        }),
        None,
    )
    .await
}

/// The recoverable failure cascade: `step.failed` → `turn.failed` → `session.waiting`.
pub async fn emit_recoverable_failed_turn(
    emit: &HarnessEmitFn,
    state: &HarnessEmissionState,
    code: &str,
    details: Option<JsonObject>,
    message: &str,
    continuation_token: &str,
    failure: Option<&FailureEnvelope>,
) -> HarnessResult<HarnessEmissionState> {
    emit_step_and_turn_failed(emit, state, code, details, message, failure).await?;
    emit(session_waiting_event(continuation_token), None).await?;
    Ok(HarnessEmissionState {
        assistant_output_started: None,
        session_started: state.session_started,
        sequence: state.sequence + 1,
        step_index: 0,
        turn_id: String::new(),
    })
}

/// Updated emission state for the next step in the current turn.
pub fn advance_step(state: &HarnessEmissionState) -> HarnessEmissionState {
    HarnessEmissionState {
        step_index: state.step_index + 1,
        ..state.clone()
    }
}

/// Emits `turn.completed` and either `session.waiting` or `session.completed`.
pub async fn emit_turn_epilogue(
    emit: &HarnessEmitFn,
    state: &HarnessEmissionState,
    mode: RunMode,
    continuation_token: &str,
) -> HarnessResult<HarnessEmissionState> {
    emit_turn_epilogue_internal(emit, state, mode, continuation_token, None).await
}

/// Supplies settled native history to completion lifecycles without changing wire events.
pub(crate) async fn emit_turn_epilogue_with_history(
    emit: &HarnessEmitFn,
    state: &HarnessEmissionState,
    mode: RunMode,
    continuation_token: &str,
    history: &[ModelMessage],
) -> HarnessResult<HarnessEmissionState> {
    emit_turn_epilogue_internal(emit, state, mode, continuation_token, Some(history)).await
}

async fn emit_turn_epilogue_internal(
    emit: &HarnessEmitFn,
    state: &HarnessEmissionState,
    mode: RunMode,
    continuation_token: &str,
    history: Option<&[ModelMessage]>,
) -> HarnessResult<HarnessEmissionState> {
    emit(
        StreamEventBody::TurnCompleted(TurnCompletedData {
            sequence: state.sequence,
            turn_id: state.turn_id.clone(),
        }),
        history.map(<[ModelMessage]>::to_vec),
    )
    .await?;
    if mode == RunMode::Conversation {
        emit(session_waiting_event(continuation_token), None).await?;
    } else {
        emit(StreamEventBody::SessionCompleted, None).await?;
    }
    Ok(HarnessEmissionState {
        assistant_output_started: None,
        session_started: state.session_started,
        sequence: state.sequence + 1,
        step_index: 0,
        turn_id: String::new(),
    })
}

/// Result of consuming one step's stream.
#[derive(Clone, Debug, Default)]
pub struct EmittedStreamContent {
    pub emitted_action_call_ids: HashSet<String>,
    pub handled_inline_tool_result_call_ids: HashSet<String>,
    pub invalid_input_tool_call_ids: HashSet<String>,
    pub inline_authorization_results: Vec<StepToolResult>,
    pub trailing_inline_tool_result_parts: Vec<ToolContentPart>,
}

pub struct StreamActionEmissionOptions {
    /// Native captured call owners, used only for their eventual action result.
    pub result_origins:
        std::collections::BTreeMap<String, crate::pending_input_batches::PendingInputBatchEvent>,
    pub attempt_calls: Option<AttemptCalls>,
    pub excluded_action_tool_names: HashSet<String>,
    pub tools: HarnessToolMap,
}

/// Consumes the model stream and emits real-time text, reasoning and action events in source
/// order. Provider calls that arrive in one stream batch into one request event before their
/// first result. A result without a streamed call resumes a call from an earlier step.
pub async fn emit_stream_content(
    emit_fn: &HarnessEmitFn,
    state: &HarnessEmissionState,
    full_stream: BoxStream<'static, HarnessStreamPart>,
    options: Option<&StreamActionEmissionOptions>,
) -> HarnessResult<EmittedStreamContent> {
    let acknowledged_emit = options
        .and_then(|options| options.attempt_calls.as_ref())
        .map_or_else(
            || emit_fn.clone(),
            |calls| calls.acknowledged_by(emit_fn.clone()),
        );
    let result_origins = options
        .map(|options| options.result_origins.clone())
        .unwrap_or_default();
    // Capture the native handle before OrderedStreamEmitter moves polling to its task.
    let task_executor = crate::background_tools::current_background_tool_executor();
    let acknowledged_emit: HarnessEmitFn = Arc::new(move |mut event, messages| {
        if let StreamEventBody::ActionResult(result) = &mut event
            && let Some(origin) = result_origins.get(result.result.call_id())
        {
            result.sequence = origin.sequence;
            result.step_index = origin.step_index;
            result.turn_id = origin.turn_id.clone();
        }
        // A native task is not admitted publicly until the parent commits its task index.
        // The executor retains this exact source event in the existing durable handoff.
        if let StreamEventBody::ActionResult(result) = &event
            && let Some(executor) = &task_executor
        {
            match executor.defer_task_receipt(result) {
                Ok(true) => return Box::pin(async { Ok(()) }),
                Ok(false) => {}
                Err(error) => return Box::pin(async move { Err(error) }),
            }
        }
        acknowledged_emit(event, messages)
    });
    // Capture this actual per-step sink once. The queued event carries its descriptor;
    // the pump never rediscovers ownership through ambient context or public bytes.
    let native =
        current_session_delivery_sink().filter(|sink| sink.provider_call_owner().is_some());
    let provider_emit: Option<ProviderCallEmitFn> = native.clone().map(|sink| {
        let calls = options.and_then(|options| options.attempt_calls.clone());
        Arc::new(
            move |descriptors: Vec<ProviderCallDescriptor>,
                  event: StreamEventBody,
                  messages: Option<Vec<ModelMessage>>| {
                let sink = sink.clone();
                let calls = calls.clone();
                Box::pin(async move {
                    sink.emit_provider_call(descriptors, event.clone(), messages)
                        .await?;
                    if let Some(calls) = calls {
                        calls.acknowledged_provider(&event);
                    }
                    Ok(())
                }) as futures::future::BoxFuture<'static, HarnessResult<()>>
            },
        ) as ProviderCallEmitFn
    });
    let emitter = OrderedStreamEmitter::with_provider_dispatch(acknowledged_emit, provider_emit);
    let ordered_emit = emitter.emit_fn();
    let mut provider_batch = ProviderStreamActionBatch::with_native_publication(
        ordered_emit.clone(),
        state,
        emitter.clone(),
        native,
        options.and_then(|options| options.attempt_calls.clone()),
    );
    let failure = emitter.failure_signal.clone();
    let failure_for_stream = failure.clone();
    let failure_source = emitter.clone();
    let interrupted = interrupt_stream_on_failure(
        full_stream.map(Ok::<HarnessStreamPart, HarnessError>),
        failure_for_stream,
        move || {
            failure_source
                .failure()
                .unwrap_or_else(|| HarnessError::message("The ordered stream emitter failed."))
        },
    );
    let result = consume_stream_content(
        &ordered_emit,
        state,
        Box::pin(interrupted),
        &mut provider_batch,
        options,
    )
    .await;
    provider_batch.cancel();
    let drained = emitter.close_and_drain().await;
    match (result, drained) {
        // The pump owns the physical failure. Its native cause takes precedence over
        // the interruption placeholder generated while stopping stream consumption.
        (_, Err(error))
            if crate::session_stream_write_error::find_session_stream_write_error(&error)
                .is_some() =>
        {
            Err(error)
        }
        (Ok(content), Ok(())) => Ok(content),
        (Err(error), _) => Err(error),
        (Ok(_), Err(error)) => Err(error),
    }
}

fn message_reason_before_tool(name: &str, tools: &HarnessToolMap) -> AssistantStepFinishReason {
    let native_wait = tools.get(name).is_some_and(|tool| {
        matches!(
            tool.handling(),
            Some(crate::execute_tool::PreparedToolHandling::Dispatch {
                target: crate::execute_tool::PreparedDispatchTarget::TaskWait
            })
        )
    });
    let root_reply = adam_context::current_context().is_some_and(|context| {
        let guard = context.lock();
        !guard.has(&adam_context::keys::PARENT_SESSION_KEY)
            && !guard.has(&adam_context::keys::SESSION_CALLBACK_KEY)
            && !guard.has(&adam_context::keys::SCHEDULE_ID_KEY)
    });
    if native_wait && root_reply {
        AssistantStepFinishReason::Stop
    } else {
        AssistantStepFinishReason::ToolCalls
    }
}

async fn consume_stream_content(
    emit: &HarnessEmitFn,
    state: &HarnessEmissionState,
    mut full_stream: BoxStream<'static, HarnessResult<HarnessStreamPart>>,
    provider_batch: &mut ProviderStreamActionBatch,
    options: Option<&StreamActionEmissionOptions>,
) -> HarnessResult<EmittedStreamContent> {
    let mut current_reasoning = String::new();
    let mut current_message = String::new();
    let mut finish_reason = AssistantStepFinishReason::Stop;
    let mut stream_error: Option<HarnessError> = None;
    let mut tool_call_ids_seen: HashSet<String> = HashSet::new();
    // This pairs actual current-response SDK parts only; it never owns an earlier provider call.
    let mut current_stream_calls: std::collections::HashMap<String, (String, Option<String>)> =
        std::collections::HashMap::new();
    let mut emitted_action_call_ids: HashSet<String> = HashSet::new();
    let mut emitted_action_result_call_ids: HashSet<String> = HashSet::new();
    let mut provider_tool_call_ids_seen: HashSet<String> = HashSet::new();
    let mut handled_inline: HashSet<String> = HashSet::new();
    let mut invalid_input: HashSet<String> = HashSet::new();
    let mut inline_authorization_results: Vec<StepToolResult> = Vec::new();
    let mut trailing_parts: Vec<ToolContentPart> = Vec::new();
    let mut action_inputs: std::collections::HashMap<String, JsonObject> =
        std::collections::HashMap::new();
    let mut streaming_inputs: std::collections::HashMap<String, String> =
        std::collections::HashMap::new();
    let mut nested_sequences: std::collections::HashMap<String, usize> =
        std::collections::HashMap::new();
    let empty_tools = HarnessToolMap::new();
    let tools = options.map(|o| &o.tools).unwrap_or(&empty_tools);

    macro_rules! flush_message {
        () => {
            flush_message!(AssistantStepFinishReason::ToolCalls);
        };
        ($reason:expr) => {
            if !current_message.is_empty() {
                emit(
                    StreamEventBody::MessageCompleted(MessageCompletedData {
                        finish_reason: $reason,
                        message: Some(current_message.clone()),
                        sequence: state.sequence,
                        step_index: state.step_index,
                        turn_id: state.turn_id.clone(),
                    }),
                    None,
                )
                .await?;
                current_message.clear();
            }
        };
    }
    macro_rules! flush_message_if_text {
        () => {
            if !current_message.trim().is_empty() {
                flush_message!();
            }
        };
    }

    fn matches_current_stream_call(
        calls: &std::collections::HashMap<String, (String, Option<String>)>,
        call_id: &str,
        tool_name: &str,
    ) -> HarnessResult<bool> {
        let Some((original_tool, parent)) = calls.get(call_id) else {
            return Ok(false);
        };
        if original_tool != tool_name || parent.is_some() {
            return Err(HarnessError::message(
                "Streamed result differs from its current response call.",
            ));
        }
        Ok(true)
    }

    async fn emit_action_result(
        emit: &HarnessEmitFn,
        state: &HarnessEmissionState,
        tools: &HarnessToolMap,
        emitted: &mut HashSet<String>,
        action_inputs: &std::collections::HashMap<String, JsonObject>,
        result: ToolResultActionResult,
    ) -> HarnessResult<()> {
        if !emitted.insert(result.call_id.clone()) {
            return Ok(());
        }
        let presentation = if result.is_error == Some(true) {
            None
        } else {
            project_result_presentation(
                tools.get(&result.tool_name),
                &result.call_id,
                action_inputs.get(&result.call_id),
                &result.output,
            )
        };
        emit(
            create_action_result_event(
                presentation,
                false,
                adam_protocol::RuntimeActionResult::ToolResult(result),
                state.sequence,
                state.step_index,
                state.turn_id.clone(),
            ),
            None,
        )
        .await
    }

    async fn emit_action_request(
        emit: &HarnessEmitFn,
        state: &HarnessEmissionState,
        emitted: &mut HashSet<String>,
        action_inputs: &mut std::collections::HashMap<String, JsonObject>,
        current_message: &mut String,
        projection: RuntimeActionRequestProjection,
        message_reason: AssistantStepFinishReason,
    ) -> HarnessResult<()> {
        let call_id = projection.action.call_id().to_string();
        if emitted.contains(&call_id) {
            return Ok(());
        }
        if !current_message.trim().is_empty() {
            emit(
                StreamEventBody::MessageCompleted(MessageCompletedData {
                    finish_reason: message_reason,
                    message: Some(current_message.clone()),
                    sequence: state.sequence,
                    step_index: state.step_index,
                    turn_id: state.turn_id.clone(),
                }),
                None,
            )
            .await?;
            current_message.clear();
        }
        emitted.insert(call_id.clone());
        action_inputs.insert(call_id, projection.action.input().clone());
        emit(
            StreamEventBody::ActionsRequested(ActionsRequestedData {
                actions: vec![projection.action.clone()],
                presentation: collect_action_presentation(std::slice::from_ref(&projection)),
                sequence: state.sequence,
                step_index: state.step_index,
                turn_id: state.turn_id.clone(),
            }),
            None,
        )
        .await
    }

    while let Some(part) = full_stream.next().await {
        let part = part?;
        if stream_error.is_some() {
            // The model stream may fail before a started tool finishes credential cleanup.
            // Its trusted boundary still controls admission; ordinary later output is discarded.
            if let HarnessStreamPart::Error(error) = part
                && error.is_boundary_hook()
            {
                stream_error = Some(error);
            }
            continue;
        }
        match part {
            // Custom provider content has no product UI event or execution authority.
            HarnessStreamPart::Custom { .. } => {}
            HarnessStreamPart::ReasoningDelta { text } => {
                provider_batch.flush().await?;
                current_reasoning.push_str(&text);
                emit(
                    StreamEventBody::ReasoningAppended(ReasoningAppendedData {
                        reasoning_delta: text,
                        sequence: state.sequence,
                        step_index: state.step_index,
                        turn_id: state.turn_id.clone(),
                    }),
                    None,
                )
                .await?;
            }
            HarnessStreamPart::TextDelta { text } => {
                provider_batch.flush().await?;
                if !current_reasoning.trim().is_empty() {
                    emit(
                        StreamEventBody::ReasoningCompleted(ReasoningCompletedData {
                            reasoning: std::mem::take(&mut current_reasoning),
                            sequence: state.sequence,
                            step_index: state.step_index,
                            turn_id: state.turn_id.clone(),
                        }),
                        None,
                    )
                    .await?;
                }
                current_message.push_str(&text);
                emit(
                    StreamEventBody::MessageAppended(MessageAppendedData {
                        message_delta: text,
                        sequence: state.sequence,
                        step_index: state.step_index,
                        turn_id: state.turn_id.clone(),
                    }),
                    None,
                )
                .await?;
            }
            HarnessStreamPart::ToolInputStart {
                id,
                tool_name,
                provider_executed,
            } => {
                let excluded =
                    options.is_none_or(|o| o.excluded_action_tool_names.contains(&tool_name));
                if provider_executed || excluded {
                    streaming_inputs.remove(&id);
                    continue;
                }
                provider_batch.flush().await?;
                if !current_message.trim().is_empty() {
                    flush_message!(message_reason_before_tool(&tool_name, tools));
                }
                streaming_inputs.insert(id, tool_name);
            }
            HarnessStreamPart::ToolInputDelta { id, delta } => {
                let Some(tool_name) = streaming_inputs.get(&id).cloned() else {
                    continue;
                };
                provider_batch.flush().await?;
                emit(
                    StreamEventBody::ActionInputAppended(ActionInputAppendedData {
                        call_id: id,
                        input_text_delta: delta,
                        sequence: state.sequence,
                        step_index: state.step_index,
                        tool_name,
                        turn_id: state.turn_id.clone(),
                    }),
                    None,
                )
                .await?;
            }
            HarnessStreamPart::ToolInputEnd { id } => {
                streaming_inputs.remove(&id);
            }
            HarnessStreamPart::ToolCall(tool_call) => {
                streaming_inputs.remove(&tool_call.tool_call_id);
                tool_call_ids_seen.insert(tool_call.tool_call_id.clone());
                if tool_call.provider_executed {
                    collect_provider_tool_call(
                        emit,
                        state,
                        tools,
                        &tool_call.tool_call_id,
                        &tool_call.tool_name,
                        Some(&tool_call.input),
                        &mut provider_tool_call_ids_seen,
                        &mut emitted_action_call_ids,
                        &mut emitted_action_result_call_ids,
                        &mut invalid_input,
                        &mut handled_inline,
                        &mut trailing_parts,
                        &mut action_inputs,
                        &mut current_message,
                        provider_batch,
                    )
                    .await?;
                } else {
                    provider_batch.flush().await?;
                    if is_invalid_tool_call(&tool_call) {
                        invalid_input.insert(tool_call.tool_call_id.clone());
                        continue;
                    }
                    let Some(opts) = options else { continue };
                    if opts
                        .excluded_action_tool_names
                        .contains(&tool_call.tool_name)
                    {
                        continue;
                    }
                    match create_presented_runtime_action_request_from_tool_call(&tool_call, tools)
                    {
                        Ok(projection) => {
                            let first = !emitted_action_call_ids.contains(&tool_call.tool_call_id);
                            let original = (
                                tool_call.tool_name.clone(),
                                projection.action.parent_call_id().map(str::to_owned),
                            );
                            emit_action_request(
                                emit,
                                state,
                                &mut emitted_action_call_ids,
                                &mut action_inputs,
                                &mut current_message,
                                projection,
                                message_reason_before_tool(&tool_call.tool_name, tools),
                            )
                            .await?;
                            if first {
                                current_stream_calls
                                    .insert(tool_call.tool_call_id.clone(), original);
                            }
                        }
                        Err(error @ HarnessError::Type(_)) => {
                            let tool_error =
                                create_invalid_tool_call_input_error(&error, &tool_call);
                            invalid_input.insert(tool_call.tool_call_id.clone());
                            flush_message_if_text!();
                            emit_action_result(
                                emit,
                                state,
                                tools,
                                &mut emitted_action_result_call_ids,
                                &action_inputs,
                                create_runtime_tool_result_from_tool_error(&tool_error),
                            )
                            .await?;
                            handled_inline.insert(tool_call.tool_call_id.clone());
                            trailing_parts
                                .push(create_tool_result_message_part_from_tool_error(&tool_error));
                        }
                        Err(error) => return Err(error),
                    }
                }
            }
            HarnessStreamPart::NestedToolAction {
                parent_call_id,
                action,
            } => {
                let sequence = nested_sequences.entry(parent_call_id.clone()).or_default();
                *sequence += 1;
                let call_id = format!("{parent_call_id}:{sequence}");
                // Child observations never reserve an actual model call's identity or input.
                provider_batch.flush().await?;
                flush_message_if_text!();
                let projection = RuntimeActionRequestProjection {
                    action: adam_protocol::RuntimeActionRequest::ToolCall {
                        call_id: call_id.clone(),
                        parent_call_id: Some(parent_call_id.clone()),
                        input: action.input,
                        tool_name: action.tool_name.clone(),
                    },
                    presentation_label: Some(action.tool_name.clone()),
                };
                emit(
                    StreamEventBody::ActionsRequested(ActionsRequestedData {
                        actions: vec![projection.action.clone()],
                        presentation: collect_action_presentation(std::slice::from_ref(
                            &projection,
                        )),
                        sequence: state.sequence,
                        step_index: state.step_index,
                        turn_id: state.turn_id.clone(),
                    }),
                    None,
                )
                .await?;
                emit(
                    create_action_result_event(
                        None,
                        false,
                        adam_protocol::RuntimeActionResult::ToolResult(ToolResultActionResult {
                            call_id,
                            parent_call_id: Some(parent_call_id),
                            is_error: action.is_error.then_some(true),
                            kind: Default::default(),
                            output: action.output,
                            tool_name: action.tool_name,
                        }),
                        state.sequence,
                        state.step_index,
                        state.turn_id.clone(),
                    ),
                    None,
                )
                .await?;
            }
            HarnessStreamPart::ToolResult(tool_result) => {
                if tool_result.preliminary {
                    if !tool_result.provider_executed {
                        let result = create_runtime_tool_result_from_step_result(&tool_result);
                        let presentation = project_delta_presentation(
                            tools.get(&result.tool_name),
                            &result.call_id,
                            action_inputs.get(&result.call_id),
                            &result.output,
                        );
                        emit(
                            StreamEventBody::ActionPartial(ActionPartialData {
                                presentation,
                                result,
                                sequence: state.sequence,
                                step_index: state.step_index,
                                turn_id: state.turn_id.clone(),
                            }),
                            None,
                        )
                        .await?;
                    }
                    continue;
                }
                if tool_result.provider_executed
                    && !matches_current_stream_call(
                        &current_stream_calls,
                        &tool_result.tool_call_id,
                        &tool_result.tool_name,
                    )?
                {
                    settle_provider_tool_result(
                        emit,
                        state,
                        tools,
                        create_runtime_tool_result_from_step_result(&tool_result),
                        Some(&tool_result.input),
                        &mut provider_tool_call_ids_seen,
                        &mut emitted_action_call_ids,
                        &mut emitted_action_result_call_ids,
                        &mut invalid_input,
                        &mut handled_inline,
                        &mut trailing_parts,
                        &mut action_inputs,
                        &mut current_message,
                        provider_batch,
                    )
                    .await?;
                    continue;
                }
                if tool_call_ids_seen.contains(&tool_result.tool_call_id) {
                    if is_inline_authorization_tool_result(&tool_result) {
                        continue;
                    }
                    if emitted_action_call_ids.contains(&tool_result.tool_call_id) {
                        emit_action_result(
                            emit,
                            state,
                            tools,
                            &mut emitted_action_result_call_ids,
                            &action_inputs,
                            create_runtime_tool_result_from_step_result(&tool_result),
                        )
                        .await?;
                        handled_inline.insert(tool_result.tool_call_id.clone());
                    }
                    continue;
                }
                // An approved tool can resume with its result but no matching call in this step.
                provider_batch.flush().await?;
                flush_message!();
                if is_inline_authorization_tool_result(&tool_result) {
                    handled_inline.insert(tool_result.tool_call_id.clone());
                    inline_authorization_results.push(tool_result);
                    continue;
                }
                emit_action_result(
                    emit,
                    state,
                    tools,
                    &mut emitted_action_result_call_ids,
                    &action_inputs,
                    create_runtime_tool_result_from_step_result(&tool_result),
                )
                .await?;
                handled_inline.insert(tool_result.tool_call_id.clone());
            }
            HarnessStreamPart::ToolError(tool_error) => {
                if tool_error.provider_executed
                    && !matches_current_stream_call(
                        &current_stream_calls,
                        &tool_error.tool_call_id,
                        &tool_error.tool_name,
                    )?
                {
                    settle_provider_tool_result(
                        emit,
                        state,
                        tools,
                        create_runtime_tool_result_from_tool_error(&tool_error),
                        Some(&tool_error.input),
                        &mut provider_tool_call_ids_seen,
                        &mut emitted_action_call_ids,
                        &mut emitted_action_result_call_ids,
                        &mut invalid_input,
                        &mut handled_inline,
                        &mut trailing_parts,
                        &mut action_inputs,
                        &mut current_message,
                        provider_batch,
                    )
                    .await?;
                } else if emitted_action_call_ids.contains(&tool_error.tool_call_id) {
                    emit_action_result(
                        emit,
                        state,
                        tools,
                        &mut emitted_action_result_call_ids,
                        &action_inputs,
                        create_runtime_tool_result_from_tool_error(&tool_error),
                    )
                    .await?;
                    handled_inline.insert(tool_error.tool_call_id.clone());
                    trailing_parts
                        .push(create_tool_result_message_part_from_tool_error(&tool_error));
                } else if !tool_call_ids_seen.contains(&tool_error.tool_call_id) {
                    // A call approved in an earlier step has no new request in this stream.
                    emit_action_result(
                        emit,
                        state,
                        tools,
                        &mut emitted_action_result_call_ids,
                        &action_inputs,
                        create_runtime_tool_result_from_tool_error(&tool_error),
                    )
                    .await?;
                    handled_inline.insert(tool_error.tool_call_id.clone());
                }
            }
            HarnessStreamPart::FinishStep {
                finish_reason: reason,
            } => {
                finish_reason = normalize_assistant_step_finish_reason(reason);
                provider_batch.flush().await?;
            }
            HarnessStreamPart::Error(error) => {
                stream_error = Some(error);
            }
            HarnessStreamPart::Abort { reason } => {
                return Err(HarnessError::Shape(crate::error::ErrorShape {
                    name: Some("AbortError".into()),
                    message: reason.unwrap_or_else(|| "The model stream was aborted.".into()),
                    ..Default::default()
                }));
            }
        }
    }

    provider_batch.flush().await?;
    if let Some(error) = stream_error {
        return Err(error);
    }
    if !current_reasoning.trim().is_empty() {
        emit(
            StreamEventBody::ReasoningCompleted(ReasoningCompletedData {
                reasoning: current_reasoning,
                sequence: state.sequence,
                step_index: state.step_index,
                turn_id: state.turn_id.clone(),
            }),
            None,
        )
        .await?;
    }
    // Channel adapters deliver terminal completions, so the reserved marker becomes a null
    // completion without delaying normal streaming deltas.
    if finish_reason != AssistantStepFinishReason::ContentFilter
        && finish_reason != AssistantStepFinishReason::ToolCalls
        && adam_tasks::has_empty_delivery_sentinel(Some(&current_message))
    {
        emit(
            StreamEventBody::MessageCompleted(MessageCompletedData {
                finish_reason,
                message: None,
                sequence: state.sequence,
                step_index: state.step_index,
                turn_id: state.turn_id.clone(),
            }),
            None,
        )
        .await?;
    } else if finish_reason != AssistantStepFinishReason::ContentFilter
        && !current_message.trim().is_empty()
    {
        emit(
            StreamEventBody::MessageCompleted(MessageCompletedData {
                finish_reason,
                message: Some(current_message),
                sequence: state.sequence,
                step_index: state.step_index,
                turn_id: state.turn_id.clone(),
            }),
            None,
        )
        .await?;
    }
    Ok(EmittedStreamContent {
        emitted_action_call_ids,
        handled_inline_tool_result_call_ids: handled_inline,
        invalid_input_tool_call_ids: invalid_input,
        inline_authorization_results,
        trailing_inline_tool_result_parts: trailing_parts,
    })
}

#[allow(clippy::too_many_arguments)]
async fn collect_provider_tool_call(
    emit: &HarnessEmitFn,
    state: &HarnessEmissionState,
    tools: &HarnessToolMap,
    tool_call_id: &str,
    tool_name: &str,
    input: Option<&adam_protocol::JsonValue>,
    provider_seen: &mut HashSet<String>,
    emitted_action_call_ids: &mut HashSet<String>,
    emitted_action_result_call_ids: &mut HashSet<String>,
    invalid_input: &mut HashSet<String>,
    handled_inline: &mut HashSet<String>,
    trailing_parts: &mut Vec<ToolContentPart>,
    action_inputs: &mut std::collections::HashMap<String, JsonObject>,
    current_message: &mut String,
    provider_batch: &mut ProviderStreamActionBatch,
) -> HarnessResult<()> {
    if !provider_seen.insert(tool_call_id.to_string()) {
        return Ok(());
    }
    if !emitted_action_call_ids.insert(tool_call_id.to_string()) {
        return Ok(());
    }
    if !current_message.trim().is_empty() {
        emit(
            StreamEventBody::MessageCompleted(MessageCompletedData {
                finish_reason: AssistantStepFinishReason::ToolCalls,
                message: Some(current_message.clone()),
                sequence: state.sequence,
                step_index: state.step_index,
                turn_id: state.turn_id.clone(),
            }),
            None,
        )
        .await?;
        current_message.clear();
    }
    match resolve_provider_tool_call_request(tool_call_id, tool_name, input, tools) {
        Err(tool_error) => {
            invalid_input.insert(tool_call_id.to_string());
            let result = create_runtime_tool_result_from_tool_error(&tool_error);
            if emitted_action_result_call_ids.insert(result.call_id.clone()) {
                emit(
                    create_action_result_event(
                        None,
                        false,
                        adam_protocol::RuntimeActionResult::ToolResult(result),
                        state.sequence,
                        state.step_index,
                        state.turn_id.clone(),
                    ),
                    None,
                )
                .await?;
            }
            handled_inline.insert(tool_call_id.to_string());
            trailing_parts.push(create_tool_result_message_part_from_tool_error(&tool_error));
        }
        Ok(request) => {
            action_inputs.insert(tool_call_id.to_string(), request.action.input().clone());
            provider_batch.observe(request)?;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn settle_provider_tool_result<'a>(
    emit: &'a HarnessEmitFn,
    state: &'a HarnessEmissionState,
    tools: &'a HarnessToolMap,
    mut result: ToolResultActionResult,
    input: Option<&'a adam_protocol::JsonValue>,
    provider_seen: &'a mut HashSet<String>,
    emitted_calls: &'a mut HashSet<String>,
    emitted_results: &'a mut HashSet<String>,
    invalid_input: &'a mut HashSet<String>,
    handled_inline: &'a mut HashSet<String>,
    trailing_parts: &'a mut Vec<ToolContentPart>,
    action_inputs: &'a mut std::collections::HashMap<String, JsonObject>,
    current_message: &'a mut String,
    batch: &'a mut ProviderStreamActionBatch,
) -> futures::future::BoxFuture<'a, HarnessResult<()>> {
    Box::pin(async move {
        if emitted_results.contains(&result.call_id) {
            return Ok(());
        }
        let mut descriptor = batch.descriptor(&result.call_id).cloned();
        if !provider_seen.contains(&result.call_id) {
            let native = batch.native_sink().ok_or_else(|| {
                HarnessError::message(
                    "Native provider-call publication is unavailable for a late provider result.",
                )
            })?;
            match native
                .lookup_provider_call(
                    &result.call_id,
                    result.parent_call_id.as_deref(),
                    &result.tool_name,
                )
                .await?
            {
                ProviderCallLookup::Pending(owner) => descriptor = Some(owner),
                ProviderCallLookup::Settled(_) => {
                    emitted_results.insert(result.call_id.clone());
                    return Ok(());
                }
                ProviderCallLookup::Absent => {}
                ProviderCallLookup::Unavailable => {
                    return Err(HarnessError::message(
                        "Native provider-call publication is unavailable for a late provider result.",
                    ));
                }
            }
        }
        if descriptor.is_none() {
            collect_provider_tool_call(
                emit,
                state,
                tools,
                &result.call_id,
                &result.tool_name,
                input,
                provider_seen,
                emitted_calls,
                emitted_results,
                invalid_input,
                handled_inline,
                trailing_parts,
                action_inputs,
                current_message,
                batch,
            )
            .await?;
            descriptor = batch.descriptor(&result.call_id).cloned();
        }
        batch.flush().await?;
        if !emitted_results.insert(result.call_id.clone()) {
            return Ok(());
        }
        let (sequence, step_index, turn_id) = match &descriptor {
            Some(owner) => {
                let source = owner.source();
                result.parent_call_id = source.request.parent_call_id().map(str::to_owned);
                action_inputs.insert(result.call_id.clone(), source.request.input().clone());
                (source.sequence, source.step_index, source.turn_id.clone())
            }
            None => (state.sequence, state.step_index, state.turn_id.clone()),
        };
        let presentation = if result.is_error == Some(true) {
            None
        } else {
            project_result_presentation(
                tools.get(&result.tool_name),
                &result.call_id,
                action_inputs.get(&result.call_id),
                &result.output,
            )
        };
        let event = create_action_result_event(
            presentation,
            false,
            adam_protocol::RuntimeActionResult::ToolResult(result),
            sequence,
            step_index,
            turn_id,
        );
        match descriptor {
            Some(owner) => batch.emit_result(owner, event).await,
            None => emit(event, None).await,
        }
    })
}

/// A tool call seen on the stream, for consumers that only track identity.
pub fn tool_call_identity(tool_call: &StepToolCall) -> (&str, &str) {
    (&tool_call.tool_call_id, &tool_call.tool_name)
}

/// Shared type alias for emitters held across awaits.
pub type SharedEmit = Arc<HarnessEmitFn>;

#[cfg(test)]
mod tests {
    //! Port of `harness/emission.test.ts`.

    use super::*;
    use crate::execute_tool::{HarnessToolDefinition, ToolExecutionMode};
    use crate::messages::mark_framework_step_input;
    use crate::step_hooks::{StepToolCall, StepToolError, StepToolResult};
    use crate::turn_client_context::{
        TurnClientContextState, get_turn_client_context_state, set_turn_client_context_state,
    };
    use crate::types::HarnessSession;
    use adam_definitions::tool::ToolLabel;
    use adam_protocol::{ActionResultStatus, JsonValue, UserContent, UserMessageKind};
    use parking_lot::Mutex as PlMutex;
    use serde_json::json;
    use std::sync::Arc as StdArc;

    const EMISSION_STATE: fn() -> HarnessEmissionState = || HarnessEmissionState {
        assistant_output_started: None,
        sequence: 0,
        session_started: true,
        step_index: 0,
        turn_id: "turn_0".into(),
    };

    fn session(state: Option<JsonObject>) -> HarnessSession {
        HarnessSession {
            continuation_token: "http:test".into(),
            session_id: "sess-test".into(),
            state,
            ..HarnessSession::default()
        }
    }

    fn object(value: serde_json::Value) -> JsonObject {
        match value {
            serde_json::Value::Object(map) => map.into_iter().collect(),
            other => panic!("expected an object, got {other}"),
        }
    }

    /// Recording emit function; returns the events it saw, in order.
    #[derive(Default)]
    struct EmitLog {
        events: PlMutex<Vec<StreamEventBody>>,
    }

    impl EmitLog {
        fn new() -> StdArc<Self> {
            StdArc::new(Self::default())
        }
        fn emit_fn(self: &StdArc<Self>) -> HarnessEmitFn {
            let log = StdArc::clone(self);
            Arc::new(move |event, _messages| {
                let log = StdArc::clone(&log);
                Box::pin(async move {
                    log.events.lock().push(event);
                    Ok(())
                })
            })
        }
        fn events(&self) -> Vec<StreamEventBody> {
            self.events.lock().clone()
        }
        fn types(&self) -> Vec<&'static str> {
            self.events
                .lock()
                .iter()
                .map(|event| event.event_type())
                .collect()
        }
    }

    fn stream_of(parts: Vec<HarnessStreamPart>) -> BoxStream<'static, HarnessStreamPart> {
        Box::pin(futures::stream::iter(parts))
    }

    fn text_delta(text: &str) -> HarnessStreamPart {
        HarnessStreamPart::TextDelta { text: text.into() }
    }

    fn finish(reason: adam_model::FinishReason) -> HarnessStreamPart {
        HarnessStreamPart::FinishStep {
            finish_reason: reason,
        }
    }

    fn tool_call(call_id: &str, tool_name: &str, input: JsonValue) -> HarnessStreamPart {
        HarnessStreamPart::ToolCall(StepToolCall {
            tool_call_id: call_id.into(),
            tool_name: tool_name.into(),
            input,
            raw_input: None,
            provider_executed: false,
            invalid: None,
            dynamic: false,
            provider_metadata: None,
        })
    }

    fn provider_tool_call(call_id: &str, tool_name: &str, input: JsonValue) -> HarnessStreamPart {
        match tool_call(call_id, tool_name, input) {
            HarnessStreamPart::ToolCall(mut call) => {
                call.provider_executed = true;
                HarnessStreamPart::ToolCall(call)
            }
            other => other,
        }
    }

    fn tool_result(
        call_id: &str,
        tool_name: &str,
        input: JsonValue,
        output: JsonValue,
        provider_executed: bool,
        preliminary: bool,
    ) -> HarnessStreamPart {
        HarnessStreamPart::ToolResult(StepToolResult {
            tool_call_id: call_id.into(),
            tool_name: tool_name.into(),
            input,
            output,
            provider_executed,
            preliminary,
        })
    }

    fn object_schema() -> JsonObject {
        object(json!({ "type": "object" }))
    }

    fn tools_with(definitions: Vec<HarnessToolDefinition>) -> HarnessToolMap {
        definitions
            .into_iter()
            .map(|definition| (definition.name.clone(), definition))
            .collect()
    }

    fn options(tools: HarnessToolMap) -> StreamActionEmissionOptions {
        StreamActionEmissionOptions {
            result_origins: Default::default(),
            attempt_calls: None,
            excluded_action_tool_names: HashSet::new(),
            tools,
        }
    }

    // --- getHarnessEmissionState -------------------------------------------------------------

    #[test]
    fn returns_defaults_when_no_state_exists() {
        assert_eq!(
            get_harness_emission_state(session(None).state.as_ref()),
            HarnessEmissionState {
                assistant_output_started: None,
                session_started: false,
                sequence: 0,
                step_index: 0,
                turn_id: String::new(),
            }
        );
    }

    #[test]
    fn returns_defaults_when_state_key_is_missing() {
        let session = session(Some(object(json!({ "other": "value" }))));
        assert_eq!(
            get_harness_emission_state(session.state.as_ref()),
            HarnessEmissionState {
                assistant_output_started: None,
                session_started: false,
                sequence: 0,
                step_index: 0,
                turn_id: String::new(),
            }
        );
    }

    #[test]
    fn reads_persisted_emission_state() {
        let session = session(Some(object(json!({
            "eve.harness.emission": {
                "sessionStarted": true,
                "sequence": 3,
                "stepIndex": 1,
                "turnId": "turn_3",
            }
        }))));
        assert_eq!(
            get_harness_emission_state(session.state.as_ref()),
            HarnessEmissionState {
                assistant_output_started: None,
                session_started: true,
                sequence: 3,
                step_index: 1,
                turn_id: "turn_3".into(),
            }
        );
    }

    // --- setHarnessEmissionState -------------------------------------------------------------

    #[test]
    fn writes_emission_state_to_the_session() {
        let state = HarnessEmissionState {
            assistant_output_started: None,
            session_started: true,
            sequence: 2,
            step_index: 0,
            turn_id: "turn_2".into(),
        };
        let updated = set_harness_emission_state(&session(None), &state);
        assert_eq!(get_harness_emission_state(updated.state.as_ref()), state);
    }

    #[test]
    fn preserves_existing_session_state_keys() {
        let session = session(Some(object(json!({ "other.key": "preserved" }))));
        let state = HarnessEmissionState {
            assistant_output_started: None,
            session_started: true,
            sequence: 1,
            step_index: 0,
            turn_id: "turn_1".into(),
        };
        let updated = set_harness_emission_state(&session, &state);
        assert_eq!(
            updated.state_value("other.key"),
            Some(&JsonValue::String("preserved".into()))
        );
        assert_eq!(get_harness_emission_state(updated.state.as_ref()), state);
    }

    #[test]
    fn round_trips_through_get_after_set() {
        let state = HarnessEmissionState {
            assistant_output_started: None,
            session_started: true,
            sequence: 5,
            step_index: 2,
            turn_id: "turn_5".into(),
        };
        let session = set_harness_emission_state(&session(None), &state);
        assert_eq!(get_harness_emission_state(session.state.as_ref()), state);
    }

    #[test]
    fn clears_client_context_when_the_emission_state_moves_between_turns() {
        let turn_id = "turn_5";
        let session = set_turn_client_context_state(
            &session(None),
            &TurnClientContextState {
                insertion_index: 0,
                messages: vec!["current page".into()],
                turn_id: turn_id.into(),
            },
        );
        let updated = set_harness_emission_state(
            &session,
            &HarnessEmissionState {
                assistant_output_started: None,
                sequence: 6,
                session_started: true,
                step_index: 0,
                turn_id: String::new(),
            },
        );
        assert!(get_turn_client_context_state(updated.state.as_ref(), turn_id).is_none());
    }

    // --- emitTurnPreamble --------------------------------------------------------------------

    #[tokio::test]
    async fn marks_framework_authored_task_input_as_non_participant_stream_activity() {
        let log = EmitLog::new();
        let input = mark_framework_step_input(
            StepInput {
                message: Some(UserContent::Text("Framework-authored task state".into())),
                ..StepInput::default()
            },
            UserMessageKind::ExecutionBackgroundTask,
        );

        emit_turn_preamble(
            &log.emit_fn(),
            &input,
            &HarnessEmissionState {
                assistant_output_started: None,
                sequence: 1,
                session_started: true,
                step_index: 0,
                turn_id: String::new(),
            },
            Vec::new(),
            None,
            None,
        )
        .await
        .unwrap();

        assert_eq!(log.types(), vec!["turn.started", "message.received"]);
        let StreamEventBody::MessageReceived(received) = &log.events()[1] else {
            panic!("expected message.received");
        };
        assert_eq!(received.kind, Some(adam_protocol::BackgroundTaskInputKind));
    }

    #[tokio::test]
    async fn keeps_participant_messages_visible() {
        let log = EmitLog::new();
        emit_turn_preamble(
            &log.emit_fn(),
            &StepInput {
                message: Some(UserContent::Text("Start background work".into())),
                ..StepInput::default()
            },
            &HarnessEmissionState {
                assistant_output_started: None,
                sequence: 0,
                session_started: true,
                step_index: 0,
                turn_id: String::new(),
            },
            Vec::new(),
            None,
            None,
        )
        .await
        .unwrap();

        assert_eq!(log.types(), vec!["turn.started", "message.received"]);
        let StreamEventBody::MessageReceived(received) = &log.events()[1] else {
            panic!("expected message.received");
        };
        assert_eq!(received.kind, None);
    }

    #[tokio::test]
    async fn attaches_one_trace_context_to_the_session_and_turn_start_events() {
        let log = EmitLog::new();
        let trace = RuntimeTraceContext {
            is_remote: None,
            span_id: "0123456789abcdef".into(),
            trace_flags: 1,
            trace_id: "0123456789abcdef0123456789abcdef".into(),
        };

        emit_turn_preamble(
            &log.emit_fn(),
            &StepInput {
                message: Some(UserContent::Text("hello".into())),
                ..StepInput::default()
            },
            &HarnessEmissionState {
                assistant_output_started: None,
                sequence: 0,
                session_started: false,
                step_index: 0,
                turn_id: String::new(),
            },
            Vec::new(),
            None,
            Some(&trace),
        )
        .await
        .unwrap();

        let events = log.events();
        assert_eq!(
            events[0],
            StreamEventBody::SessionStarted(SessionStartedData {
                invocation: None,
                runtime: None,
                trace: Some(trace.clone()),
            })
        );
        assert_eq!(
            events[1],
            StreamEventBody::TurnStarted(TurnStartedData {
                sequence: 0,
                turn_id: "turn_0".into(),
                trace: Some(trace),
            })
        );
    }

    // --- emitStreamContent: empty delivery ---------------------------------------------------

    #[tokio::test]
    async fn reduces_368_saturated_deltas_to_eight_bounded_dispatches() {
        const DELTA_COUNT: usize = 368;
        let log = EmitLog::new();
        let releases: StdArc<PlMutex<Vec<tokio::sync::oneshot::Sender<()>>>> =
            StdArc::new(PlMutex::new(Vec::new()));
        let gate = StdArc::clone(&releases);
        let sink_log = StdArc::clone(&log);
        let emit: HarnessEmitFn = Arc::new(move |event, _messages| {
            let log = StdArc::clone(&sink_log);
            let gate = StdArc::clone(&gate);
            Box::pin(async move {
                let (tx, rx) = tokio::sync::oneshot::channel();
                log.events.lock().push(event);
                gate.lock().push(tx);
                let _ = rx.await;
                Ok(())
            })
        });

        let mut parts: Vec<HarnessStreamPart> = (0..DELTA_COUNT).map(|_| text_delta("x")).collect();
        parts.push(finish(adam_model::FinishReason::Stop));

        let mut run = tokio::spawn({
            let emit = emit.clone();
            async move { emit_stream_content(&emit, &EMISSION_STATE(), stream_of(parts), None).await }
        });

        // Release each blocked write in turn; the provider stays parked behind the bound.
        loop {
            let sender = releases.lock().pop();
            match sender {
                Some(sender) => {
                    let _ = sender.send(());
                }
                None => {
                    if let Ok(result) =
                        tokio::time::timeout(std::time::Duration::from_millis(1), &mut run).await
                    {
                        result.unwrap().unwrap();
                        break;
                    }
                }
            }
        }

        let events = log.events();
        assert_eq!(events.len(), 8);
        let appended: Vec<usize> = events
            .iter()
            .filter_map(|event| match event {
                StreamEventBody::MessageAppended(data) => Some(data.message_delta.len()),
                _ => None,
            })
            .collect();
        assert_eq!(appended, vec![1, 64, 64, 64, 64, 64, 47]);
        assert_eq!(appended.iter().sum::<usize>(), DELTA_COUNT);
        assert_eq!(events.last().unwrap().event_type(), "message.completed");
    }

    #[tokio::test]
    async fn streams_a_split_sentinel_immediately_and_completes_with_a_null_message() {
        let log = EmitLog::new();
        emit_stream_content(
            &log.emit_fn(),
            &EMISSION_STATE(),
            stream_of(vec![
                text_delta("  <eve-empty"),
                text_delta("-delivery/>  "),
                finish(adam_model::FinishReason::Stop),
            ]),
            None,
        )
        .await
        .unwrap();

        assert_eq!(
            log.types(),
            vec!["message.appended", "message.appended", "message.completed"]
        );
        let events = log.events();
        let StreamEventBody::MessageAppended(first) = &events[0] else {
            panic!("expected message.appended");
        };
        assert_eq!(first.message_delta, "  <eve-empty");
        let StreamEventBody::MessageCompleted(last) = events.last().unwrap() else {
            panic!("expected message.completed");
        };
        assert_eq!(last.finish_reason, AssistantStepFinishReason::Stop);
        assert_eq!(last.message, None);
    }

    #[tokio::test]
    async fn preserves_normal_text_that_initially_resembles_the_sentinel() {
        let log = EmitLog::new();
        let message = "<eve-empty-delivery is not a marker";
        emit_stream_content(
            &log.emit_fn(),
            &EMISSION_STATE(),
            stream_of(vec![
                text_delta("<eve-empty"),
                text_delta("-delivery is not a marker"),
                finish(adam_model::FinishReason::Stop),
            ]),
            None,
        )
        .await
        .unwrap();

        assert_eq!(
            log.types()
                .iter()
                .filter(|t| **t == "message.appended")
                .count(),
            2
        );
        let events = log.events();
        let StreamEventBody::MessageCompleted(last) = events.last().unwrap() else {
            panic!("expected message.completed");
        };
        assert_eq!(last.message.as_deref(), Some(message));
    }

    #[tokio::test]
    async fn delivers_explanations_that_quote_the_sentinel_across_streamed_deltas() {
        for sentinel in [
            adam_tasks::EMPTY_DELIVERY_SENTINEL,
            "&lt;eve-empty-delivery/&gt;",
        ] {
            let log = EmitLog::new();
            let deltas = [
                "The pending-task instruction requires `",
                sentinel,
                "` and no other text.",
            ];
            let message = deltas.concat();
            let mut parts: Vec<HarnessStreamPart> =
                deltas.iter().map(|text| text_delta(text)).collect();
            parts.push(finish(adam_model::FinishReason::Stop));

            emit_stream_content(&log.emit_fn(), &EMISSION_STATE(), stream_of(parts), None)
                .await
                .unwrap();

            let events = log.events();
            let StreamEventBody::MessageCompleted(last) = events.last().unwrap() else {
                panic!("expected message.completed");
            };
            assert_eq!(last.message.as_deref(), Some(message.as_str()));
        }
    }

    // --- emitStreamContent: action requests --------------------------------------------------

    #[tokio::test]
    async fn streams_a_visible_action_input_lifecycle_before_the_completed_request() {
        let log = EmitLog::new();
        let tools = tools_with(vec![HarnessToolDefinition::new(
            "render",
            "Render a JSON document.",
            object_schema(),
        )]);

        emit_stream_content(
            &log.emit_fn(),
            &EMISSION_STATE(),
            stream_of(vec![
                HarnessStreamPart::ToolInputStart {
                    id: "call-render".into(),
                    tool_name: "render".into(),
                    provider_executed: false,
                },
                HarnessStreamPart::ToolInputDelta {
                    id: "call-render".into(),
                    delta: "{\"title\":\"Hel".into(),
                },
                HarnessStreamPart::ToolInputDelta {
                    id: "call-render".into(),
                    delta: "lo\"}".into(),
                },
                HarnessStreamPart::ToolInputEnd {
                    id: "call-render".into(),
                },
                tool_call("call-render", "render", json!({ "title": "Hello" })),
                finish(adam_model::FinishReason::ToolCalls),
            ]),
            Some(&options(tools)),
        )
        .await
        .unwrap();

        assert_eq!(
            log.types(),
            vec![
                "action.input.appended",
                "action.input.appended",
                "actions.requested"
            ]
        );
        let inputs: Vec<ActionInputAppendedData> = log
            .events()
            .into_iter()
            .filter_map(|event| match event {
                StreamEventBody::ActionInputAppended(data) => Some(data),
                _ => None,
            })
            .collect();
        assert_eq!(
            inputs,
            vec![
                ActionInputAppendedData {
                    call_id: "call-render".into(),
                    input_text_delta: "{\"title\":\"Hel".into(),
                    sequence: 0,
                    step_index: 0,
                    tool_name: "render".into(),
                    turn_id: "turn_0".into(),
                },
                ActionInputAppendedData {
                    call_id: "call-render".into(),
                    input_text_delta: "lo\"}".into(),
                    sequence: 0,
                    step_index: 0,
                    tool_name: "render".into(),
                    turn_id: "turn_0".into(),
                },
            ]
        );
    }

    #[tokio::test]
    async fn does_not_expose_streamed_input_for_excluded_actions() {
        let log = EmitLog::new();
        emit_stream_content(
            &log.emit_fn(),
            &EMISSION_STATE(),
            stream_of(vec![
                HarnessStreamPart::ToolInputStart {
                    id: "call-hidden".into(),
                    tool_name: "hidden".into(),
                    provider_executed: false,
                },
                HarnessStreamPart::ToolInputDelta {
                    id: "call-hidden".into(),
                    delta: "{\"secret\":true}".into(),
                },
                HarnessStreamPart::ToolInputEnd {
                    id: "call-hidden".into(),
                },
            ]),
            Some(&StreamActionEmissionOptions {
                result_origins: Default::default(),
                attempt_calls: None,
                excluded_action_tool_names: HashSet::from(["hidden".to_string()]),
                tools: HarnessToolMap::new(),
            }),
        )
        .await
        .unwrap();

        assert!(log.events().is_empty());
    }

    #[tokio::test]
    async fn does_not_expose_streamed_input_for_provider_executed_actions() {
        let log = EmitLog::new();
        emit_stream_content(
            &log.emit_fn(),
            &EMISSION_STATE(),
            stream_of(vec![
                HarnessStreamPart::ToolInputStart {
                    id: "call-provider".into(),
                    tool_name: "web_search".into(),
                    provider_executed: true,
                },
                HarnessStreamPart::ToolInputDelta {
                    id: "call-provider".into(),
                    delta: "{\"query\":\"eve\"}".into(),
                },
                HarnessStreamPart::ToolInputEnd {
                    id: "call-provider".into(),
                },
            ]),
            Some(&options(HarnessToolMap::new())),
        )
        .await
        .unwrap();

        assert!(log.events().is_empty());
    }

    #[tokio::test]
    async fn cancels_a_pending_provider_action_batch_when_the_stream_aborts() {
        let log = EmitLog::new();
        let error = emit_stream_content(
            &log.emit_fn(),
            &EMISSION_STATE(),
            stream_of(vec![
                provider_tool_call("search-1", "web_search", json!({ "query": "eve" })),
                HarnessStreamPart::Abort {
                    reason: Some("cancelled".into()),
                },
            ]),
            None,
        )
        .await
        .expect_err("the abort part must fail the stream");

        assert!(
            matches!(&error, HarnessError::Shape(shape) if shape.name.as_deref() == Some("AbortError")),
            "{error:?}"
        );
        assert!(log.events().is_empty());
    }

    #[tokio::test]
    async fn emits_a_provider_action_batch_before_any_provider_result_arrives() {
        let log = EmitLog::new();
        let calls: Vec<String> = (1..=10).map(|index| format!("search-{index}")).collect();
        let mut parts: Vec<HarnessStreamPart> = calls
            .iter()
            .enumerate()
            .map(|(index, call_id)| {
                provider_tool_call(
                    call_id,
                    "web_search",
                    json!({ "query": format!("tri-state-{}", index + 1) }),
                )
            })
            .collect();
        for (index, call_id) in calls.iter().enumerate() {
            parts.push(tool_result(
                call_id,
                "web_search",
                json!({ "query": format!("tri-state-{}", index + 1) }),
                json!({ "results": [] }),
                true,
                false,
            ));
        }
        parts.push(finish(adam_model::FinishReason::Stop));

        let result = emit_stream_content(&log.emit_fn(), &EMISSION_STATE(), stream_of(parts), None)
            .await
            .unwrap();

        let events = log.events();
        let requested: Vec<&StreamEventBody> = events
            .iter()
            .filter(|event| event.event_type() == "actions.requested")
            .collect();
        assert_eq!(requested.len(), 1);
        let StreamEventBody::ActionsRequested(batch) = requested[0] else {
            panic!("expected actions.requested");
        };
        assert_eq!(
            batch
                .actions
                .iter()
                .map(|action| action.call_id().to_string())
                .collect::<Vec<_>>(),
            calls
        );
        // The batch precedes every action.result.
        let first_result = events
            .iter()
            .position(|event| event.event_type() == "action.result")
            .expect("a provider result");
        let batch_index = events
            .iter()
            .position(|event| event.event_type() == "actions.requested")
            .unwrap();
        assert!(batch_index < first_result);
        let mut emitted: Vec<String> = result.emitted_action_call_ids.into_iter().collect();
        emitted.sort();
        let mut expected = calls.clone();
        expected.sort();
        assert_eq!(emitted, expected);
    }

    #[tokio::test]
    async fn completes_pre_tool_text_before_emitting_a_streamed_action_request() {
        let log = EmitLog::new();
        let mut delegate =
            HarnessToolDefinition::new("delegate", "Delegate work to a subagent.", object_schema());
        delegate.node_id = Some("subagents/researcher".into());
        delegate.workflow_id = Some("workflow//./agent/subagents/researcher//execute".into());

        emit_stream_content(
            &log.emit_fn(),
            &EMISSION_STATE(),
            stream_of(vec![
                text_delta("Checking the release notes."),
                HarnessStreamPart::ToolInputStart {
                    id: "call-delegate".into(),
                    tool_name: "delegate".into(),
                    provider_executed: false,
                },
                HarnessStreamPart::ToolInputDelta {
                    id: "call-delegate".into(),
                    delta: "{\"task\":\"research the release\"}".into(),
                },
                HarnessStreamPart::ToolInputEnd {
                    id: "call-delegate".into(),
                },
                tool_call(
                    "call-delegate",
                    "delegate",
                    json!({ "task": "research the release" }),
                ),
                finish(adam_model::FinishReason::ToolCalls),
            ]),
            Some(&options(tools_with(vec![delegate]))),
        )
        .await
        .unwrap();

        assert_eq!(
            log.types(),
            vec![
                "message.appended",
                "message.completed",
                "action.input.appended",
                "actions.requested"
            ]
        );
        let StreamEventBody::MessageCompleted(completed) = &log.events()[1] else {
            panic!("expected message.completed");
        };
        assert_eq!(
            completed.finish_reason,
            AssistantStepFinishReason::ToolCalls
        );
        assert_eq!(
            completed.message.as_deref(),
            Some("Checking the release notes.")
        );
    }

    #[tokio::test]
    async fn emits_local_preliminary_results_and_drops_provider_preliminary_results() {
        fn search_tool() -> HarnessToolDefinition {
            let mut tool =
                HarnessToolDefinition::new("web_search", "Search the web.", object_schema());
            tool.label = Some(ToolLabel {
                start: None,
                delta: Some(Arc::new(|_input, partial| {
                    let count = partial
                        .get("results")
                        .and_then(|v| v.as_array())
                        .map(|v| v.len())
                        .unwrap_or(0);
                    format!("Found {count}\u{0} results")
                })),
                complete: Some(Arc::new(|_input, output| {
                    let count = output
                        .get("results")
                        .and_then(|v| v.as_array())
                        .map(|v| v.len())
                        .unwrap_or(0);
                    format!("Found {count}\u{0} final results")
                })),
            });
            tool.execute = Some(HarnessToolDefinition::execute_fn(
                |_input, _options| async {
                    Ok(adam_definitions::tool::ToolOutcome::Value(
                        json!({ "results": [] }),
                    ))
                },
            ));
            tool
        }

        fn parts(provider_executed: bool) -> Vec<HarnessStreamPart> {
            let input = json!({ "query": "eve" });
            vec![
                text_delta("Searching now."),
                if provider_executed {
                    provider_tool_call("call-1", "web_search", input.clone())
                } else {
                    tool_call("call-1", "web_search", input.clone())
                },
                tool_result(
                    "call-1",
                    "web_search",
                    input.clone(),
                    json!({ "results": ["partial"] }),
                    provider_executed,
                    true,
                ),
                tool_result(
                    "call-1",
                    "web_search",
                    input,
                    json!({ "results": ["eve"] }),
                    provider_executed,
                    false,
                ),
                text_delta("Done."),
                finish(adam_model::FinishReason::Stop),
            ]
        }

        let local = EmitLog::new();
        emit_stream_content(
            &local.emit_fn(),
            &EMISSION_STATE(),
            stream_of(parts(false)),
            Some(&options(tools_with(vec![search_tool()]))),
        )
        .await
        .unwrap();
        let provider = EmitLog::new();
        emit_stream_content(
            &provider.emit_fn(),
            &EMISSION_STATE(),
            stream_of(parts(true)),
            Some(&options(tools_with(vec![search_tool()]))),
        )
        .await
        .unwrap();

        assert_eq!(
            local.types(),
            vec![
                "message.appended",
                "message.completed",
                "actions.requested",
                "action.partial",
                "action.result",
                "message.appended",
                "message.completed",
            ]
        );
        let local_events = local.events();
        let StreamEventBody::ActionPartial(partial) = &local_events[3] else {
            panic!("expected action.partial");
        };
        assert_eq!(partial.result.output, json!({ "results": ["partial"] }));
        assert_eq!(
            partial
                .presentation
                .as_ref()
                .and_then(|p| p.get("call-1"))
                .and_then(|p| p.label.as_deref()),
            Some("Found 1 results")
        );
        let StreamEventBody::ActionResult(result) = &local_events[4] else {
            panic!("expected action.result");
        };
        assert_eq!(*result.result.output(), json!({ "results": ["eve"] }));
        assert_eq!(
            result
                .presentation
                .as_ref()
                .and_then(|p| p.get("call-1"))
                .and_then(|p| p.label.as_deref()),
            Some("Found 1 final results")
        );
        assert_eq!(
            provider.types(),
            vec![
                "message.appended",
                "message.completed",
                "actions.requested",
                "action.result",
                "message.appended",
                "message.completed",
            ]
        );
    }

    #[tokio::test]
    async fn returns_a_background_receipt_without_announcing_subagent_completion() {
        let log = EmitLog::new();
        let mut delegate =
            HarnessToolDefinition::new("delegate", "Delegate work to a subagent.", object_schema());
        delegate.execution = Some(ToolExecutionMode::Background);
        delegate.node_id = Some("subagents/researcher".into());
        delegate.workflow_id = Some("workflow//./agent/subagents/researcher//execute".into());

        emit_stream_content(
            &log.emit_fn(),
            &EMISSION_STATE(),
            stream_of(vec![
                tool_call(
                    "call-delegate",
                    "delegate",
                    json!({ "message": "research the release" }),
                ),
                tool_result(
                    "call-delegate",
                    "delegate",
                    json!({ "message": "research the release" }),
                    json!({ "status": "working", "taskId": "task-1" }),
                    false,
                    false,
                ),
                finish(adam_model::FinishReason::ToolCalls),
            ]),
            Some(&options(tools_with(vec![delegate]))),
        )
        .await
        .unwrap();

        assert_eq!(log.types(), vec!["actions.requested", "action.result"]);
        let events = log.events();
        let StreamEventBody::ActionResult(result) = &events[1] else {
            panic!("expected action.result");
        };
        assert_eq!(result.result.call_id(), "call-delegate");
        assert_eq!(
            *result.result.output(),
            json!({ "status": "working", "taskId": "task-1" })
        );
    }

    #[tokio::test]
    async fn projects_local_and_provider_tool_failures_at_the_same_stream_position() {
        fn search_tool() -> HarnessToolDefinition {
            let mut tool =
                HarnessToolDefinition::new("web_search", "Search the web.", object_schema());
            tool.execute = Some(HarnessToolDefinition::execute_fn(
                |_input, _options| async {
                    Ok(adam_definitions::tool::ToolOutcome::Value(
                        json!({ "results": [] }),
                    ))
                },
            ));
            tool
        }
        fn parts(provider_executed: bool) -> Vec<HarnessStreamPart> {
            let input = json!({ "query": "eve" });
            vec![
                if provider_executed {
                    provider_tool_call("call-1", "web_search", input.clone())
                } else {
                    tool_call("call-1", "web_search", input.clone())
                },
                HarnessStreamPart::ToolError(StepToolError {
                    tool_call_id: "call-1".into(),
                    tool_name: "web_search".into(),
                    input,
                    error: "Search failed".into(),
                    provider_executed,
                }),
                text_delta("I could not find a result."),
                finish(adam_model::FinishReason::Stop),
            ]
        }

        let local = EmitLog::new();
        let local_result = emit_stream_content(
            &local.emit_fn(),
            &EMISSION_STATE(),
            stream_of(parts(false)),
            Some(&options(tools_with(vec![search_tool()]))),
        )
        .await
        .unwrap();
        let provider = EmitLog::new();
        let provider_result = emit_stream_content(
            &provider.emit_fn(),
            &EMISSION_STATE(),
            stream_of(parts(true)),
            Some(&options(tools_with(vec![search_tool()]))),
        )
        .await
        .unwrap();

        assert_eq!(local.events(), provider.events());
        assert_eq!(
            local.types(),
            vec![
                "actions.requested",
                "action.result",
                "message.appended",
                "message.completed"
            ]
        );
        let events = local.events();
        let StreamEventBody::ActionResult(result) = &events[1] else {
            panic!("expected action.result");
        };
        assert_eq!(result.result.call_id(), "call-1");
        assert!(result.result.is_error());
        assert_eq!(*result.result.output(), json!("Search failed"));
        assert_eq!(result.status, ActionResultStatus::Failed);
        assert_eq!(local_result.trailing_inline_tool_result_parts.len(), 1);
        assert!(provider_result.trailing_inline_tool_result_parts.is_empty());
    }

    #[tokio::test]
    async fn turns_non_object_tool_call_input_into_a_failed_tool_result_for_the_model() {
        let log = EmitLog::new();
        let tool = HarnessToolDefinition::new("web_search", "Search the web.", object_schema());
        let message = "Failed to parse tool-call arguments for \"web_search\" (call-bad): Expected a JSON-serializable object.";

        let result = emit_stream_content(
            &log.emit_fn(),
            &EMISSION_STATE(),
            stream_of(vec![
                // eve passes the raw argument text `"not an object"`: valid JSON, but a string.
                tool_call("call-bad", "web_search", json!("\"not an object\"")),
                finish(adam_model::FinishReason::ToolCalls),
            ]),
            Some(&options(tools_with(vec![tool]))),
        )
        .await
        .unwrap();

        assert_eq!(log.types(), vec!["action.result"]);
        let events = log.events();
        let StreamEventBody::ActionResult(action_result) = &events[0] else {
            panic!("expected action.result");
        };
        let error = action_result
            .error
            .as_ref()
            .expect("a failed action.result");
        assert_eq!(error.code, "ACTION_RESULT_FAILED");
        assert_eq!(error.message, message);
        assert_eq!(action_result.status, ActionResultStatus::Failed);
        assert!(action_result.result.is_error());
        assert_eq!(*action_result.result.output(), json!(message));
        assert_eq!(
            result
                .invalid_input_tool_call_ids
                .into_iter()
                .collect::<Vec<_>>(),
            vec!["call-bad".to_string()]
        );
        assert_eq!(result.trailing_inline_tool_result_parts.len(), 1);
    }

    #[tokio::test]
    async fn turns_malformed_provider_executed_tool_call_input_into_a_failed_tool_result() {
        let log = EmitLog::new();
        let result = emit_stream_content(
            &log.emit_fn(),
            &EMISSION_STATE(),
            stream_of(vec![
                provider_tool_call("call-bad", "web_search", json!("not an object")),
                finish(adam_model::FinishReason::ToolCalls),
            ]),
            Some(&options(HarnessToolMap::new())),
        )
        .await
        .unwrap();

        assert_eq!(log.types(), vec!["action.result"]);
        let events = log.events();
        let StreamEventBody::ActionResult(action_result) = &events[0] else {
            panic!("expected action.result");
        };
        let error = action_result
            .error
            .as_ref()
            .expect("a failed action.result");
        assert!(
            error
                .message
                .starts_with("Failed to parse tool-call arguments for \"web_search\" (call-bad):"),
            "unexpected message: {}",
            error.message
        );
        // eve emission.test.ts:1001 — malformed provider JSON is a parse failure, not the
        // "not an object" contract failure.
        assert!(
            !error
                .message
                .contains("Expected a JSON-serializable object."),
            "{}",
            error.message
        );
        assert_eq!(error.code, "ACTION_RESULT_FAILED");
        assert_eq!(action_result.status, ActionResultStatus::Failed);
        assert_eq!(*action_result.result.output(), json!(error.message));
        assert_eq!(
            result
                .invalid_input_tool_call_ids
                .into_iter()
                .collect::<Vec<_>>(),
            vec!["call-bad".to_string()]
        );
        assert_eq!(result.trailing_inline_tool_result_parts.len(), 1);
    }

    // --- emitStreamContent: error parts ------------------------------------------------------

    #[tokio::test]
    async fn late_critical_tool_boundary_overrides_a_provider_stream_error() {
        let collector = EmitLog::new();
        let error = emit_stream_content(
            &collector.emit_fn(),
            &EMISSION_STATE(),
            stream_of(vec![
                HarnessStreamPart::Error(HarnessError::message("provider stream failed")),
                HarnessStreamPart::Error(HarnessError::boundary_hook(HarnessError::message(
                    "Credential cleanup could not be confirmed.",
                ))),
            ]),
            None,
        )
        .await
        .expect_err("critical cleanup must survive the provider error");
        assert!(error.is_boundary_hook());
        assert_eq!(
            error.to_string(),
            "Credential cleanup could not be confirmed."
        );
    }

    #[tokio::test]
    async fn late_serialized_boundary_shape_does_not_override_a_provider_stream_error() {
        let collector = EmitLog::new();
        let error = emit_stream_content(
            &collector.emit_fn(),
            &EMISSION_STATE(),
            stream_of(vec![
                HarnessStreamPart::Error(HarnessError::message("provider stream failed")),
                HarnessStreamPart::Error(HarnessError::Shape(crate::error::ErrorShape {
                    name: Some("BoundaryHookError".into()),
                    message: "ordinary error data".into(),
                    ..Default::default()
                })),
            ]),
            None,
        )
        .await
        .expect_err("first ordinary stream error remains authoritative");
        assert!(!error.is_boundary_hook());
        assert_eq!(error.to_string(), "provider stream failed");
    }

    #[tokio::test]
    async fn preserves_the_original_error_instance_when_the_stream_emits_one() {
        let log = EmitLog::new();
        let error = emit_stream_content(
            &log.emit_fn(),
            &EMISSION_STATE(),
            stream_of(vec![HarnessStreamPart::Error(HarnessError::Type(
                "upstream rejected".into(),
            ))]),
            None,
        )
        .await
        .expect_err("the error part must fail the stream");

        assert!(matches!(
            error,
            HarnessError::Type(ref message) if message == "upstream rejected"
        ));
    }

    #[tokio::test]
    async fn interrupts_a_stalled_provider_pull_when_the_durable_emitter_fails() {
        let emit: HarnessEmitFn = Arc::new(|_event, _messages| {
            Box::pin(async {
                Err(HarnessError::StreamWrite {
                    message: "durable write failed".into(),
                })
            })
        });
        let stalled = futures::stream::once(async { text_delta("A") })
            .chain(futures::stream::pending::<HarnessStreamPart>());

        let error = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            emit_stream_content(&emit, &EMISSION_STATE(), Box::pin(stalled), None),
        )
        .await
        .expect("the stalled provider pull must be interrupted, not hang")
        .expect_err("the sink failure must interrupt the provider pull");

        assert!(matches!(
            error,
            HarnessError::Message(_) | HarnessError::StreamWrite { .. }
        ));
    }

    #[tokio::test]
    async fn emits_tool_labels_for_provider_executed_calls() {
        let mut search =
            HarnessToolDefinition::new("web_search", "Search the web.", object_schema());
        search.label = Some(ToolLabel {
            start: Some(Arc::new(
                crate::provider_tools::resolve_web_search_activity_label,
            )),
            delta: None,
            complete: None,
        });
        let log = EmitLog::new();

        emit_stream_content(
            &log.emit_fn(),
            &EMISSION_STATE(),
            stream_of(vec![
                provider_tool_call(
                    "search-1",
                    "web_search",
                    json!({ "action": { "queries": ["eve framework"] } }),
                ),
                HarnessStreamPart::FinishStep {
                    finish_reason: adam_model::FinishReason::Stop,
                },
            ]),
            Some(&options(
                [("web_search".to_string(), search)].into_iter().collect(),
            )),
        )
        .await
        .unwrap();

        let requested = log
            .events()
            .into_iter()
            .find(|event| event.event_type() == "actions.requested")
            .expect("actions.requested");
        assert_eq!(
            serde_json::to_value(requested).unwrap()["data"]["presentation"],
            json!({ "search-1": { "label": "Search eve framework" } })
        );
    }
    #[tokio::test]
    async fn emits_an_earlier_approved_calls_error_even_without_a_new_request() {
        let log = EmitLog::new();
        emit_stream_content(
            &log.emit_fn(),
            &EMISSION_STATE(),
            stream_of(vec![
                HarnessStreamPart::ToolError(StepToolError {
                    tool_call_id: "prior-call".into(),
                    tool_name: "connection_execute".into(),
                    input: json!({"connection":"issues","tool":"delete"}),
                    error: "Connection instance changed".into(),
                    provider_executed: false,
                }),
                finish(adam_model::FinishReason::Stop),
            ]),
            Some(&options(HarnessToolMap::new())),
        )
        .await
        .unwrap();
        assert_eq!(log.types(), vec!["action.result"]);
        let StreamEventBody::ActionResult(result) = &log.events()[0] else {
            panic!("expected resumed action result")
        };
        assert_eq!(result.result.call_id(), "prior-call");
        assert_eq!(
            result.result.output(),
            &json!("Connection instance changed")
        );
        let adam_protocol::RuntimeActionResult::ToolResult(result) = &result.result else {
            panic!("expected tool result")
        };
        assert_eq!(result.is_error, Some(true));
    }
}

#[cfg(test)]
#[path = "emission/task_wait_tests.rs"]
mod task_wait_tests;
