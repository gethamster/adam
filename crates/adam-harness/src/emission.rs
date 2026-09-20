//! Stream event emission for one harness step (`harness/emission.ts`).

use std::collections::HashSet;
use std::sync::Arc;

use adam_protocol::{
    ActionInputAppendedData, ActionPartialData, ActionsRequestedData, AssistantStepFinishReason,
    JsonObject, MessageAppendedData, MessageCompletedData, ModelMessage, ReasoningAppendedData,
    ReasoningCompletedData, RunMode, RuntimeIdentity, RuntimeTraceContext, SessionFailedData,
    SessionStartedData, StepFailedData, StepStartedData, StreamEventBody, ToolContentPart,
    ToolResultActionResult, TurnCompletedData, TurnFailedData, TurnStartedData,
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

pub use crate::emission_state::{
    get_harness_emission_state, is_harness_between_turns, set_harness_emission_state,
};

/// The `session.waiting` event for a session's continuation token.
pub fn session_waiting_event(continuation_token: &str) -> StreamEventBody {
    create_session_waiting_event(continuation_token)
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
        emit(
            create_message_received_event(
                (kind == Some(adam_protocol::UserMessageKind::ExecutionBackgroundTask))
                    .then_some(adam_protocol::BackgroundTaskInputKind),
                message,
                state.sequence,
                turn_id.clone(),
            ),
            None,
        )
        .await?;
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
            message: message.to_string(),
            sequence: state.sequence,
            turn_id: state.turn_id.clone(),
        }),
        None,
    )
    .await
}

/// The terminal failure cascade: `step.failed` → `turn.failed` → `session.failed`.
pub async fn emit_failed_step(
    emit: &HarnessEmitFn,
    state: &HarnessEmissionState,
    code: &str,
    details: Option<JsonObject>,
    message: &str,
    session_id: &str,
) -> HarnessResult<()> {
    emit_step_and_turn_failed(emit, state, code, details.clone(), message).await?;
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
) -> HarnessResult<HarnessEmissionState> {
    emit_step_and_turn_failed(emit, state, code, details, message).await?;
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
    emit(
        StreamEventBody::TurnCompleted(TurnCompletedData {
            sequence: state.sequence,
            turn_id: state.turn_id.clone(),
        }),
        None,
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
    let emitter = OrderedStreamEmitter::new(emit_fn.clone());
    let ordered_emit = emitter.emit_fn();
    let mut provider_batch = ProviderStreamActionBatch::new(ordered_emit.clone(), state);
    let failure = emitter.failure_signal.clone();
    let failure_for_stream = failure.clone();
    let interrupted = interrupt_stream_on_failure(
        full_stream.map(Ok::<HarnessStreamPart, HarnessError>),
        failure_for_stream,
        || HarnessError::message("The ordered stream emitter failed."),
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
        (Ok(content), Ok(())) => Ok(content),
        (Err(error), _) => Err(error),
        (Ok(_), Err(error)) => Err(error),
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
    let empty_tools = HarnessToolMap::new();
    let tools = options.map(|o| &o.tools).unwrap_or(&empty_tools);

    macro_rules! flush_message {
        () => {
            if !current_message.is_empty() {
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
        };
    }
    macro_rules! flush_message_if_text {
        () => {
            if !current_message.trim().is_empty() {
                flush_message!();
            }
        };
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
    ) -> HarnessResult<()> {
        let call_id = projection.action.call_id().to_string();
        if emitted.contains(&call_id) {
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
            continue;
        }
        match part {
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
                flush_message_if_text!();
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
                            emit_action_request(
                                emit,
                                state,
                                &mut emitted_action_call_ids,
                                &mut action_inputs,
                                &mut current_message,
                                projection,
                            )
                            .await?;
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
                if tool_result.provider_executed {
                    collect_provider_tool_call(
                        emit,
                        state,
                        tools,
                        &tool_result.tool_call_id,
                        &tool_result.tool_name,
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
                    provider_batch.flush().await?;
                    emit_action_result(
                        emit,
                        state,
                        tools,
                        &mut emitted_action_result_call_ids,
                        &action_inputs,
                        create_runtime_tool_result_from_step_result(&tool_result),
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
                if tool_error.provider_executed {
                    collect_provider_tool_call(
                        emit,
                        state,
                        tools,
                        &tool_error.tool_call_id,
                        &tool_error.tool_name,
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
                    provider_batch.flush().await?;
                    emit_action_result(
                        emit,
                        state,
                        tools,
                        &mut emitted_action_result_call_ids,
                        &action_inputs,
                        create_runtime_tool_result_from_tool_error(&tool_error),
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
            provider_batch.observe(request);
        }
    }
    Ok(())
}

/// A tool call seen on the stream, for consumers that only track identity.
pub fn tool_call_identity(tool_call: &StepToolCall) -> (&str, &str) {
    (&tool_call.tool_call_id, &tool_call.tool_name)
}

/// Shared type alias for emitters held across awaits.
pub type SharedEmit = Arc<HarnessEmitFn>;
