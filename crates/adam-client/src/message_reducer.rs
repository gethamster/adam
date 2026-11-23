//! Projects eve stream events into a UIMessage-compatible message tree (`client/message-reducer.ts`).
//!
//! This is the reducer eve's chat/agent UIs run over every session stream: it folds text,
//! reasoning, tool calls/results/approvals, submitted HITL responses, and authorization prompts
//! into `EveMessageData.messages[].parts[]`, following the AI SDK `messages[].parts[]` rendering
//! convention.

use adam_protocol::input::InputResponse;
use adam_protocol::message::{AuthorizationCompletedData, InputResolution, StreamEventBody};

use crate::message_action_parts::{
    approved_approval, create_tool_metadata, merge_tool_metadata, normalize_action_request,
    normalize_action_result, stringify_unknown, to_message_input_request,
};
use crate::message_reducer_primitives::{
    optimistic_user_message_id, part_identity, project_received_parts,
    remove_streaming_tool_parts_for_turn, upsert_message,
};
use crate::message_reducer_types::{
    AuthorizationPartState, EveAuthorizationPart, EveDynamicToolPart, EveMessage, EveMessageData,
    EveMessageMetadata, EveMessagePart, MessageRole, MessageStatus, RunState, ToolApproval,
    ToolPartState,
};
use crate::message_run_parts::{self, RunAppend, RunPartKind, RunUpsert};
use crate::reducer::{EveAgentReducer, EveAgentReducerEvent};

/// The default eve message reducer.
pub struct DefaultMessageReducer;

pub fn default_message_reducer() -> DefaultMessageReducer {
    DefaultMessageReducer
}

impl EveAgentReducer<EveMessageData> for DefaultMessageReducer {
    fn initial(&self) -> EveMessageData {
        EveMessageData::default()
    }

    fn reduce(&self, data: EveMessageData, event: &EveAgentReducerEvent) -> EveMessageData {
        reduce_message_data(data, event)
    }
}

fn reduce_message_data(data: EveMessageData, event: &EveAgentReducerEvent) -> EveMessageData {
    match event {
        EveAgentReducerEvent::ClientMessageSubmitted(e) => upsert_message(
            data,
            EveMessage {
                id: optimistic_user_message_id(&e.submission_id),
                metadata: EveMessageMetadata {
                    optimistic: true,
                    status: Some(MessageStatus::Submitted),
                    ..Default::default()
                },
                parts: vec![EveMessagePart::Text {
                    text: e.message.clone(),
                    state: None,
                    step_index: None,
                }],
                role: MessageRole::User,
            },
        ),
        EveAgentReducerEvent::ClientMessageFailed(e) => upsert_message(
            data,
            EveMessage {
                id: optimistic_user_message_id(&e.submission_id),
                metadata: EveMessageMetadata {
                    optimistic: true,
                    status: Some(MessageStatus::Failed),
                    ..Default::default()
                },
                parts: vec![EveMessagePart::Text {
                    text: e.message.clone(),
                    state: None,
                    step_index: None,
                }],
                role: MessageRole::User,
            },
        ),
        // Submission is an authorization candidate, not acceptance of the pending request.
        EveAgentReducerEvent::ClientInputResponded(_) => data,
        EveAgentReducerEvent::Server(event) => {
            let mut data = reduce_server_event(data, event);
            data.call_work.retire(&event.body, &data.messages);
            data
        }
    }
}

fn reduce_server_event(
    mut data: EveMessageData,
    event: &adam_protocol::message::StreamEvent,
) -> EveMessageData {
    if let StreamEventBody::ActionResult(result) = &event.body
        && !data.call_work.accepts_result(result)
    {
        return data;
    }
    // Derive lifecycle facts before presentation; ordinary output JSON grants no task lifetime.
    let prior_work = if matches!(
        event.body,
        StreamEventBody::ActionResult(_)
            | StreamEventBody::TurnCompleted(_)
            | StreamEventBody::TurnCancelled(_)
            | StreamEventBody::SessionFailed(_)
    ) {
        data.call_work.clone()
    } else {
        Default::default()
    };
    data.call_work.observe(&event.body);
    let event_id = event.id().map(str::to_string);
    match &event.body {
        StreamEventBody::InputResolved(d) => d.resolutions.iter().fold(data, resolve_input_request),
        StreamEventBody::MessageReceived(d) => {
            if d.kind.is_some() {
                // `execution.background_task` marker: not user-authored, skip.
                return data;
            }
            let key = event_id.unwrap_or_else(|| format!("{}:{}", d.turn_id, d.sequence));
            upsert_message(
                data,
                EveMessage {
                    id: format!("{key}:user"),
                    metadata: EveMessageMetadata {
                        status: Some(MessageStatus::Complete),
                        turn_id: Some(d.turn_id.clone()),
                        ..Default::default()
                    },
                    parts: project_received_parts(d.parts.as_deref(), &d.message),
                    role: MessageRole::User,
                },
            )
        }
        StreamEventBody::StepStarted(d) => update_assistant_message(data, &d.turn_id, |m| {
            ensure_step_start_part(m, d.step_index)
        }),
        StreamEventBody::ReasoningAppended(d) => update_assistant_message(data, &d.turn_id, |m| {
            let message = ensure_step_start_part(m, d.step_index);
            message_run_parts::append(
                message,
                RunAppend {
                    delta: d.reasoning_delta.clone(),
                    step_index: d.step_index,
                    kind: RunPartKind::Reasoning,
                },
            )
        }),
        StreamEventBody::ReasoningCompleted(d) => update_assistant_message(data, &d.turn_id, |m| {
            let message = ensure_step_start_part(m, d.step_index);
            message_run_parts::upsert(
                message,
                RunUpsert {
                    text: d.reasoning.clone(),
                    step_index: d.step_index,
                    kind: RunPartKind::Reasoning,
                    state: RunState::Done,
                },
            )
        }),
        StreamEventBody::ActionInputAppended(d) => {
            let existing = find_tool_part(&data, &d.call_id).cloned();
            if let Some(existing) = &existing
                && !matches!(existing.state, ToolPartState::InputStreaming { .. })
            {
                return data;
            }
            let input_text = match &existing {
                Some(EveDynamicToolPart {
                    state: ToolPartState::InputStreaming { input_text },
                    ..
                }) => {
                    format!("{input_text}{}", d.input_text_delta)
                }
                _ => d.input_text_delta.clone(),
            };
            let tool_metadata = existing
                .as_ref()
                .and_then(|e| e.tool_metadata.clone())
                .unwrap_or_else(|| crate::message_reducer_types::EveMessageToolMetadata {
                    eve: Some(crate::message_reducer_types::EveToolMetadataInner {
                        task_id: None,
                        input_request: None,
                        input_response: None,
                        kind: crate::message_reducer_types::ToolMetadataKind::Unknown,
                        name: d.tool_name.clone(),
                    }),
                });
            let next_part = EveDynamicToolPart {
                parent_call_id: None,
                step_index: Some(d.step_index),
                tool_call_id: d.call_id.clone(),
                tool_metadata: Some(tool_metadata),
                tool_name: d.tool_name.clone(),
                state: ToolPartState::InputStreaming { input_text },
            };
            if existing.is_some() {
                update_tool_part(data, &d.call_id, next_part)
            } else {
                update_assistant_message(data, &d.turn_id, |m| {
                    let message = ensure_step_start_part(m, d.step_index);
                    upsert_part(message, EveMessagePart::DynamicTool(next_part))
                })
            }
        }
        StreamEventBody::ActionsRequested(d) => d.actions.iter().fold(data, |acc, action| {
            if find_task_tool(&acc, &d.turn_id, action.parent_call_id(), action.call_id())
                .is_some_and(|tool| {
                    tool.tool_metadata
                        .as_ref()
                        .and_then(|metadata| metadata.eve.as_ref())
                        .and_then(|metadata| metadata.task_id.as_ref())
                        .is_some()
                })
            {
                return acc;
            }
            let descriptor = normalize_action_request(action);
            update_assistant_message(acc, &d.turn_id, |m| {
                let message = ensure_step_start_part(m, d.step_index);
                upsert_part(
                    message,
                    EveMessagePart::DynamicTool(EveDynamicToolPart {
                        parent_call_id: action.parent_call_id().map(str::to_string),
                        step_index: Some(d.step_index),
                        tool_call_id: action.call_id().to_string(),
                        tool_metadata: Some(create_tool_metadata(&descriptor, None)),
                        tool_name: descriptor.tool_name.clone(),
                        state: ToolPartState::InputAvailable {
                            input: serde_json::Value::Object(action.input().clone()),
                        },
                    }),
                )
            })
        }),
        StreamEventBody::InputRequested(d) => d.requests.iter().fold(data, |acc, request| {
            let existing = find_task_tool(
                &acc,
                &d.turn_id,
                request.action.parent_call_id.as_deref(),
                &request.action.call_id,
            )
            .cloned();
            if existing
                .as_ref()
                .is_some_and(EveDynamicToolPart::is_settled)
            {
                return acc;
            }
            let action =
                adam_protocol::action_types::RuntimeActionRequest::from(request.action.clone());
            let descriptor = normalize_action_request(&action);
            update_assistant_message(acc, &d.turn_id, |m| {
                let message = ensure_step_start_part(m, d.step_index);
                upsert_part(
                    message,
                    EveMessagePart::DynamicTool(EveDynamicToolPart {
                        parent_call_id: request.action.parent_call_id.clone(),
                        step_index: Some(d.step_index),
                        tool_call_id: request.action.call_id.clone(),
                        tool_metadata: Some(merge_tool_metadata(
                            existing
                                .as_ref()
                                .and_then(|tool| tool.tool_metadata.as_ref()),
                            create_tool_metadata(
                                &descriptor,
                                Some(to_message_input_request(request)),
                            ),
                        )),
                        tool_name: descriptor.tool_name.clone(),
                        state: ToolPartState::ApprovalRequested {
                            input: serde_json::Value::Object(request.action.input.clone()),
                            approval: ToolApproval {
                                id: request.request_id.clone(),
                                approved: None,
                                reason: None,
                                is_automatic: None,
                            },
                        },
                    }),
                )
            })
        }),
        StreamEventBody::ApprovalCandidate(_) => data,
        StreamEventBody::ApprovalSettled(d) => {
            let Some(existing) = find_tool_part_by_approval_id(&data, &d.request_id).cloned()
            else {
                return data;
            };
            let state = if d.outcome == adam_protocol::message::ApprovalSettledOutcome::Approved {
                ToolPartState::ApprovalResponded {
                    input: existing.input().cloned().unwrap_or(serde_json::Value::Null),
                    approval: ToolApproval {
                        approved: Some(true),
                        id: d.request_id.clone(),
                        reason: None,
                        is_automatic: None,
                    },
                }
            } else {
                ToolPartState::OutputDenied {
                    input: existing.input().cloned().unwrap_or(serde_json::Value::Null),
                    approval: ToolApproval {
                        approved: Some(false),
                        id: d.request_id.clone(),
                        reason: Some("Tool execution was cancelled.".to_string()),
                        is_automatic: None,
                    },
                }
            };
            update_tool_part(
                data,
                &existing.tool_call_id.clone(),
                EveDynamicToolPart { state, ..existing },
            )
        }
        StreamEventBody::ActionResult(d) => {
            if d.task.is_some() {
                return reduce_task_result(data, d);
            }
            if d.status == adam_protocol::ActionResultStatus::Failed
                && d.error
                    .as_ref()
                    .is_some_and(|error| error.code == "MODEL_CALL_ATTEMPT_ABANDONED")
                && !prior_work.unresolved(&d.turn_id, d.result.parent_call_id(), d.result.call_id())
            {
                data.call_work = prior_work;
                return data;
            }
            // Older streams report a known unstarted retry. Never erase live/settled work.
            if d.status == adam_protocol::ActionResultStatus::Failed
                && d.error
                    .as_ref()
                    .is_some_and(|error| error.code == "MODEL_CALL_ATTEMPT_RETRIED")
            {
                if !prior_work.unresolved(&d.turn_id, d.result.parent_call_id(), d.result.call_id())
                {
                    data.call_work = prior_work;
                    return data;
                }
                return update_assistant_message(data, &d.turn_id, |mut message| {
                    message.parts.retain(|part| !matches!(part, EveMessagePart::DynamicTool(tool)
                        if tool.tool_call_id == d.result.call_id() && tool.parent_call_id.as_deref() == d.result.parent_call_id()));
                    message
                });
            }
            let descriptor = normalize_action_result(&d.result);
            let call_id = d.result.call_id().to_string();
            let existing =
                find_tool_observation(&data, d.result.parent_call_id(), &call_id).cloned();
            let denied = d
                .error
                .as_ref()
                .is_some_and(|e| e.code == "TOOL_EXECUTION_DENIED");
            let failed = d.status == adam_protocol::message::ActionResultStatus::Failed && !denied;
            let approval_id = existing
                .as_ref()
                .and_then(|e| e.approval())
                .map(|a| a.id.clone())
                .unwrap_or_else(|| call_id.clone());
            let tool_metadata = merge_tool_metadata(
                existing.as_ref().and_then(|e| e.tool_metadata.as_ref()),
                create_tool_metadata(&descriptor, None),
            );
            let input = existing.as_ref().and_then(|e| e.input().cloned());
            let tool_name = existing
                .as_ref()
                .map(|e| e.tool_name.clone())
                .unwrap_or_else(|| descriptor.tool_name.clone());

            let state = if denied {
                ToolPartState::OutputDenied {
                    input: input.unwrap_or(serde_json::Value::Null),
                    approval: ToolApproval {
                        approved: Some(false),
                        id: approval_id,
                        reason: d.error.as_ref().map(|e| e.message.clone()),
                        is_automatic: None,
                    },
                }
            } else if failed {
                ToolPartState::OutputError {
                    input,
                    approval: approved_approval(existing.as_ref()),
                    error_text: d
                        .error
                        .as_ref()
                        .map(|e| {
                            if e.code == "MODEL_CALL_ATTEMPT_ABANDONED" {
                                "The model attempt ended without a confirmed outcome for this call."
                                    .into()
                            } else {
                                e.message.clone()
                            }
                        })
                        .unwrap_or_else(|| stringify_unknown(d.result.output())),
                }
            } else {
                ToolPartState::OutputAvailable {
                    input,
                    output: d.result.output().clone(),
                    approval: approved_approval(existing.as_ref()),
                    partial: false,
                }
            };
            let next = EveDynamicToolPart {
                parent_call_id: d.result.parent_call_id().map(str::to_string),
                step_index: Some(d.step_index),
                tool_call_id: call_id.clone(),
                tool_metadata: Some(tool_metadata),
                tool_name,
                state,
            };

            if existing.is_some() {
                update_tool_part(data, &call_id, next)
            } else {
                update_assistant_message(data, &d.turn_id, |m| {
                    let message = ensure_step_start_part(m, d.step_index);
                    upsert_part(message, EveMessagePart::DynamicTool(next))
                })
            }
        }
        StreamEventBody::ActionPartial(d) => {
            let call_id = d.result.call_id.clone();
            let existing =
                find_tool_observation(&data, d.result.parent_call_id.as_deref(), &call_id).cloned();
            if existing
                .as_ref()
                .is_some_and(EveDynamicToolPart::is_settled)
            {
                return data;
            }
            let descriptor = normalize_action_result(
                &adam_protocol::action_types::RuntimeActionResult::ToolResult(d.result.clone()),
            );
            let tool_name = existing
                .as_ref()
                .map(|e| e.tool_name.clone())
                .unwrap_or_else(|| descriptor.tool_name.clone());
            let next = EveDynamicToolPart {
                parent_call_id: d.result.parent_call_id.clone(),
                step_index: Some(d.step_index),
                tool_call_id: call_id.clone(),
                tool_metadata: Some(merge_tool_metadata(
                    existing.as_ref().and_then(|e| e.tool_metadata.as_ref()),
                    create_tool_metadata(&descriptor, None),
                )),
                tool_name,
                state: ToolPartState::OutputAvailable {
                    input: existing.as_ref().and_then(|e| e.input().cloned()),
                    output: d.result.output.clone(),
                    approval: approved_approval(existing.as_ref()),
                    partial: true,
                },
            };
            if existing.is_some() {
                update_tool_part(data, &call_id, next)
            } else {
                update_assistant_message(data, &d.turn_id, |m| {
                    let message = ensure_step_start_part(m, d.step_index);
                    upsert_part(message, EveMessagePart::DynamicTool(next))
                })
            }
        }
        StreamEventBody::AuthorizationRequired(d) => {
            update_assistant_message(data, &d.turn_id, |m| {
                let message = ensure_step_start_part(m, d.step_index);
                upsert_part(
                    message,
                    EveMessagePart::Authorization(
                        crate::authorization_message_parts::create_authorization_required_part(d),
                    ),
                )
            })
        }
        StreamEventBody::AuthorizationCompleted(d) => complete_authorization(data, d),
        StreamEventBody::MessageAppended(d) => update_assistant_message(data, &d.turn_id, |m| {
            let message = ensure_step_start_part(m, d.step_index);
            message_run_parts::append(
                message,
                RunAppend {
                    delta: d.message_delta.clone(),
                    step_index: d.step_index,
                    kind: RunPartKind::Text,
                },
            )
        }),
        StreamEventBody::MessageCompleted(d) => {
            update_assistant_message(data, &d.turn_id, |m| match &d.message {
                None => remove_text_part(m, d.step_index),
                Some(text) => {
                    let message = ensure_step_start_part(m, d.step_index);
                    message_run_parts::upsert(
                        message,
                        RunUpsert {
                            text: text.clone(),
                            step_index: d.step_index,
                            kind: RunPartKind::Text,
                            state: RunState::Done,
                        },
                    )
                }
            })
        }
        StreamEventBody::ResultCompleted(d) => {
            update_assistant_metadata(data, &d.turn_id, |meta| {
                meta.result = Some(d.result.clone());
            })
        }
        StreamEventBody::TurnCompleted(d) => update_assistant_message(data, &d.turn_id, |mut m| {
            m.metadata.status = Some(MessageStatus::Complete);
            m.parts = remove_unsettled_tool_parts(m.parts, &prior_work, &d.turn_id);
            m
        }),
        StreamEventBody::TurnCancelled(d) => update_assistant_message(data, &d.turn_id, |mut m| {
            m.metadata.status = Some(MessageStatus::Complete);
            m.parts = m
                .parts
                .into_iter()
                .map(|part| match part {
                    EveMessagePart::Text {
                        text,
                        state: Some(RunState::Streaming),
                        step_index,
                    } => EveMessagePart::Text {
                        text,
                        state: Some(RunState::Done),
                        step_index,
                    },
                    EveMessagePart::Reasoning {
                        text,
                        state: Some(RunState::Streaming),
                        step_index,
                    } => EveMessagePart::Reasoning {
                        text,
                        state: Some(RunState::Done),
                        step_index,
                    },
                    other => other,
                })
                .collect();
            m.parts = remove_unsettled_tool_parts(m.parts, &prior_work, &d.turn_id);
            m
        }),
        StreamEventBody::TurnFailed(d) => remove_streaming_tool_parts_for_turn(data, &d.turn_id),
        StreamEventBody::SessionFailed(_) => {
            for message in &mut data.messages {
                if let Some(turn) = message.metadata.turn_id.as_deref() {
                    message.parts = remove_unsettled_tool_parts(
                        std::mem::take(&mut message.parts),
                        &prior_work,
                        turn,
                    );
                }
            }
            data
        }
        _ => data,
    }
}

pub(crate) fn find_task_tool<'a>(
    data: &'a EveMessageData,
    turn: &str,
    parent: Option<&str>,
    call: &str,
) -> Option<&'a EveDynamicToolPart> {
    data.messages
        .iter()
        .filter(|message| message.metadata.turn_id.as_deref() == Some(turn))
        .flat_map(|message| &message.parts)
        .find_map(|part| match part {
            EveMessagePart::DynamicTool(tool)
                if tool.tool_call_id == call && tool.parent_call_id.as_deref() == parent =>
            {
                Some(tool)
            }
            _ => None,
        })
}

fn reduce_task_result(
    data: EveMessageData,
    result: &adam_protocol::ActionResultData,
) -> EveMessageData {
    let task = result.task.as_ref().expect("typed task result");
    let existing = find_task_tool(&data, &result.turn_id, None, result.result.call_id()).cloned();
    let descriptor = normalize_action_result(&result.result);
    let mut metadata = create_tool_metadata(&descriptor, None);
    metadata.eve.as_mut().expect("tool metadata").task_id = Some(task.task_id.clone());
    let metadata = merge_tool_metadata(
        existing
            .as_ref()
            .and_then(|tool| tool.tool_metadata.as_ref()),
        metadata,
    );
    let input = existing.as_ref().and_then(|tool| tool.input().cloned());
    let state = if task.phase == adam_protocol::TaskCallPhase::Receipt {
        existing
            .as_ref()
            .filter(|tool| !tool.is_settled())
            .map(|tool| tool.state.clone())
            .unwrap_or(ToolPartState::InputAvailable {
                input: input.unwrap_or(serde_json::Value::Null),
            })
    } else if result.status == adam_protocol::ActionResultStatus::Completed {
        ToolPartState::OutputAvailable {
            input,
            output: result.result.output().clone(),
            approval: approved_approval(existing.as_ref()),
            partial: false,
        }
    } else {
        ToolPartState::OutputError {
            input,
            error_text: result
                .error
                .as_ref()
                .map(|error| error.message.clone())
                .unwrap_or_else(|| stringify_unknown(result.result.output())),
            approval: approved_approval(existing.as_ref()),
        }
    };
    let next = EveDynamicToolPart {
        parent_call_id: None,
        step_index: Some(result.step_index),
        tool_call_id: result.result.call_id().into(),
        tool_metadata: Some(metadata),
        tool_name: existing
            .as_ref()
            .map(|tool| tool.tool_name.clone())
            .unwrap_or(descriptor.tool_name),
        state,
    };
    update_assistant_message(data, &result.turn_id, |message| {
        upsert_part(
            ensure_step_start_part(message, result.step_index),
            EveMessagePart::DynamicTool(next),
        )
    })
}

pub(crate) fn remove_unsettled_tool_parts(
    parts: Vec<EveMessagePart>,
    work: &crate::message_reducer_types::CallWork,
    turn: &str,
) -> Vec<EveMessagePart> {
    parts
        .into_iter()
        .filter(|part| !matches!(part, EveMessagePart::DynamicTool(t)
            if matches!(t.state, ToolPartState::InputStreaming { .. }) && !work.live(turn, t.parent_call_id.as_deref(), &t.tool_call_id)
                || matches!(t.state, ToolPartState::InputAvailable { .. }) && work.unresolved(turn, t.parent_call_id.as_deref(), &t.tool_call_id)))
        .collect()
}

fn respond_to_input_request(data: EveMessageData, response: &InputResponse) -> EveMessageData {
    let Some(existing) = find_tool_part_by_approval_id(&data, &response.request_id).cloned() else {
        return data;
    };
    let approval = ToolApproval {
        id: response.request_id.clone(),
        approved: None,
        reason: response.text.clone(),
        is_automatic: None,
    };
    let tool_metadata = merge_tool_metadata(
        existing.tool_metadata.as_ref(),
        crate::message_reducer_types::EveMessageToolMetadata {
            eve: Some(crate::message_reducer_types::EveToolMetadataInner {
                task_id: None,
                input_request: None,
                input_response: Some(response.clone()),
                kind: existing
                    .tool_metadata
                    .as_ref()
                    .and_then(|m| m.eve.as_ref())
                    .map(|e| e.kind)
                    .unwrap_or(crate::message_reducer_types::ToolMetadataKind::Unknown),
                name: existing
                    .tool_metadata
                    .as_ref()
                    .and_then(|m| m.eve.as_ref())
                    .map(|e| e.name.clone())
                    .unwrap_or_else(|| existing.tool_name.clone()),
            }),
        },
    );
    let next = EveDynamicToolPart {
        tool_metadata: Some(tool_metadata),
        state: ToolPartState::ApprovalResponded {
            input: existing.input().cloned().unwrap_or(serde_json::Value::Null),
            approval,
        },
        ..existing.clone()
    };
    update_tool_part(data, &existing.tool_call_id, next)
}

fn resolve_input_request(data: EveMessageData, resolution: &InputResolution) -> EveMessageData {
    if let Some(response) = &resolution.response {
        return respond_to_input_request(data, response);
    }
    let Some(existing) = find_tool_part_by_approval_id(&data, &resolution.request_id).cloned()
    else {
        return data;
    };
    if existing.is_settled()
        && existing
            .tool_metadata
            .as_ref()
            .and_then(|metadata| metadata.eve.as_ref())
            .and_then(|metadata| metadata.task_id.as_ref())
            .is_some()
    {
        return data;
    }

    let output = serde_json::json!({ "status": outcome_str(resolution.outcome) });
    let next = EveDynamicToolPart {
        state: ToolPartState::OutputAvailable {
            input: existing.input().cloned(),
            output,
            approval: None,
            partial: false,
        },
        ..existing.clone()
    };
    update_tool_part(data, &existing.tool_call_id, next)
}

fn outcome_str(outcome: adam_protocol::message::InputResolutionOutcome) -> &'static str {
    use adam_protocol::message::InputResolutionOutcome::*;
    match outcome {
        Answered => "answered",
        Approved => "approved",
        Denied => "denied",
        Ignored => "ignored",
        Invalid => "invalid",
    }
}

fn update_assistant_message(
    data: EveMessageData,
    turn_id: &str,
    update: impl FnOnce(EveMessage) -> EveMessage,
) -> EveMessageData {
    let existing = data
        .messages
        .iter()
        .find(|m| {
            m.role == MessageRole::Assistant && m.metadata.turn_id.as_deref() == Some(turn_id)
        })
        .cloned();
    let message = existing.unwrap_or_else(|| create_assistant_message(turn_id));
    upsert_message(data, update(message))
}

fn update_assistant_metadata(
    data: EveMessageData,
    turn_id: &str,
    patch: impl FnOnce(&mut EveMessageMetadata),
) -> EveMessageData {
    update_assistant_message(data, turn_id, |mut m| {
        patch(&mut m.metadata);
        m
    })
}

fn create_assistant_message(turn_id: &str) -> EveMessage {
    EveMessage {
        id: format!("{turn_id}:assistant"),
        metadata: EveMessageMetadata {
            status: Some(MessageStatus::Streaming),
            turn_id: Some(turn_id.to_string()),
            ..Default::default()
        },
        parts: Vec::new(),
        role: MessageRole::Assistant,
    }
}

fn ensure_step_start_part(mut message: EveMessage, step_index: u64) -> EveMessage {
    let step_start_count = message
        .parts
        .iter()
        .filter(|p| matches!(p, EveMessagePart::StepStart))
        .count() as u64;
    if step_start_count > step_index {
        return message;
    }
    let missing = step_index - step_start_count + 1;
    for _ in 0..missing {
        message.parts.push(EveMessagePart::StepStart);
    }
    message
}

fn upsert_part(mut message: EveMessage, next: EveMessagePart) -> EveMessage {
    let key = part_identity(&next);
    let index = message
        .parts
        .iter()
        .position(|part| part_identity(part) == key);
    let status = match &next {
        EveMessagePart::Text {
            state: Some(RunState::Done),
            ..
        } => Some(MessageStatus::Complete),
        _ => Some(MessageStatus::Streaming),
    };
    match index {
        Some(i) => message.parts[i] = next,
        None => message.parts.push(next),
    }
    message.metadata = EveMessageMetadata {
        status,
        ..message.metadata
    };
    message
}

fn remove_text_part(mut message: EveMessage, step_index: u64) -> EveMessage {
    let before = message.parts.len();
    message.parts.retain(|part| !matches!(part, EveMessagePart::Text { step_index: si, .. } if si.unwrap_or(0) == step_index));
    if message.parts.len() == before {
        return message;
    }
    message.metadata.status = Some(MessageStatus::Complete);
    message
}

fn update_tool_part(
    data: EveMessageData,
    tool_call_id: &str,
    next: EveDynamicToolPart,
) -> EveMessageData {
    let Some(message) = data
        .messages
        .iter()
        .find(|m| m.role == MessageRole::Assistant && m.parts.iter().any(|p| matches!(p, EveMessagePart::DynamicTool(t) if t.tool_call_id == tool_call_id && t.parent_call_id == next.parent_call_id)))
        .cloned()
    else {
        return data;
    };
    upsert_message(
        data,
        upsert_part(message, EveMessagePart::DynamicTool(next)),
    )
}

fn complete_authorization(
    data: EveMessageData,
    event: &AuthorizationCompletedData,
) -> EveMessageData {
    let existing = find_pending_authorization_part(&data, event).cloned();
    let next = crate::authorization_message_parts::create_authorization_completed_part(
        event,
        existing.as_ref(),
    );

    if let Some(existing) = existing {
        return update_authorization_part(data, &existing, next);
    }
    update_assistant_message(data, &event.turn_id, |m| {
        let message = ensure_step_start_part(m, event.step_index);
        upsert_part(message, EveMessagePart::Authorization(next))
    })
}

fn update_authorization_part(
    data: EveMessageData,
    existing: &EveAuthorizationPart,
    next: EveAuthorizationPart,
) -> EveMessageData {
    let Some(message) = data
        .messages
        .iter()
        .find(|m| {
            m.role == MessageRole::Assistant
                && m.parts
                    .iter()
                    .any(|p| matches!(p, EveMessagePart::Authorization(a) if a == existing))
        })
        .cloned()
    else {
        return data;
    };
    upsert_message(
        data,
        upsert_part(message, EveMessagePart::Authorization(next)),
    )
}

fn find_tool_part<'a>(
    data: &'a EveMessageData,
    tool_call_id: &str,
) -> Option<&'a EveDynamicToolPart> {
    find_tool_observation(data, None, tool_call_id)
}

fn find_tool_observation<'a>(
    data: &'a EveMessageData,
    parent_call_id: Option<&str>,
    tool_call_id: &str,
) -> Option<&'a EveDynamicToolPart> {
    data.messages
        .iter()
        .flat_map(|message| &message.parts)
        .find_map(|part| match part {
            EveMessagePart::DynamicTool(tool)
                if tool.tool_call_id == tool_call_id
                    && tool.parent_call_id.as_deref() == parent_call_id =>
            {
                Some(tool)
            }
            _ => None,
        })
}

fn find_tool_part_by_approval_id<'a>(
    data: &'a EveMessageData,
    approval_id: &str,
) -> Option<&'a EveDynamicToolPart> {
    data.messages
        .iter()
        .flat_map(|m| &m.parts)
        .find_map(|part| match part {
            EveMessagePart::DynamicTool(t) if t.approval().is_some_and(|a| a.id == approval_id) => {
                Some(t)
            }
            _ => None,
        })
}

fn find_pending_authorization_part<'a>(
    data: &'a EveMessageData,
    event: &AuthorizationCompletedData,
) -> Option<&'a EveAuthorizationPart> {
    for message in data.messages.iter().rev() {
        if message.role != MessageRole::Assistant {
            continue;
        }
        for part in message.parts.iter().rev() {
            if let EveMessagePart::Authorization(a) = part
                && matches!(a.state, AuthorizationPartState::Required)
                && a.name == event.name
                && a.attempt_id == event.attempt_id
                && a.sequence == event.sequence
                && a.turn_id == event.turn_id
            {
                return Some(a);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    mod abandoned_calls;
    mod authorization_attempts;
    use super::*;
    use adam_protocol::message::{
        MessageAppendedData, MessageCompletedData, StreamEvent, TurnStartedData,
    };

    fn meta() -> Option<adam_protocol::message::EventMeta> {
        Some(adam_protocol::message::EventMeta {
            at: "2026-01-01T00:00:00Z".into(),
            id: None,
            delivery_ids: None,
        })
    }

    fn server(body: StreamEventBody) -> EveAgentReducerEvent {
        EveAgentReducerEvent::Server(StreamEvent { body, meta: meta() })
    }

    #[test]
    fn streams_assistant_text_deltas_into_one_growing_part() {
        let reducer = default_message_reducer();
        let mut data = reducer.initial();
        data = reducer.reduce(
            data,
            &server(StreamEventBody::TurnStarted(TurnStartedData {
                sequence: 1,
                turn_id: "t1".into(),
                trace: None,
            })),
        );
        data = reducer.reduce(
            data,
            &server(StreamEventBody::MessageAppended(MessageAppendedData {
                message_delta: "Hel".into(),
                sequence: 2,
                step_index: 0,
                turn_id: "t1".into(),
            })),
        );
        data = reducer.reduce(
            data,
            &server(StreamEventBody::MessageAppended(MessageAppendedData {
                message_delta: "lo".into(),
                sequence: 3,
                step_index: 0,
                turn_id: "t1".into(),
            })),
        );
        let message = data
            .messages
            .iter()
            .find(|m| m.role == MessageRole::Assistant)
            .unwrap();
        let text_part = message.parts.iter().find_map(|p| match p {
            EveMessagePart::Text { text, state, .. } => Some((text.clone(), *state)),
            _ => None,
        });
        assert_eq!(
            text_part,
            Some(("Hello".to_string(), Some(RunState::Streaming)))
        );

        data = reducer.reduce(
            data,
            &server(StreamEventBody::MessageCompleted(MessageCompletedData {
                finish_reason: adam_protocol::message::AssistantStepFinishReason::Stop,
                message: Some("Hello".into()),
                sequence: 4,
                step_index: 0,
                turn_id: "t1".into(),
            })),
        );
        let message = data
            .messages
            .iter()
            .find(|m| m.role == MessageRole::Assistant)
            .unwrap();
        assert_eq!(message.metadata.status, Some(MessageStatus::Complete));
    }

    #[test]
    fn folds_a_full_tool_call_lifecycle_into_one_dynamic_tool_part() {
        let reducer = default_message_reducer();
        let mut data = reducer.initial();
        let action = adam_protocol::action_types::RuntimeActionRequest::ToolCall {
            parent_call_id: None,
            call_id: "call_1".into(),
            input: serde_json::Map::new(),
            tool_name: "bash".into(),
        };
        data = reducer.reduce(
            data,
            &server(StreamEventBody::ActionsRequested(
                adam_protocol::message::ActionsRequestedData {
                    actions: vec![action],
                    presentation: None,
                    sequence: 1,
                    step_index: 0,
                    turn_id: "t1".into(),
                },
            )),
        );
        let tool_part = |data: &EveMessageData| {
            data.messages
                .iter()
                .flat_map(|m| &m.parts)
                .find_map(|p| match p {
                    EveMessagePart::DynamicTool(t) if t.tool_call_id == "call_1" => Some(t.clone()),
                    _ => None,
                })
                .unwrap()
        };
        assert!(matches!(
            tool_part(&data).state,
            ToolPartState::InputAvailable { .. }
        ));

        data = reducer.reduce(
            data,
            &server(StreamEventBody::ActionResult(
                adam_protocol::message::ActionResultData {
                    task: None,
                    error: None,
                    presentation: None,
                    result: adam_protocol::action_types::RuntimeActionResult::ToolResult(
                        adam_protocol::action_types::ToolResultActionResult {
                            parent_call_id: None,
                            call_id: "call_1".into(),
                            is_error: None,
                            kind: Default::default(),
                            output: serde_json::json!("done"),
                            tool_name: "bash".into(),
                        },
                    ),
                    sequence: 2,
                    status: adam_protocol::message::ActionResultStatus::Completed,
                    step_index: 0,
                    turn_id: "t1".into(),
                },
            )),
        );
        let part = tool_part(&data);
        assert!(matches!(
            part.state,
            ToolPartState::OutputAvailable { partial: false, .. }
        ));
    }

    #[test]
    fn optimistic_submission_is_removed_once_the_server_confirms_the_message() {
        let reducer = default_message_reducer();
        let mut data = reducer.initial();
        data = reducer.reduce(
            data,
            &EveAgentReducerEvent::ClientMessageSubmitted(
                crate::reducer::ClientMessageSubmittedEvent {
                    created_at: 0,
                    message: "hi".into(),
                    submission_id: "sub_1".into(),
                },
            ),
        );
        assert_eq!(data.messages.len(), 1);
        assert!(data.messages[0].metadata.optimistic);
    }
}

#[cfg(test)]
#[path = "message_reducer_eve_ports.rs"]
mod eve_ports;

#[cfg(test)]
mod task_lifecycle_tests {
    use super::*;
    use adam_protocol::*;
    use serde_json::json;

    fn event(value: serde_json::Value) -> EveAgentReducerEvent {
        EveAgentReducerEvent::Server(serde_json::from_value(value).unwrap())
    }
    fn requested(turn: &str) -> EveAgentReducerEvent {
        event(
            json!({"type":"actions.requested","data":{"actions":[{"kind":"tool-call","callId":"call","toolName":"research","input":{"topic":"notes"}}],"turnId":turn,"stepIndex":2,"sequence":3}}),
        )
    }
    fn result(turn: &str, phase: &str, status: &str) -> EveAgentReducerEvent {
        event(json!({"type":"action.result","data":{
            "task":{"kind":"tool","sessionId":"session","turnId":turn,"callId":"call","taskId":"task","ownerTurnId":"canonical-turn","ownerCallId":"canonical-call","phase":phase},
            "result":{"kind":"tool-result","callId":"call","toolName":"research","output":if phase=="receipt" {json!({"status":"working","taskId":"untrusted-output"})} else {json!({"answer":42})}},
            "error":if status=="failed" {json!({"code":"ACTION_RESULT_FAILED","message":"Task failed or cancelled."})} else {serde_json::Value::Null},
            "turnId":turn,"stepIndex":2,"sequence":4,"status":status}}))
    }
    fn part(data: &EveMessageData, turn: &str) -> EveDynamicToolPart {
        find_task_tool(data, turn, None, "call").unwrap().clone()
    }
    #[test]
    fn task_receipt_stays_running_and_first_outcome_survives_late_receipts_and_requests() {
        for status in ["completed", "failed"] {
            for late in [false, true] {
                let reducer = DefaultMessageReducer;
                let mut data = reducer.reduce(reducer.initial(), &requested("turn"));
                if !late {
                    data = reducer.reduce(data, &result("turn", "receipt", "completed"));
                    assert!(matches!(
                        part(&data, "turn").state,
                        ToolPartState::InputAvailable { .. }
                    ));
                    assert_eq!(
                        part(&data, "turn")
                            .tool_metadata
                            .unwrap()
                            .eve
                            .unwrap()
                            .task_id
                            .as_deref(),
                        Some("task")
                    );
                    data = reducer.reduce(
                        data,
                        &event(
                            json!({"type":"turn.completed","data":{"turnId":"turn","sequence":5}}),
                        ),
                    );
                    assert!(!part(&data, "turn").is_settled());
                }
                data = reducer.reduce(data, &result("turn", "outcome", status));
                let settled = part(&data, "turn");
                assert!(settled.is_settled());
                assert_eq!(
                    matches!(settled.state, ToolPartState::OutputError { .. }),
                    status == "failed"
                );
                data = reducer.reduce(data, &result("turn", "receipt", "completed"));
                data = reducer.reduce(
                    data,
                    &result(
                        "turn",
                        "outcome",
                        if status == "failed" {
                            "completed"
                        } else {
                            "failed"
                        },
                    ),
                );
                data = reducer.reduce(data, &requested("turn"));
                assert_eq!(part(&data, "turn"), settled);
            }
        }
    }
    #[test]
    fn task_result_cannot_join_an_unrelated_owner_or_another_turns_reused_call_id() {
        let reducer = DefaultMessageReducer;
        let mut data = reducer.reduce(reducer.initial(), &requested("A"));
        data = reducer.reduce(data, &result("A", "receipt", "completed"));
        data = reducer.reduce(data, &requested("B"));
        let other = part(&data, "B");
        let mut foreign = result("A", "outcome", "failed");
        if let EveAgentReducerEvent::Server(event) = &mut foreign {
            if let StreamEventBody::ActionResult(result) = &mut event.body {
                result.task.as_mut().unwrap().task_id = "foreign".into();
            }
        }
        data = reducer.reduce(data, &foreign);
        assert!(!part(&data, "A").is_settled());
        data = reducer.reduce(data, &result("A", "outcome", "completed"));
        assert!(part(&data, "A").is_settled());
        assert_eq!(part(&data, "B"), other);
    }
    #[test]
    fn ordinary_output_named_like_a_task_does_not_gain_task_identity() {
        let reducer = DefaultMessageReducer;
        let data = reducer.reduce(reducer.initial(), &requested("turn"));
        let mut receipt = result("turn", "receipt", "completed");
        if let EveAgentReducerEvent::Server(event) = &mut receipt {
            if let StreamEventBody::ActionResult(result) = &mut event.body {
                result.task = None;
            }
        }
        let data = reducer.reduce(data, &receipt);
        let tool = part(&data, "turn");
        assert!(tool.is_settled());
        assert!(tool.tool_metadata.unwrap().eve.unwrap().task_id.is_none());
    }
}
