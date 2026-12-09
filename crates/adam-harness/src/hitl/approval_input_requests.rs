//! `harness/hitl/approval-input-requests.ts`.

use crate::session_history::SessionHistory;
use std::collections::HashSet;

use adam_protocol::{
    InputRequest, InputRequestKind, InputResponse, JsonValue, ModelMessage, ToolContentPart,
    ToolResultActionResult, ToolResultOutput,
};
use serde_json::json;

use crate::error::{HarnessError, HarnessResult};
use crate::hitl::pending_input_resolution::{
    FinishResolvedInput, InputDomainResolverInput, ResolutionOutcome, ResolvePendingInputResult,
    ResolvedInputActionBatch, append_resolved_batch_transcript, compact_step_input_plain,
    finish_resolved_input, responses_for_batches,
};
use crate::hitl::question_input_requests::{
    build_question_tool_response_part, find_answered_question_batches, resolve_question_batches,
};
use crate::input_request_class::is_approval_request;
use crate::input_request_resolution::{
    TOOL_EXECUTION_DENIED_MESSAGE, build_resolved_input_batch, resolve_approval_outcome,
};
use crate::pending_input_batches::{
    PendingInputBatch, get_pending_input_batches, queue_deferred_step_input,
    remove_pending_input_batches, set_pending_input_batches,
};
use crate::types::{HarnessSession, StepInput};

pub const APPROVED_TOOLS_KEY: &str = "eve.runtime.hitl.approvedTools";
const TOOL_EXECUTION_DENIED_CODE: &str = "TOOL_EXECUTION_DENIED";

/// Computes the approval key for one request (`resolveApprovalKey`).
pub type ResolveApprovalKeyFn<'a> = &'a dyn Fn(&InputRequest) -> Option<String>;

/// Withdraw unanswered approvals while preserving answered siblings and their withheld history.
pub(crate) fn retire_unanswered_approvals(
    session: &HarnessSession,
    history: &SessionHistory,
    responses: &[InputResponse],
) -> Option<ResolvePendingInputResult> {
    let mut result = ResolvePendingInputResult::simple(
        ResolutionOutcome::Continue,
        history.clone(),
        session.clone(),
    );
    let mut remaining = Vec::new();
    let mut retired_any = false;
    for batch in get_pending_input_batches(session.state.as_ref()) {
        let (retired, requests): (Vec<_>, Vec<_>) =
            batch.requests.iter().cloned().partition(|request| {
                is_approval_request(request)
                    && !responses
                        .iter()
                        .any(|response| response.request_id == request.request_id)
            });
        if retired.is_empty() {
            remaining.push(batch);
            continue;
        }
        retired_any = true;
        let withdrawn = PendingInputBatch {
            requests: retired,
            ..batch.clone()
        };
        result
            .rejected_actions
            .extend(build_rejected_action_batch(&withdrawn, &[]));
        result.resolved_inputs.extend(build_resolved_input_batch(
            withdrawn.event.as_ref(),
            &withdrawn.requests,
            &[],
        ));
        let parts = withdrawn
            .requests
            .iter()
            .flat_map(|request| build_approval_tool_response_parts(request, None))
            // Withdrawal has no human response. A synthetic approval response would trigger
            // approval-tail replay and defer steering until after the next model call.
            .filter(|part| matches!(part, ToolContentPart::ToolResult { .. }))
            .collect();
        if requests.is_empty() {
            append_resolved_batch_transcript(&mut result.messages, &batch, parts);
        } else {
            let mut retained = PendingInputBatch { requests, ..batch };
            retained.turn_tools.retain(|call, _| {
                retained
                    .requests
                    .iter()
                    .any(|request| &request.action.call_id == call)
            });
            retained.response_messages.push(ModelMessage::Tool {
                content: parts,
                provider_options: None,
            });
            retained.approval_memory.retain(|id, _| {
                retained
                    .requests
                    .iter()
                    .any(|request| &request.request_id == id)
            });
            if let Some(ids) = &mut retained.response_auth_required_request_ids {
                ids.retain(|id| {
                    retained
                        .requests
                        .iter()
                        .any(|request| &request.request_id == id)
                });
            }
            remaining.push(retained);
        }
    }
    if !retired_any {
        return None;
    }
    result.session = set_pending_input_batches(session, remaining);
    Some(result)
}

/// Withdraws definitively unavailable calls without treating the withdrawal as human consent.
pub(crate) fn retire_unavailable_approvals(
    session: &HarnessSession,
    history: &[ModelMessage],
    request_ids: &[String],
) -> ResolvePendingInputResult {
    let mut result = ResolvePendingInputResult::simple(
        ResolutionOutcome::Continue,
        history.to_vec(),
        session.clone(),
    );
    let mut remaining = Vec::new();
    for batch in get_pending_input_batches(session.state.as_ref()) {
        let (retired, requests): (Vec<_>, Vec<_>) =
            batch.requests.iter().cloned().partition(|request| {
                is_approval_request(request) && request_ids.contains(&request.request_id)
            });
        if retired.is_empty() {
            remaining.push(batch);
            continue;
        }
        let mut parts = Vec::new();
        let mut results = Vec::new();
        for request in &retired {
            parts.push(ToolContentPart::ToolResult {
                tool_call_id: request.action.call_id.clone(),
                tool_name: request.action.tool_name.clone(),
                output: ToolResultOutput::ErrorText {
                    value: crate::input_request_resolution::TOOL_UNAVAILABLE_MESSAGE.into(),
                },
                provider_options: None,
            });
            results.push(ToolResultActionResult {
                parent_call_id: None,
                call_id: request.action.call_id.clone(),
                is_error: Some(true),
                kind: Default::default(),
                output: json!({"code":"TOOL_UNAVAILABLE","message":crate::input_request_resolution::TOOL_UNAVAILABLE_MESSAGE,"tool":{"result":"not_run"}}),
                tool_name: request.action.tool_name.clone(),
            });
        }
        if let Some(event) = &batch.event {
            result.rejected_actions.push(ResolvedInputActionBatch {
                event: event.clone(),
                results,
            });
            result
                .resolved_inputs
                .extend(build_resolved_input_batch(Some(event), &retired, &[]));
        }
        if requests.is_empty() {
            append_resolved_batch_transcript(&mut result.messages, &batch, parts);
        } else {
            let mut retained = PendingInputBatch { requests, ..batch };
            retained.turn_tools.retain(|call, _| {
                retained
                    .requests
                    .iter()
                    .any(|request| &request.action.call_id == call)
            });
            retained.approval_memory.retain(|id, _| {
                retained
                    .requests
                    .iter()
                    .any(|request| &request.request_id == id)
            });
            if let Some(ids) = &mut retained.response_auth_required_request_ids {
                ids.retain(|id| {
                    retained
                        .requests
                        .iter()
                        .any(|request| &request.request_id == id)
                });
            }
            retained.response_messages.push(ModelMessage::Tool {
                content: parts,
                provider_options: None,
            });
            remaining.push(retained);
        }
    }
    result.session = set_pending_input_batches(session, remaining);
    result
}

pub fn has_answered_approval_batch(
    batches: &[PendingInputBatch],
    responses: &[InputResponse],
) -> bool {
    let response_ids: HashSet<&str> = responses.iter().map(|r| r.request_id.as_str()).collect();
    batches.iter().any(|batch| {
        batch.requests.iter().all(|request| {
            !is_approval_request(request) || response_ids.contains(request.request_id.as_str())
        })
    })
}

pub fn resolve_approval_input_batches(
    input: InputDomainResolverInput<'_>,
    approval_batches: &[PendingInputBatch],
    question_batches: &[PendingInputBatch],
    resolve_approval_key: Option<ResolveApprovalKeyFn<'_>>,
) -> HarnessResult<ResolvePendingInputResult> {
    let remembered_session =
        crate::approval_memory::remember_decisions(input.session, input.responses);
    let input = InputDomainResolverInput {
        session: &remembered_session,
        ..input
    };
    let response_ids: HashSet<&str> = input
        .responses
        .iter()
        .map(|r| r.request_id.as_str())
        .collect();
    let answered_approval: Vec<&PendingInputBatch> = approval_batches
        .iter()
        .filter(|batch| {
            batch.requests.iter().all(|request| {
                !is_approval_request(request) || response_ids.contains(request.request_id.as_str())
            })
        })
        .collect();
    let answered_question = find_answered_question_batches(question_batches, input.responses);
    let mut resolved_batches: Vec<PendingInputBatch> = input
        .batches
        .iter()
        .filter(|batch| answered_approval.contains(batch) || answered_question.contains(batch))
        .cloned()
        .collect();
    if let Some(first_approval_index) = resolved_batches
        .iter()
        .position(|batch| batch.requests.iter().any(is_approval_request))
    {
        // Anything after this batch would hide its approval response from the tail-tool-message
        // scan. Its responses replay on the next step.
        resolved_batches.truncate(first_approval_index + 1);
    }
    let open_batches: Vec<&PendingInputBatch> = input
        .batches
        .iter()
        .filter(|batch| !resolved_batches.contains(batch))
        .collect();
    let leftover_responses = responses_for_batches(input.responses, &open_batches);

    if resolved_batches.is_empty() {
        let message = input
            .resolved_step_input
            .and_then(|r| r.input.message.as_ref());
        if message.is_none() {
            return Ok(ResolvePendingInputResult::simple(
                ResolutionOutcome::Unresolved,
                input.base_history.clone(),
                queue_deferred_step_input(
                    input.session,
                    &compact_step_input_plain(input.resolved_step_input),
                ),
            ));
        }
        let session = if leftover_responses.is_empty() {
            input.session.clone()
        } else {
            let deferred = StepInput {
                session_delivery_carriers:
                    crate::hitl::pending_input_resolution::delivery_carriers_for_responses(
                        input.resolved_step_input,
                        &leftover_responses,
                        false,
                    ),
                input_responses: Some(leftover_responses),
                ..Default::default()
            };
            queue_deferred_step_input(input.session, &deferred)
        };
        let mut result = ResolvePendingInputResult::simple(
            ResolutionOutcome::Continue,
            input.base_history.clone(),
            session,
        );
        result.consumed_message = input
            .resolved_step_input
            .is_some_and(|r| r.message_consumed);
        return Ok(result);
    }

    let approval_batch = resolved_batches
        .iter()
        .find(|batch| batch.requests.iter().any(is_approval_request))
        .cloned();
    let question_only: Vec<PendingInputBatch> = resolved_batches
        .iter()
        .filter(|batch| Some(*batch) != approval_batch.as_ref())
        .cloned()
        .collect();
    let mut messages = input.base_history.clone();
    resolve_question_batches(&question_only, &mut messages, input.responses);
    let (session, rejected_actions) = match &approval_batch {
        None => (input.session.clone(), Vec::new()),
        Some(batch) => {
            let resolved = resolve_approval_batch(
                batch,
                &mut messages,
                resolve_approval_key,
                input.responses,
                input.session,
            )?;
            (resolved.session, resolved.rejected_actions)
        }
    };

    Ok(finish_resolved_input(FinishResolvedInput {
        defer_turn_input: approval_batch.is_some() || input.defer_turn_input,
        leftover_responses,
        limit_continuation: None,
        messages,
        rejected_actions,
        resolved_inputs: resolved_batches
            .iter()
            .filter_map(|batch| {
                build_resolved_input_batch(batch.event.as_ref(), &batch.requests, input.responses)
                    .map(|mut resolved| {
                        resolved.workflow_calls = batch.workflow_calls.clone();
                        resolved
                    })
            })
            .collect(),
        resolved_step_input: input.resolved_step_input.cloned(),
        session: remove_pending_input_batches(&session, &resolved_batches),
    }))
}

/// Recorded approval keys that have no matching request still pending.
pub fn get_approved_tools(
    session: &HarnessSession,
    resolve_approval_key: Option<ResolveApprovalKeyFn<'_>>,
) -> HashSet<String> {
    let mut approved = read_recorded_approved_tools(session);
    for batch in get_pending_input_batches(session.state.as_ref()) {
        for request in &batch.requests {
            if !is_approval_request(request) {
                continue;
            }
            let key = resolve_approval_key
                .and_then(|resolve| resolve(request))
                .unwrap_or_else(|| request.action.tool_name.clone());
            approved.remove(&key);
        }
    }
    approved
}

fn read_recorded_approved_tools(session: &HarnessSession) -> HashSet<String> {
    session
        .state_value(APPROVED_TOOLS_KEY)
        .and_then(JsonValue::as_array)
        .map(|entries| {
            entries
                .iter()
                .filter_map(JsonValue::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

struct ResolvedApprovalBatch {
    rejected_actions: Vec<ResolvedInputActionBatch>,
    session: HarnessSession,
}

fn resolve_approval_batch(
    batch: &PendingInputBatch,
    messages: &mut crate::session_history::SessionHistory,
    resolve_approval_key: Option<ResolveApprovalKeyFn<'_>>,
    responses: &[InputResponse],
    session: &HarnessSession,
) -> HarnessResult<ResolvedApprovalBatch> {
    let session = record_approved_tools(batch, resolve_approval_key, responses, session);
    let session = crate::approval_tool_bindings::retain(&session, batch, responses)?;
    let tool_parts = build_approval_batch_tool_response_parts(batch, responses)?;
    append_resolved_batch_transcript(messages, batch, tool_parts);
    let rejected = build_rejected_action_batch(batch, responses);
    Ok(ResolvedApprovalBatch {
        rejected_actions: rejected.into_iter().collect(),
        session,
    })
}

fn record_approved_tools(
    pending_batch: &PendingInputBatch,
    resolve_approval_key: Option<ResolveApprovalKeyFn<'_>>,
    responses: &[InputResponse],
    session: &HarnessSession,
) -> HarnessSession {
    let mut decisions = std::collections::BTreeMap::new();
    for request in pending_batch
        .requests
        .iter()
        .filter(|request| is_approval_request(request))
    {
        let Some(response) = responses
            .iter()
            .find(|response| response.request_id == request.request_id)
        else {
            continue;
        };
        let approved = match response.option_id.as_deref() {
            Some("approve") => true,
            Some("cancel" | "deny") => false,
            _ => continue,
        };
        let key = resolve_approval_key
            .and_then(|resolve| resolve(request))
            .unwrap_or_else(|| request.action.tool_name.clone());
        decisions
            .entry(key)
            .and_modify(|previous| *previous &= approved)
            .or_insert(approved);
    }
    if decisions.is_empty() {
        return session.clone();
    }
    let mut keys: Vec<String> = Vec::new();
    for key in read_recorded_approved_tools_ordered(session)
        .into_iter()
        .chain(
            decisions
                .iter()
                .filter(|(_, approved)| **approved)
                .map(|(key, _)| key.clone()),
        )
    {
        if decisions.get(&key) != Some(&false) && !keys.contains(&key) {
            keys.push(key);
        }
    }
    session.with_state_entry(APPROVED_TOOLS_KEY, json!(keys))
}

fn read_recorded_approved_tools_ordered(session: &HarnessSession) -> Vec<String> {
    session
        .state_value(APPROVED_TOOLS_KEY)
        .and_then(JsonValue::as_array)
        .map(|entries| {
            entries
                .iter()
                .filter_map(JsonValue::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

/// Cancelling an owner stops captured calls without claiming that a person denied them.
pub(crate) fn cancelled_call_results(
    batch: &PendingInputBatch,
) -> (Vec<ToolContentPart>, Option<ResolvedInputActionBatch>) {
    let reason = "The owning turn was cancelled before this call started.";
    let parts = batch
        .requests
        .iter()
        .map(|request| ToolContentPart::ToolResult {
            tool_call_id: request.action.call_id.clone(),
            tool_name: request.action.tool_name.clone(),
            output: ToolResultOutput::ErrorText {
                value: reason.into(),
            },
            provider_options: None,
        })
        .collect();
    let actions = batch.event.clone().map(|event| ResolvedInputActionBatch {
        event,
        results: batch.requests.iter().map(|request| ToolResultActionResult {
            parent_call_id: None,
            call_id: request.action.call_id.clone(),
            is_error: Some(true),
            kind: Default::default(),
            output: json!({"code":"TOOL_EXECUTION_CANCELLED","message":reason,"tool":{"result":"not_run"}}),
            tool_name: request.action.tool_name.clone(),
        }).collect(),
    });
    (parts, actions)
}

fn build_rejected_action_batch(
    batch: &PendingInputBatch,
    responses: &[InputResponse],
) -> Option<ResolvedInputActionBatch> {
    let event = batch.event.clone()?;
    let mut results = Vec::new();
    for request in &batch.requests {
        if !is_approval_request(request) {
            continue;
        }
        let outcome = resolve_approval_outcome(
            responses
                .iter()
                .find(|r| r.request_id == request.request_id),
        );
        if outcome.approved {
            continue;
        }
        results.push(ToolResultActionResult {
            parent_call_id: None,
            call_id: request.action.call_id.clone(),
            is_error: Some(true),
            kind: Default::default(),
            output: json!({
                "approval": { "requestId": request.request_id, "status": outcome.status },
                "code": TOOL_EXECUTION_DENIED_CODE,
                "message": outcome.reason.clone().unwrap_or_else(|| TOOL_EXECUTION_DENIED_MESSAGE.into()),
                "tool": { "result": "not_run" },
            }),
            tool_name: request.action.tool_name.clone(),
        });
    }
    (!results.is_empty()).then_some(ResolvedInputActionBatch { event, results })
}

fn build_approval_batch_tool_response_parts(
    batch: &PendingInputBatch,
    responses: &[InputResponse],
) -> HarnessResult<Vec<ToolContentPart>> {
    let mut parts = Vec::new();
    for request in &batch.requests {
        let response = responses
            .iter()
            .find(|r| r.request_id == request.request_id);
        match request.kind {
            InputRequestKind::ToolApproval => {
                parts.extend(build_approval_tool_response_parts(request, response))
            }
            InputRequestKind::Question => {
                parts.push(build_question_tool_response_part(request, response))
            }
            InputRequestKind::SessionLimit => {
                return Err(HarnessError::type_error(
                    "Session-limit pending input batches must contain only session-limit requests.",
                ));
            }
        }
    }
    Ok(parts)
}

fn build_approval_tool_response_parts(
    request: &InputRequest,
    response: Option<&InputResponse>,
) -> Vec<ToolContentPart> {
    let outcome = resolve_approval_outcome(response);
    let mut parts = vec![ToolContentPart::ToolApprovalResponse {
        approval_id: request.request_id.clone(),
        approved: outcome.approved,
        reason: outcome.reason.clone(),
    }];
    // Persist an explicit denial result because approval responses are stripped during provider
    // prompt conversion.
    if !outcome.approved {
        parts.push(ToolContentPart::ToolResult {
            tool_call_id: request.action.call_id.clone(),
            tool_name: request.action.tool_name.clone(),
            output: ToolResultOutput::ExecutionDenied {
                reason: outcome.reason,
            },
            provider_options: None,
        });
    }
    parts
}
