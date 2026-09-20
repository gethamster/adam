//! Pending-input resolution at the start of a harness step (`harness/input-requests.ts`).

use adam_channel::resolve_text::resolve_text_to_responses;
use adam_protocol::{InputRequest, InputResponse, ModelMessage, UserContent};

use crate::current_messages::has_tail_approval_response;
use crate::error::HarnessResult;
use crate::hitl::approval_input_requests::{
    ResolveApprovalKeyFn, has_answered_approval_batch, resolve_approval_input_batches,
};
use crate::hitl::pending_input_resolution::{
    InputDomainResolverInput, ResolutionOutcome, ResolvePendingInputResult, ResolvedStepInput,
    compact_step_input, compact_step_input_plain,
};
use crate::hitl::question_input_requests::resolve_question_only_input_batches;
use crate::hitl::session_limit_input_requests::{
    is_session_limit_input_batch, resolve_session_limit_input,
};
use crate::input_request_class::is_approval_request;
use crate::pending_input_batches::{
    PendingInputBatch, get_pending_input_batches, queue_deferred_step_input,
};
use crate::types::{HarnessSession, StepInput};

pub use crate::hitl::approval_input_requests::get_approved_tools;
pub use crate::hitl::session_limit_input_requests::clear_pending_session_limit_prompt;
pub use crate::pending_input_batches::{
    append_pending_input_batch, consume_deferred_step_input, get_pending_input_request_ids,
    has_deferred_step_input, has_pending_input_batch,
};

/// True when the step input carries user-facing turn input.
pub fn has_step_input(input: Option<&StepInput>) -> bool {
    let Some(input) = input else {
        return false;
    };
    input.message.is_some()
        || input
            .input_responses
            .as_ref()
            .is_some_and(|r| !r.is_empty())
}

/// True when any pending batch still contains a tool approval.
pub fn has_pending_approval_batch(session: &HarnessSession) -> bool {
    get_pending_input_batches(session.state.as_ref())
        .iter()
        .any(|batch| batch.requests.iter().any(is_approval_request))
}

enum PendingInputRoute<'a> {
    SessionLimit(&'a PendingInputBatch),
    Approval {
        approval_batches: Vec<PendingInputBatch>,
        question_batches: Vec<PendingInputBatch>,
    },
    Question,
}

/// Resolves pending input at the start of a harness step. Session-limit prompts own resolution
/// while open; approval batches preserve the tail-message requirement; question-only batches
/// retain dismiss-and-continue behavior.
pub fn resolve_pending_input(
    defer_messages_while_approvals_pending: bool,
    history: Option<&[ModelMessage]>,
    resolve_approval_key: Option<ResolveApprovalKeyFn<'_>>,
    session: &HarnessSession,
    step_input: Option<&StepInput>,
) -> HarnessResult<ResolvePendingInputResult> {
    let base_history: Vec<ModelMessage> = history
        .map(|h| h.to_vec())
        .unwrap_or_else(|| session.history.clone());
    let batches = get_pending_input_batches(session.state.as_ref());
    if batches.is_empty() {
        return Ok(ResolvePendingInputResult::simple(
            ResolutionOutcome::Continue,
            base_history,
            session.clone(),
        ));
    }
    let route = route_pending_input(&batches)?;
    let defer_turn_input = has_tail_approval_response(&base_history);
    let text_resolution_batch = match &route {
        PendingInputRoute::SessionLimit(batch) => Some(*batch),
        _ if batches.len() == 1 => batches.first(),
        _ => None,
    };
    let resolved_step_input: Option<ResolvedStepInput> = match text_resolution_batch {
        None => step_input.map(|input| ResolvedStepInput {
            input: input.clone(),
            message_consumed: false,
        }),
        Some(batch) => resolve_text_message_input(batch, step_input),
    };
    let responses = canonicalize_input_responses(
        resolved_step_input
            .as_ref()
            .and_then(|r| r.input.input_responses.as_deref())
            .unwrap_or(&[]),
    );

    if let PendingInputRoute::Approval {
        approval_batches, ..
    } = &route
        && defer_messages_while_approvals_pending
        && resolved_step_input
            .as_ref()
            .is_some_and(|r| r.input.message.is_some())
        && !has_answered_approval_batch(approval_batches, &responses)
    {
        let mut result = ResolvePendingInputResult::simple(
            ResolutionOutcome::Unresolved,
            base_history,
            queue_deferred_step_input(
                session,
                &compact_step_input_plain(resolved_step_input.as_ref()),
            ),
        );
        result.deferred_message = true;
        return Ok(result);
    }

    if responses.is_empty()
        && resolved_step_input
            .as_ref()
            .is_none_or(|r| r.input.message.is_none())
    {
        let deferred = compact_step_input(resolved_step_input.as_ref()).input;
        let next_session = if deferred.context.is_some()
            || deferred.client_context.is_some()
            || deferred.output_schema.is_some()
        {
            queue_deferred_step_input(session, &deferred)
        } else {
            session.clone()
        };
        return Ok(ResolvePendingInputResult::simple(
            ResolutionOutcome::Unresolved,
            base_history,
            next_session,
        ));
    }

    let resolver_input = InputDomainResolverInput {
        base_history,
        batches: &batches,
        defer_turn_input,
        resolved_step_input: resolved_step_input.as_ref(),
        responses: &responses,
        session,
    };
    match route {
        PendingInputRoute::SessionLimit(batch) => {
            Ok(resolve_session_limit_input(resolver_input, batch))
        }
        PendingInputRoute::Approval {
            approval_batches,
            question_batches,
        } => resolve_approval_input_batches(
            resolver_input,
            &approval_batches,
            &question_batches,
            resolve_approval_key,
        ),
        PendingInputRoute::Question => Ok(resolve_question_only_input_batches(resolver_input)),
    }
}

fn route_pending_input(batches: &[PendingInputBatch]) -> HarnessResult<PendingInputRoute<'_>> {
    for batch in batches {
        if is_session_limit_input_batch(batch)? {
            return Ok(PendingInputRoute::SessionLimit(batch));
        }
    }
    let approval_batches: Vec<PendingInputBatch> = batches
        .iter()
        .filter(|batch| batch.requests.iter().any(is_approval_request))
        .cloned()
        .collect();
    if !approval_batches.is_empty() {
        let question_batches = batches
            .iter()
            .filter(|batch| !approval_batches.contains(batch))
            .cloned()
            .collect();
        return Ok(PendingInputRoute::Approval {
            approval_batches,
            question_batches,
        });
    }
    Ok(PendingInputRoute::Question)
}

fn canonicalize_input_responses(responses: &[InputResponse]) -> Vec<InputResponse> {
    let mut by_request_id: indexmap::IndexMap<String, InputResponse> = indexmap::IndexMap::new();
    for response in responses {
        by_request_id.insert(response.request_id.clone(), response.clone());
    }
    by_request_id.into_values().collect()
}

fn resolve_text_message_input(
    pending_batch: &PendingInputBatch,
    step_input: Option<&StepInput>,
) -> Option<ResolvedStepInput> {
    let step_input = step_input?;
    let Some(UserContent::Text(message)) = &step_input.message else {
        return Some(ResolvedStepInput {
            input: step_input.clone(),
            message_consumed: false,
        });
    };
    let batch_request_ids: Vec<&str> = pending_batch.request_ids().collect();
    if step_input
        .input_responses
        .as_ref()
        .is_some_and(|responses| {
            responses
                .iter()
                .any(|r| batch_request_ids.contains(&r.request_id.as_str()))
        })
    {
        return Some(ResolvedStepInput {
            input: step_input.clone(),
            message_consumed: false,
        });
    }
    let text_requests: Vec<InputRequest> = pending_batch
        .requests
        .iter()
        .filter(|request| !pending_batch.requires_response_auth(&request.request_id))
        .cloned()
        .collect();
    let responses = resolve_text_to_responses(message, &text_requests);
    if responses.is_empty() {
        return Some(ResolvedStepInput {
            input: step_input.clone(),
            message_consumed: false,
        });
    }
    let mut input = step_input.clone();
    let mut all_responses = input.input_responses.take().unwrap_or_default();
    all_responses.extend(responses);
    input.input_responses = Some(all_responses);
    input.message = None;
    Some(compact_step_input(Some(&ResolvedStepInput {
        input,
        message_consumed: true,
    })))
}
