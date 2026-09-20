//! `harness/hitl/session-limit-input-requests.ts`.

use adam_protocol::InputRequestKind;

use crate::error::{HarnessError, HarnessResult};
use crate::hitl::pending_input_resolution::{
    FinishResolvedInput, InputDomainResolverInput, ResolutionOutcome, ResolvePendingInputResult,
    append_resolved_batch_transcript, compact_step_input_plain, finish_resolved_input,
    responses_for_batches,
};
use crate::input_request_resolution::build_resolved_input_batch;
use crate::pending_input_batches::{
    PendingInputBatch, get_pending_input_batches, queue_deferred_step_input,
    remove_pending_input_batches,
};
use crate::session_limit_continuation::{
    is_session_limit_continuation_request, resolve_session_limit_continuation,
};
use crate::types::HarnessSession;

const SESSION_LIMIT_BATCH_INVARIANT_MESSAGE: &str =
    "Session-limit pending input batches must contain only session-limit requests.";

/// Whether this is a valid session-limit batch; rejects mixed ownership.
pub fn is_session_limit_input_batch(batch: &PendingInputBatch) -> HarnessResult<bool> {
    let has_session_limit = batch
        .requests
        .iter()
        .any(|request| request.kind == InputRequestKind::SessionLimit);
    if has_session_limit
        && batch
            .requests
            .iter()
            .any(|request| request.kind != InputRequestKind::SessionLimit)
    {
        return Err(HarnessError::type_error(
            SESSION_LIMIT_BATCH_INVARIANT_MESSAGE,
        ));
    }
    Ok(has_session_limit)
}

pub fn resolve_session_limit_input(
    input: InputDomainResolverInput<'_>,
    pending_batch: &PendingInputBatch,
) -> ResolvePendingInputResult {
    let answered = pending_batch.requests.iter().any(|request| {
        input
            .responses
            .iter()
            .any(|r| r.request_id == request.request_id)
    }) && pending_batch.requests.iter().all(|request| {
        input
            .responses
            .iter()
            .any(|r| r.request_id == request.request_id)
    });
    if !answered {
        let mut result = ResolvePendingInputResult::simple(
            ResolutionOutcome::Unresolved,
            input.base_history.clone(),
            queue_deferred_step_input(
                input.session,
                &compact_step_input_plain(input.resolved_step_input),
            ),
        );
        result.deferred_message = true;
        return result;
    }
    let open_batches: Vec<&PendingInputBatch> = input
        .batches
        .iter()
        .filter(|batch| *batch != pending_batch)
        .collect();
    let leftover_responses = responses_for_batches(input.responses, &open_batches);
    let limit_blocked = open_batches.iter().any(|batch| {
        batch
            .requests
            .iter()
            .any(is_session_limit_continuation_request)
    });
    let mut messages = input.base_history.clone();
    append_resolved_batch_transcript(&mut messages, pending_batch, Vec::new());
    let session = remove_pending_input_batches(input.session, std::slice::from_ref(pending_batch));
    let limit_continuation =
        resolve_session_limit_continuation(&pending_batch.requests, input.responses);
    finish_resolved_input(FinishResolvedInput {
        defer_turn_input: input.defer_turn_input || limit_blocked,
        leftover_responses,
        limit_continuation,
        messages,
        rejected_actions: Vec::new(),
        resolved_inputs: build_resolved_input_batch(
            pending_batch.event.as_ref(),
            &pending_batch.requests,
            input.responses,
        )
        .into_iter()
        .collect(),
        resolved_step_input: input.resolved_step_input.cloned(),
        session,
    })
}

/// Drops only harness-authored session-limit prompts from a parked session.
pub fn clear_pending_session_limit_prompt(session: &HarnessSession) -> HarnessSession {
    let dropped: Vec<PendingInputBatch> = get_pending_input_batches(session.state.as_ref())
        .into_iter()
        .filter(|batch| {
            !batch.requests.is_empty()
                && batch
                    .requests
                    .iter()
                    .all(is_session_limit_continuation_request)
        })
        .collect();
    if dropped.is_empty() {
        return session.clone();
    }
    remove_pending_input_batches(session, &dropped)
}
