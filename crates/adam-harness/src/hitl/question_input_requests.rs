//! `harness/hitl/question-input-requests.ts`.

use adam_protocol::{InputRequest, InputResponse, ToolContentPart, ToolResultOutput};
use serde_json::json;

use crate::hitl::pending_input_resolution::{
    FinishResolvedInput, InputDomainResolverInput, ResolutionOutcome, ResolvePendingInputResult,
    append_resolved_batch_transcript, compact_step_input_plain, finish_resolved_input,
    responses_for_batches,
};
use crate::input_request_resolution::build_resolved_input_batch;
use crate::pending_input_batches::{
    PendingInputBatch, queue_deferred_step_input, remove_pending_input_batches,
};

pub fn resolve_question_only_input_batches(
    input: InputDomainResolverInput<'_>,
) -> ResolvePendingInputResult {
    let resolved_batches = find_answered_question_batches(input.batches, input.responses);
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
            return ResolvePendingInputResult::simple(
                ResolutionOutcome::Unresolved,
                input.base_history.clone(),
                queue_deferred_step_input(
                    input.session,
                    &compact_step_input_plain(input.resolved_step_input),
                ),
            );
        }
        let consumed = input
            .resolved_step_input
            .is_some_and(|r| r.message_consumed);
        if input.batches.len() != 1 {
            let session = if leftover_responses.is_empty() {
                input.session.clone()
            } else {
                let deferred = crate::types::StepInput {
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
            result.consumed_message = consumed;
            return result;
        }
        // One question-only batch keeps the dismiss-and-continue behavior.
        let sole = &input.batches[0];
        let mut messages = input.base_history.clone();
        resolve_question_batches(std::slice::from_ref(sole), &mut messages, &[]);
        let mut result = ResolvePendingInputResult::simple(
            ResolutionOutcome::Resolved,
            messages,
            remove_pending_input_batches(input.session, std::slice::from_ref(sole)),
        );
        result.consumed_message = consumed;
        result.resolved_inputs =
            build_resolved_input_batch(sole.event.as_ref(), &sole.requests, &[])
                .into_iter()
                .collect();
        return result;
    }

    let mut messages = input.base_history.clone();
    resolve_question_batches(&resolved_batches, &mut messages, input.responses);
    finish_resolved_input(FinishResolvedInput {
        defer_turn_input: input.defer_turn_input,
        leftover_responses,
        limit_continuation: None,
        messages,
        rejected_actions: Vec::new(),
        resolved_inputs: resolved_batches
            .iter()
            .filter_map(|batch| {
                build_resolved_input_batch(batch.event.as_ref(), &batch.requests, input.responses)
            })
            .collect(),
        resolved_step_input: input.resolved_step_input.cloned(),
        session: remove_pending_input_batches(input.session, &resolved_batches),
    })
}

pub fn find_answered_question_batches(
    batches: &[PendingInputBatch],
    responses: &[InputResponse],
) -> Vec<PendingInputBatch> {
    batches
        .iter()
        .filter(|batch| {
            batch
                .requests
                .iter()
                .any(|request| responses.iter().any(|r| r.request_id == request.request_id))
        })
        .cloned()
        .collect()
}

pub fn resolve_question_batches(
    batches: &[PendingInputBatch],
    messages: &mut crate::session_history::SessionHistory,
    responses: &[InputResponse],
) {
    for batch in batches {
        let tool_parts = batch
            .requests
            .iter()
            .map(|request| {
                build_question_tool_response_part(
                    request,
                    responses
                        .iter()
                        .find(|r| r.request_id == request.request_id),
                )
            })
            .collect();
        append_resolved_batch_transcript(messages, batch, tool_parts);
    }
}

pub fn build_question_tool_response_part(
    request: &InputRequest,
    response: Option<&InputResponse>,
) -> ToolContentPart {
    let value = match response {
        Some(response) => json!({
            "optionId": response.option_id,
            "text": response.text,
            "status": "answered",
        }),
        None => json!({ "status": "ignored" }),
    };
    ToolContentPart::ToolResult {
        tool_call_id: request.action.call_id.clone(),
        tool_name: request.action.tool_name.clone(),
        output: ToolResultOutput::Json { value },
        provider_options: None,
    }
}
