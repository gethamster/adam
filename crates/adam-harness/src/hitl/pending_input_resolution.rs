//! Shared pieces of the pending-input resolvers (`harness/hitl/pending-input-resolution.ts`).

use crate::session_history::SessionHistory;
use adam_protocol::{InputResponse, ModelMessage, ToolContentPart, ToolResultActionResult};

use crate::input_request_resolution::ResolvedInputBatch;
use crate::pending_input_batches::{
    PendingInputBatch, PendingInputBatchEvent, queue_deferred_step_input,
};
use crate::types::{HarnessSession, StepInput};

/// Action results from one resolved batch, attributed to their originating turn.
#[derive(Clone, Debug, PartialEq)]
pub struct ResolvedInputActionBatch {
    pub event: PendingInputBatchEvent,
    pub results: Vec<ToolResultActionResult>,
}

/// Step input after text-to-response resolution; `message_consumed` marks a text message that
/// became responses.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ResolvedStepInput {
    pub input: StepInput,
    pub message_consumed: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResolutionOutcome {
    Resolved,
    Continue,
    Unresolved,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ResolvePendingInputResult {
    pub consumed_message: bool,
    pub deferred_context: bool,
    pub deferred_message: bool,
    /// Present when a session-limit continuation prompt was resolved.
    pub limit_continuation: Option<bool>,
    pub outcome: ResolutionOutcome,
    pub messages: SessionHistory,
    pub rejected_actions: Vec<ResolvedInputActionBatch>,
    pub resolved_inputs: Vec<ResolvedInputBatch>,
    pub session: HarnessSession,
}

impl ResolvePendingInputResult {
    pub fn simple(
        outcome: ResolutionOutcome,
        messages: impl Into<SessionHistory>,
        session: HarnessSession,
    ) -> Self {
        ResolvePendingInputResult {
            consumed_message: false,
            deferred_context: false,
            deferred_message: false,
            limit_continuation: None,
            outcome,
            messages: messages.into(),
            rejected_actions: Vec::new(),
            resolved_inputs: Vec::new(),
            session,
        }
    }
}

pub struct InputDomainResolverInput<'a> {
    pub base_history: SessionHistory,
    pub batches: &'a [PendingInputBatch],
    pub defer_turn_input: bool,
    pub resolved_step_input: Option<&'a ResolvedStepInput>,
    pub responses: &'a [InputResponse],
    pub session: &'a HarnessSession,
}

pub fn responses_for_batches(
    responses: &[InputResponse],
    batches: &[&PendingInputBatch],
) -> Vec<InputResponse> {
    responses
        .iter()
        .filter(|response| {
            batches.iter().any(|batch| {
                batch
                    .requests
                    .iter()
                    .any(|r| r.request_id == response.request_id)
            })
        })
        .cloned()
        .collect()
}

pub fn append_resolved_batch_transcript(
    messages: &mut SessionHistory,
    batch: &PendingInputBatch,
    tool_parts: Vec<ToolContentPart>,
) {
    messages.extend(batch.response_messages.iter().cloned());
    if !tool_parts.is_empty() {
        messages.push(ModelMessage::Tool {
            content: tool_parts,
            provider_options: None,
        });
    }
}

pub struct FinishResolvedInput {
    pub defer_turn_input: bool,
    pub leftover_responses: Vec<InputResponse>,
    pub limit_continuation: Option<bool>,
    pub messages: SessionHistory,
    pub rejected_actions: Vec<ResolvedInputActionBatch>,
    pub resolved_inputs: Vec<ResolvedInputBatch>,
    pub resolved_step_input: Option<ResolvedStepInput>,
    pub session: HarnessSession,
}

pub fn finish_resolved_input(input: FinishResolvedInput) -> ResolvePendingInputResult {
    // Approval responses are collected only from the tail tool message. Turn input must replay
    // after that isolated approval response.
    let mut deferred = StepInput::default();
    let mut has_deferred = false;
    if !input.leftover_responses.is_empty() {
        deferred.input_responses = Some(input.leftover_responses.clone());
        has_deferred = true;
    }
    let resolved = input.resolved_step_input.as_ref();
    let mut client_context: Option<Vec<String>> = None;
    if input.defer_turn_input {
        if let Some(history) = resolved
            .and_then(|r| r.input.history.as_ref())
            .filter(|h| !h.is_empty())
        {
            deferred.history = Some(history.clone());
            has_deferred = true;
        }
        if let Some(context) = resolved.and_then(|r| r.input.context.as_ref())
            && !context.is_empty()
        {
            deferred.context = Some(context.clone());
            has_deferred = true;
        }
        if let Some(resolved_client_context) =
            resolved.and_then(|r| r.input.client_context.as_ref())
            && !resolved_client_context.is_empty()
        {
            client_context = Some(resolved_client_context.clone());
        }
        if let Some(message) = resolved.and_then(|r| r.input.message.as_ref()) {
            deferred.message = Some(message.clone());
            deferred.message_auth = resolved.and_then(|r| r.input.message_auth.clone());
            deferred.input_text = resolved.and_then(|r| r.input.input_text.clone());
            deferred.message_source_delivery_id =
                resolved.and_then(|r| r.input.message_source_delivery_id.clone());
            deferred.text_responses_disabled =
                resolved.is_some_and(|r| r.input.text_responses_disabled);
            deferred.framework_message_kind = resolved.and_then(|r| r.input.framework_message_kind);
            has_deferred = true;
        }
    }
    if client_context.is_some() {
        deferred.client_context = client_context;
        has_deferred = true;
    }
    deferred.session_delivery_carriers = delivery_carriers_for_responses(
        resolved,
        &input.leftover_responses,
        deferred.message.is_some(),
    );
    let consumed_message = resolved.is_some_and(|r| r.message_consumed);
    if has_deferred {
        return ResolvePendingInputResult {
            consumed_message,
            deferred_context: deferred.context.is_some()
                || deferred.client_context.is_some()
                || deferred.history.is_some(),
            deferred_message: deferred.message.is_some(),
            limit_continuation: input.limit_continuation,
            outcome: ResolutionOutcome::Resolved,
            messages: input.messages,
            rejected_actions: input.rejected_actions,
            resolved_inputs: input.resolved_inputs,
            session: queue_deferred_step_input(&input.session, &deferred),
        };
    }
    ResolvePendingInputResult {
        consumed_message,
        deferred_context: false,
        deferred_message: false,
        limit_continuation: input.limit_continuation,
        outcome: ResolutionOutcome::Resolved,
        messages: input.messages,
        rejected_actions: input.rejected_actions,
        resolved_inputs: input.resolved_inputs,
        session: input.session,
    }
}

pub(crate) fn delivery_carriers_for_responses(
    resolved: Option<&ResolvedStepInput>,
    responses: &[InputResponse],
    message: bool,
) -> Option<Box<adam_protocol::SessionDeliveryCarriers>> {
    let input = &resolved?.input;
    let plain = input.input_responses.as_deref().unwrap_or_default();
    let kept: Vec<usize> = crate::input_requests::canonical_response_positions(plain)
        .into_iter()
        .filter(|index| {
            responses
                .iter()
                .any(|response| response.request_id == plain[*index].request_id)
        })
        .collect();
    crate::usage_handoff::project_delivery_carriers(input, &kept, &[], message)
}

/// The deferrable projection of a resolved step input (`compactStepInput`).
pub fn compact_step_input(input: Option<&ResolvedStepInput>) -> ResolvedStepInput {
    let Some(input) = input else {
        return ResolvedStepInput::default();
    };
    let mut result = StepInput {
        session_delivery_carriers: input.input.session_delivery_carriers.clone(),
        attributed_input_responses: input.input.attributed_input_responses.clone(),
        native_approval_receipts: input.input.native_approval_receipts.clone(),
        ..Default::default()
    };
    result.history = input.input.history.clone();
    if let Some(context) = &input.input.context
        && !context.is_empty()
    {
        result.context = Some(context.clone());
    }
    if let Some(responses) = &input.input.input_responses
        && !responses.is_empty()
    {
        result.input_responses = Some(responses.clone());
    }
    if input.input.message.is_some() {
        result.message = input.input.message.clone();
        result.message_auth = input.input.message_auth.clone();
        result.input_text = input.input.input_text.clone();
        result.message_source_delivery_id = input.input.message_source_delivery_id.clone();
        result.text_responses_disabled = input.input.text_responses_disabled;
        result.framework_message_kind = input.input.framework_message_kind;
    }
    if input.input.output_schema.is_some() {
        result.output_schema = input.input.output_schema.clone();
    }
    result.client_context = input.input.client_context.clone();
    ResolvedStepInput {
        input: result,
        message_consumed: input.message_consumed,
    }
}

/// The deferrable projection as a plain step input (drops `message_consumed`).
pub fn compact_step_input_plain(input: Option<&ResolvedStepInput>) -> StepInput {
    compact_step_input(input).input
}
