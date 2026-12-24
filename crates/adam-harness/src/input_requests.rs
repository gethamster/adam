//! Pending-input resolution at the start of a harness step (`harness/input-requests.ts`).

use crate::session_history::SessionHistory;
use adam_channel::resolve_text::resolve_text_to_response;
use adam_protocol::{InputRequest, InputResponse, ModelMessage};

use crate::current_messages::has_tail_approval_response;
use crate::error::HarnessResult;
use crate::hitl::approval_input_requests::{
    ResolveApprovalKeyFn, has_answered_approval_batch, resolve_approval_input_batches,
    retire_unanswered_approvals,
};
use crate::hitl::pending_input_resolution::{
    FinishResolvedInput, InputDomainResolverInput, ResolutionOutcome, ResolvePendingInputResult,
    ResolvedStepInput, compact_step_input, compact_step_input_plain, finish_resolved_input,
};
use crate::hitl::question_input_requests::{
    find_answered_question_batches, resolve_question_only_input_batches,
};
use crate::hitl::session_limit_input_requests::{
    is_session_limit_input_batch, resolve_session_limit_input,
};
use crate::input_request_class::is_approval_request;
use crate::pending_input_batches::{
    PendingInputBatch, get_deferred_step_input, get_pending_input_batches,
    queue_deferred_step_input, try_get_pending_input_batches,
};
use crate::types::{ApprovalWaitMessagePolicy, HarnessSession, InputTextPolicy, StepInput};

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
            .history
            .as_ref()
            .is_some_and(|history| !history.is_empty())
        || input
            .input_responses
            .as_ref()
            .is_some_and(|r| !r.is_empty())
}

/// Whether the session still has the budget gate, including a supported historical prompt.
pub(crate) fn has_pending_session_limit_input(session: &HarnessSession) -> HarnessResult<bool> {
    let batches = try_get_pending_input_batches(session.state.as_ref())?;
    Ok(matches!(
        route_pending_input(&batches)?,
        PendingInputRoute::SessionLimit(_)
    ))
}

fn has_resolving_session_limit_input(
    session: &HarnessSession,
    batch: &PendingInputBatch,
    input: &StepInput,
) -> bool {
    let current = crate::approval_delivery_coordinator::current_responder();
    batch.requests.iter().all(|request| {
        let matches =
            |response: &InputResponse, responder: Option<&adam_protocol::SessionAuthContext>| {
                response.request_id == request.request_id
                    && matches!(response.option_id.as_deref(), Some("continue" | "stop"))
                    && crate::approval_delivery_coordinator::session_limit_answer_matches_requester(
                        session,
                        &request.request_id,
                        responder,
                    )
            };
        let mut attributed = input
            .attributed_input_responses
            .iter()
            .flatten()
            .filter(|entry| entry.response.request_id == request.request_id)
            .peekable();
        if attributed.peek().is_some() {
            // Explicit wrappers, including anonymous attribution, never inherit ambient auth.
            attributed.any(|entry| matches(&entry.response, entry.auth.as_ref()))
        } else {
            let carriers = input.session_delivery_carriers.as_deref();
            input
                .input_responses
                .iter()
                .flatten()
                .enumerate()
                .any(|(index, response)| {
                    matches(
                        response,
                        crate::approval_delivery_coordinator::plain_responder(
                            carriers,
                            index,
                            current.clone(),
                        )
                        .as_ref(),
                    )
                })
        }
    })
}

/// Stored partial answers are not runnable work until they can resolve a batch.
pub fn has_runnable_deferred_step_input(session: &HarnessSession) -> HarnessResult<bool> {
    let Some(deferred) = get_deferred_step_input(session) else {
        return Ok(false);
    };
    let batches = try_get_pending_input_batches(session.state.as_ref())?;
    let route = route_pending_input(&batches)?;
    if let PendingInputRoute::SessionLimit(batch) = &route {
        // Queued work cannot repeatedly wake an exhausted turn. Its owned answer must win
        // before message/context/runtime-result fast paths can make the queue runnable.
        return Ok(has_resolving_session_limit_input(session, batch, &deferred));
    }
    if deferred.message.is_some()
        || deferred
            .context
            .as_ref()
            .is_some_and(|context| !context.is_empty())
        || deferred.client_context.is_some()
        || deferred.output_schema.is_some()
        || deferred
            .runtime_action_results
            .as_ref()
            .is_some_and(|results| !results.is_empty())
    {
        return Ok(true);
    }
    let mut responses = deferred.input_responses.unwrap_or_default();
    responses.extend(
        deferred
            .attributed_input_responses
            .unwrap_or_default()
            .into_iter()
            .map(|entry| entry.response),
    );
    if responses.is_empty() {
        return Ok(false);
    }
    Ok(match route {
        PendingInputRoute::SessionLimit(_) => unreachable!("budget input returned above"),
        PendingInputRoute::Approval {
            approval_batches,
            question_batches,
        } => {
            has_answered_approval_batch(&approval_batches, &responses)
                || !find_answered_question_batches(&question_batches, &responses).is_empty()
        }
        PendingInputRoute::Question => {
            !find_answered_question_batches(&batches, &responses).is_empty()
        }
    })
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
///
/// An internal tool-loop step (`internal_step`) must not be parked by input emitted by an older
/// turn (`active_turn_id` names the turn currently advancing); the current turn can still park
/// on its own HITL request, and session-limit prompts remain a harness gate regardless of the
/// turn that created them.
pub fn resolve_pending_input(
    defer_messages_while_approvals_pending: bool,
    history: Option<&[ModelMessage]>,
    resolve_approval_key: Option<ResolveApprovalKeyFn<'_>>,
    active_turn_id: Option<&str>,
    internal_step: bool,
    session: &HarnessSession,
    step_input: Option<&StepInput>,
) -> HarnessResult<ResolvePendingInputResult> {
    resolve_pending_input_with_text_policy(
        InputTextPolicy::HumanResponses,
        defer_messages_while_approvals_pending,
        history,
        resolve_approval_key,
        active_turn_id,
        internal_step,
        session,
        step_input,
    )
}

/// Resolves pending human input under the runtime's delegated-text policy.
pub fn resolve_pending_input_with_text_policy(
    input_text_policy: InputTextPolicy,
    defer_messages_while_approvals_pending: bool,
    history: Option<&[ModelMessage]>,
    resolve_approval_key: Option<ResolveApprovalKeyFn<'_>>,
    active_turn_id: Option<&str>,
    internal_step: bool,
    session: &HarnessSession,
    step_input: Option<&StepInput>,
) -> HarnessResult<ResolvePendingInputResult> {
    let history = history.map(SessionHistory::from);
    resolve_pending_input_with_policies(
        input_text_policy,
        ApprovalWaitMessagePolicy::Withdraw,
        defer_messages_while_approvals_pending,
        history.as_ref(),
        resolve_approval_key,
        active_turn_id,
        internal_step,
        session,
        step_input,
    )
}

/// Resolves runtime-owned message policy separately from the authority to answer prompts.
pub(crate) fn resolve_pending_input_with_policies(
    input_text_policy: InputTextPolicy,
    approval_wait_message_policy: ApprovalWaitMessagePolicy,
    defer_messages_while_approvals_pending: bool,
    history: Option<&SessionHistory>,
    resolve_approval_key: Option<ResolveApprovalKeyFn<'_>>,
    active_turn_id: Option<&str>,
    internal_step: bool,
    session: &HarnessSession,
    step_input: Option<&StepInput>,
) -> HarnessResult<ResolvePendingInputResult> {
    let allow_text_responses = input_text_policy.allows_responses(step_input);
    let base_history = history.cloned().unwrap_or_else(|| session.history.clone());
    // eve's `resolvePendingInput` reads the batches through the throwing accessor: a persisted
    // duplicate request id must surface, not resolve against an arbitrary batch.
    let batches = try_get_pending_input_batches(session.state.as_ref())?;
    let route = route_pending_input(&batches)?;
    // Finish already-approved work before another answer or turn input can hide its tail.
    // Without pending batches, only a positive response still owns approved work. A cancelled
    // tail must allow the next input immediately; question and session-limit routes keep priority.
    if (batches.is_empty() || matches!(&route, PendingInputRoute::Approval { .. }))
        && has_tail_approval_response(&base_history)
        && (!batches.is_empty() || has_approved_tail_response(&base_history))
        && (has_approved_tail_response(&base_history)
            || crate::prompt_selection::current_question_hold(session)?.is_none())
    {
        return Ok(finish_resolved_input(FinishResolvedInput {
            defer_turn_input: true,
            leftover_responses: step_input
                .and_then(|input| input.input_responses.clone())
                .unwrap_or_default(),
            limit_continuation: None,
            messages: base_history,
            rejected_actions: Vec::new(),
            resolved_inputs: Vec::new(),
            resolved_step_input: step_input.cloned().map(|input| ResolvedStepInput {
                input,
                message_consumed: false,
            }),
            session: session.clone(),
        }));
    }
    if batches.is_empty() {
        return Ok(ResolvePendingInputResult::simple(
            ResolutionOutcome::Continue,
            base_history,
            session.clone(),
        ));
    }
    let defer_turn_input = has_tail_approval_response(&base_history);
    let owns_structured_response = step_input.is_some_and(|input| {
        input
            .input_responses
            .iter()
            .flatten()
            .map(|r| &r.request_id)
            .chain(
                input
                    .attributed_input_responses
                    .iter()
                    .flatten()
                    .map(|r| &r.response.request_id),
            )
            .any(|id| {
                batches
                    .iter()
                    .any(|batch| batch.request_ids().any(|request| request == id))
            })
    });
    let has_answer_text = step_input
        .and_then(StepInput::answer_text)
        .is_some_and(|text| !text.trim().is_empty());
    let selected_request = if allow_text_responses && has_answer_text && !owns_structured_response {
        crate::prompt_selection::next_request(session)?
    } else {
        None
    };
    let text_resolution_batch = selected_request.as_ref().and_then(|request| {
        batches
            .iter()
            .find(|batch| batch.request_ids().any(|id| id == request.request_id))
            .map(|batch| (batch, request))
    });
    let resolved_step_input: Option<ResolvedStepInput> = match text_resolution_batch {
        None => step_input.map(|input| ResolvedStepInput {
            input: input.clone(),
            message_consumed: false,
        }),
        Some((batch, request)) => resolve_text_message_for_request(batch, request, step_input),
    };
    let responses = canonicalize_input_responses(
        resolved_step_input
            .as_ref()
            .and_then(|r| r.input.input_responses.as_deref())
            .unwrap_or(&[]),
    );

    if crate::prompt_selection::hold_partial_questions(
        session,
        resolved_step_input.as_ref().map(|r| &r.input),
        &responses,
    )? {
        // Typed answers accumulate without retiring an unanswered sibling or exposing the
        // withheld assistant transcript. Keep each original wrapper, not just its plain copy.
        let deferred = compact_step_input(resolved_step_input.as_ref()).input;
        let mut result = ResolvePendingInputResult::simple(
            ResolutionOutcome::Unresolved,
            base_history,
            queue_deferred_step_input(session, &deferred),
        );
        result.consumed_message = true;
        return Ok(result);
    }

    if internal_step
        && can_continue_past_historical_input(active_turn_id, &batches, &responses, &route)
        && resolved_step_input
            .as_ref()
            .is_none_or(|r| r.input.message.is_none())
    {
        let next_session = match &resolved_step_input {
            None => session.clone(),
            Some(resolved) => {
                queue_deferred_step_input(session, &compact_step_input(Some(resolved)).input)
            }
        };
        return Ok(ResolvePendingInputResult::simple(
            ResolutionOutcome::Continue,
            base_history,
            next_session,
        ));
    }

    // Delegated and framework text cannot dismiss a question. Adapter-restricted human
    // text still carries ordinary turn input, even when it cannot supply an answer.
    let has_answered_batch = match &route {
        PendingInputRoute::SessionLimit(batch) => batch.requests.iter().all(|request| {
            responses
                .iter()
                .any(|response| response.request_id == request.request_id)
        }),
        PendingInputRoute::Approval {
            approval_batches,
            question_batches,
        } => {
            has_answered_approval_batch(approval_batches, &responses)
                || !find_answered_question_batches(question_batches, &responses).is_empty()
        }
        PendingInputRoute::Question => {
            !find_answered_question_batches(&batches, &responses).is_empty()
        }
    };
    if !input_text_policy.allows_turn_input(step_input)
        && resolved_step_input
            .as_ref()
            .is_some_and(|resolved| resolved.input.message.is_some())
        && !has_answered_batch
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

    if approval_wait_message_policy == ApprovalWaitMessagePolicy::Withdraw
        && !defer_messages_while_approvals_pending
        && !matches!(route, PendingInputRoute::SessionLimit(_))
        && input_text_policy.allows_turn_input(step_input)
        && resolved_step_input
            .as_ref()
            .is_some_and(|resolved| resolved.input.message.is_some() && !resolved.message_consumed)
        && let Some(retired) = retire_unanswered_approvals(session, &base_history, &responses)
    {
        // Reuse normal tail isolation and question/limit routing after withdrawal. Missing
        // approvals are already absent from durable state before steering or stale input runs.
        let mut result = resolve_pending_input_with_policies(
            input_text_policy,
            approval_wait_message_policy,
            defer_messages_while_approvals_pending,
            Some(&retired.messages),
            resolve_approval_key,
            active_turn_id,
            internal_step,
            &retired.session,
            resolved_step_input.as_ref().map(|resolved| &resolved.input),
        )?;
        result
            .rejected_actions
            .splice(0..0, retired.rejected_actions);
        result.resolved_inputs.splice(0..0, retired.resolved_inputs);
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
    let result = match route {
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
    }?;
    if let Some(resolved) = &resolved_step_input {
        let plain = resolved
            .input
            .input_responses
            .as_deref()
            .unwrap_or_default();
        let positions = canonical_response_positions(plain);
        for batch in &result.resolved_inputs {
            for answer in &batch.inputs {
                if let Some(index) = positions
                    .iter()
                    .copied()
                    .find(|index| plain[*index].request_id == answer.request.request_id)
                    && answer.response.is_some()
                {
                    crate::usage_handoff::record_delivery_decision(
                        &resolved.input,
                        crate::usage_handoff::SessionDeliveryCarrierSelection::PlainResponse {
                            index,
                        },
                        &answer.request.request_id,
                        answer.response.as_ref(),
                        Some(&batch.event),
                        crate::usage_handoff::SessionDeliveryDecisionOutcome::InputResolved {
                            outcome: answer.outcome,
                        },
                    )?;
                    if crate::usage_handoff::has_delivery_decision_sink() {
                        let winner = crate::usage_handoff::delivery_selector(
                            &resolved.input,
                            &crate::usage_handoff::SessionDeliveryCarrierSelection::PlainResponse {
                                index,
                            },
                        )?;
                        for (other_index, other) in
                            plain.iter().enumerate().filter(|(other_index, response)| {
                                *other_index != index
                                    && response.request_id == answer.request.request_id
                            })
                        {
                            let carrier = crate::usage_handoff::SessionDeliveryCarrierSelection::PlainResponse { index: other_index };
                            let selector =
                                crate::usage_handoff::delivery_selector(&resolved.input, &carrier)?;
                            if selector.is_some() && selector != winner {
                                crate::usage_handoff::record_delivery_decision(&resolved.input, carrier,
                                    &other.request_id, Some(other), Some(&batch.event),
                                    crate::usage_handoff::SessionDeliveryDecisionOutcome::Ignored {
                                        reason: "A later response carrier was selected for this request.".into(),
                                    })?;
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(result)
}

/// An internal tool-loop step must not be parked by input emitted by an older turn. The current
/// turn can still park on its own HITL request; session-limit prompts remain a harness gate
/// regardless of the turn that created them.
fn can_continue_past_historical_input(
    active_turn_id: Option<&str>,
    batches: &[PendingInputBatch],
    responses: &[InputResponse],
    route: &PendingInputRoute<'_>,
) -> bool {
    let Some(active_turn_id) = active_turn_id else {
        return false;
    };
    if matches!(route, PendingInputRoute::SessionLimit(_)) {
        return false;
    }
    if !responses.is_empty() {
        match route {
            PendingInputRoute::Approval {
                approval_batches,
                question_batches,
            } => {
                if has_answered_approval_batch(approval_batches, responses)
                    || !find_answered_question_batches(question_batches, responses).is_empty()
                {
                    return false;
                }
            }
            _ => return false,
        }
    }
    batches.iter().all(|batch| {
        batch
            .event
            .as_ref()
            .is_some_and(|event| event.turn_id != active_turn_id)
    })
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

fn has_approved_tail_response(messages: &[ModelMessage]) -> bool {
    matches!(
        messages.last(),
        Some(ModelMessage::Tool { content, .. })
            if content.iter().any(|part| matches!(part,
                adam_protocol::ToolContentPart::ToolApprovalResponse { approved: true, .. }
            ))
    )
}

pub(crate) fn canonical_response_positions(responses: &[InputResponse]) -> Vec<usize> {
    let mut by_request_id: indexmap::IndexMap<&str, usize> = indexmap::IndexMap::new();
    for (index, response) in responses.iter().enumerate() {
        by_request_id.insert(&response.request_id, index);
    }
    by_request_id.into_values().collect()
}

fn canonicalize_input_responses(responses: &[InputResponse]) -> Vec<InputResponse> {
    canonical_response_positions(responses)
        .into_iter()
        .map(|index| responses[index].clone())
        .collect()
}

fn resolve_text_message_input(
    pending_batch: &PendingInputBatch,
    step_input: Option<&StepInput>,
) -> Option<ResolvedStepInput> {
    let request =
        adam_channel::next_prompt::select_next_prompt(&pending_batch.requests, |_| false)?;
    resolve_text_message_for_request(pending_batch, request, step_input)
}

fn resolve_text_message_for_request(
    pending_batch: &PendingInputBatch,
    request: &InputRequest,
    step_input: Option<&StepInput>,
) -> Option<ResolvedStepInput> {
    let step_input = step_input?;
    let Some(message) = step_input.answer_text() else {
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
    let responses: Vec<_> = (!pending_batch.requires_response_auth(&request.request_id))
        .then(|| resolve_text_to_response(message, request))
        .flatten()
        .into_iter()
        .collect();
    if responses.is_empty() {
        return Some(ResolvedStepInput {
            input: step_input.clone(),
            message_consumed: false,
        });
    }
    let mut input = step_input.clone();
    let mut all_responses = input.input_responses.take().unwrap_or_default();
    all_responses.extend(responses);
    crate::usage_handoff::promote_message_delivery_carrier(&mut input, false);
    input.input_responses = Some(all_responses);
    input.message = None;
    Some(compact_step_input(Some(&ResolvedStepInput {
        input,
        message_consumed: true,
    })))
}

/// Preserve a fresh budget decision before its message joins queued follow-up text.
/// The existing response coordinator still owns principal and request authorization.
pub(crate) fn answer_session_limit_before_deferred_input(
    policy: InputTextPolicy,
    session: &HarnessSession,
    input: Option<&StepInput>,
) -> HarnessResult<Option<StepInput>> {
    let Some(input) = input else { return Ok(None) };
    if get_deferred_step_input(session).is_none() || !policy.allows_responses(Some(input)) {
        return Ok(Some(input.clone()));
    }
    let batches = try_get_pending_input_batches(session.state.as_ref())?;
    let PendingInputRoute::SessionLimit(batch) = route_pending_input(&batches)? else {
        return Ok(Some(input.clone()));
    };
    // A structured answer already has its own precedence; its accompanying text is work.
    let has_answer = input
        .input_responses
        .iter()
        .flatten()
        .any(|response| batch.request_ids().any(|id| id == response.request_id))
        || input
            .attributed_input_responses
            .iter()
            .flatten()
            .any(|entry| {
                batch
                    .request_ids()
                    .any(|id| id == entry.response.request_id)
            });
    if has_answer {
        return Ok(Some(input.clone()));
    }
    // Native plain-text deliveries also carry explicit responder provenance. Preserve
    // it before queued text and older rejected responses can join this fresh input.
    if input.input_text.is_none()
        && let Some(auth) = &input.message_auth
        && let Some(text) = input.answer_text()
        && let Some(request) =
            adam_channel::next_prompt::select_next_prompt(&batch.requests, |_| false)
        && let Some(response) = resolve_text_to_response(text, request)
    {
        let mut answered = input.clone();
        answered
            .attributed_input_responses
            .get_or_insert_with(Vec::new)
            .push(adam_protocol::AttributedInputResponse {
                auth: auth.clone(),
                source_delivery_id: input.message_source_delivery_id.clone(),
                response,
            });
        crate::usage_handoff::promote_message_delivery_carrier(&mut answered, true);
        answered.message = None;
        answered.message_auth = None;
        answered.message_source_delivery_id = None;
        return Ok(Some(answered));
    }
    let Some(mut answered) = promote_authenticated_typed_answers(policy, session, Some(input))?
    else {
        return Ok(None);
    };
    if let Some(resolved) = resolve_text_message_input(batch, Some(&answered))
        && resolved.message_consumed
    {
        // Only the matched decision is consumed. Keep unrelated native receipts and
        // attributed answers rather than applying the deferrable-input projection here.
        answered.session_delivery_carriers = resolved.input.session_delivery_carriers;
        answered.input_responses = resolved.input.input_responses;
        answered.message = None;
        answered.input_text = None;
        answered.message_auth = None;
        answered.message_source_delivery_id = None;
    }
    Ok(Some(answered))
}

/// Converts a separately carried typed answer into the existing authenticated response path.
/// This runs before approval coordination; raw text never grants approval authority itself.
pub(crate) fn promote_authenticated_typed_answers(
    policy: InputTextPolicy,
    session: &HarnessSession,
    input: Option<&StepInput>,
) -> HarnessResult<Option<StepInput>> {
    let Some(input) = input else { return Ok(None) };
    let mut result = input.clone();
    if !policy.allows_responses(Some(input)) || input.input_text.is_none() {
        return Ok(Some(result));
    }
    let Some(auth) = &input.message_auth else {
        return Ok(Some(result));
    };
    let Some(text) = input.answer_text() else {
        return Ok(Some(result));
    };
    let batches = try_get_pending_input_batches(session.state.as_ref())?;
    // Explicit structured answers keep their own routing. Text never adds a second answer.
    if input.input_responses.iter().flatten().any(|response| {
        batches
            .iter()
            .any(|batch| batch.request_ids().any(|id| id == response.request_id))
    }) || input
        .attributed_input_responses
        .iter()
        .flatten()
        .any(|entry| {
            batches.iter().any(|batch| {
                batch
                    .request_ids()
                    .any(|id| id == entry.response.request_id)
            })
        })
    {
        return Ok(Some(result));
    }
    let Some(request) = crate::prompt_selection::next_request(session)? else {
        return Ok(Some(result));
    };
    let Some(response) = resolve_text_to_response(text, &request) else {
        return Ok(Some(result));
    };
    let responses = [response];
    result
        .attributed_input_responses
        .get_or_insert_with(Vec::new)
        .extend(
            responses
                .into_iter()
                .map(|response| adam_protocol::AttributedInputResponse {
                    auth: auth.clone(),
                    source_delivery_id: input.message_source_delivery_id.clone(),
                    response,
                }),
        );
    crate::usage_handoff::promote_message_delivery_carrier(&mut result, true);
    result.message = None;
    result.message_auth = None;
    result.input_text = None;
    result.message_source_delivery_id = None;
    result.context = None;
    result.history = None;
    result.client_context = None;
    Ok(Some(result))
}

#[cfg(test)]
mod tests {
    //! Port of `harness/input-requests.test.ts`.
    //!
    //! `createRuntimeToolCallActionFromToolCall` is covered where it lives (`tool_call_action.rs`);
    //! eve's "approval survives the authorization park so an auth+approval tool is not approved
    //! twice" is ported as `tools::tests::approval_survives_the_authorization_park_so_an_auth_and_approval_tool_is_not_approved_twice`,
    //! since it drives `build_tool_set`/`resolve_tool_approval` in `tools.rs`.

    use super::*;
    #[tokio::test]
    async fn equal_answers_credit_only_the_canonical_carrier_position() {
        use crate::usage_handoff::{
            SessionDeliveryDecision, SessionDeliveryDecisionOutcome, SessionDeliveryDecisionSink,
            UsageHandoffCapture,
        };
        use std::sync::Arc;
        #[derive(Default)]
        struct Decisions(parking_lot::Mutex<Vec<SessionDeliveryDecision>>);
        impl SessionDeliveryDecisionSink for Decisions {
            fn record(
                &self,
                _input: &StepInput,
                decision: SessionDeliveryDecision,
            ) -> HarnessResult<()> {
                self.0.lock().push(decision);
                Ok(())
            }
        }
        let selector = |event: &str| adam_protocol::SessionDeliveryCarrier {
            source_event_id: event.into(),
            payload_index: 0,
            response_index: Some(0),
            kind: adam_protocol::SessionDeliveryCarrierKind::InputResponse,
        };
        let first = selector("first-native-event");
        let second = selector("second-native-event");
        let request: InputRequest = serde_json::from_value(serde_json::json!({
            "action":{"callId":"call","input":{},"kind":"tool-call","toolName":"question"},
            "kind":"question","prompt":"Question?","requestId":"request"
        }))
        .unwrap();
        let session = append_pending_input_batch(
            &HarnessSession::default(),
            Some(crate::pending_input_batches::PendingInputBatchEvent {
                sequence: 0,
                step_index: 0,
                turn_id: "owner-turn".into(),
            }),
            None,
            vec![request],
            None,
            Vec::new(),
        );
        let answer = InputResponse {
            request_id: "request".into(),
            option_id: None,
            text: Some("same".into()),
        };
        let input = StepInput {
            session_delivery_carriers: Some(Box::new(adam_protocol::SessionDeliveryCarriers {
                plain_responses: vec![Some(first.clone()), Some(second.clone())],
                ..Default::default()
            })),
            input_responses: Some(vec![answer.clone(), answer]),
            ..Default::default()
        };
        let decisions = Arc::new(Decisions::default());
        UsageHandoffCapture::new("session")
            .unwrap()
            .with_delivery_decision_sink(decisions.clone())
            .scope(async {
                resolve_pending_input(false, None, None, None, false, &session, Some(&input))
                    .unwrap()
            })
            .await;
        let recorded = decisions.0.lock();
        let resolved: Vec<_> = recorded
            .iter()
            .filter(|decision| {
                matches!(
                    decision.outcome,
                    SessionDeliveryDecisionOutcome::InputResolved { .. }
                )
            })
            .map(|decision| decision.selector.clone())
            .collect();
        assert_eq!(resolved, vec![Some(second)]);
        assert!(
            recorded
                .iter()
                .any(|decision| decision.selector.as_ref() == Some(&first)
                    && matches!(
                        decision.outcome,
                        SessionDeliveryDecisionOutcome::Ignored { .. }
                    ))
        );
    }

    #[test]
    fn typed_raw_answers_enter_existing_authenticated_response_path_and_respect_controls() {
        let request: adam_protocol::InputRequest = serde_json::from_value(serde_json::json!({
            "action":{"callId":"call","input":{},"kind":"tool-call","toolName":"publish"},
            "allowFreeform":false,"kind":"tool-approval","display":"confirmation",
            "options":[{"id":"approve","label":"Approve"},{"id":"cancel","label":"Cancel"}],
            "prompt":"Approve?","requestId":"request"
        }))
        .unwrap();
        let session = append_pending_input_batch(
            &HarnessSession::default(),
            None,
            None,
            vec![request],
            Some(vec!["request".into()]),
            Vec::new(),
        );
        let input = StepInput {
            message: Some("DISPLAY: yes".into()),
            input_text: Some("approve".into()),
            message_auth: Some(None),
            message_source_delivery_id: Some("accepted-source".into()),
            ..Default::default()
        };
        let promoted = promote_authenticated_typed_answers(
            InputTextPolicy::HumanResponses,
            &session,
            Some(&input),
        )
        .unwrap()
        .unwrap();
        assert!(promoted.message.is_none());
        assert_eq!(
            promoted.attributed_input_responses.as_ref().unwrap()[0].auth,
            None,
            "explicit anonymous must not inherit ambient caller"
        );
        assert_eq!(
            promoted.attributed_input_responses.as_ref().unwrap()[0]
                .source_delivery_id
                .as_deref(),
            Some("accepted-source")
        );
        assert_eq!(
            promoted.attributed_input_responses.as_ref().unwrap()[0]
                .response
                .option_id
                .as_deref(),
            Some("approve")
        );
        for restricted in [
            StepInput {
                text_responses_disabled: true,
                ..input.clone()
            },
            StepInput {
                message: Some(UserContent::Parts(Vec::new())),
                ..input.clone()
            },
        ] {
            assert_eq!(
                promote_authenticated_typed_answers(
                    InputTextPolicy::HumanResponses,
                    &session,
                    Some(&restricted)
                )
                .unwrap(),
                Some(restricted)
            );
        }
        assert_eq!(
            promote_authenticated_typed_answers(
                InputTextPolicy::DelegatedMessages,
                &session,
                Some(&input)
            )
            .unwrap(),
            Some(input)
        );
    }
    use crate::hitl::approval_input_requests::get_approved_tools;
    use crate::hitl::pending_input_resolution::ResolutionOutcome;
    use crate::hitl::session_limit_input_requests::clear_pending_session_limit_prompt;
    use crate::input_request_resolution::ResolvedInputBatch;
    use crate::pending_input_batches::{
        LEGACY_PENDING_INPUT_BATCH_KEY, PendingInputBatchEvent, append_pending_input_batch,
        consume_deferred_step_input, get_pending_input_request_ids, has_deferred_step_input,
        has_pending_input_batch,
    };
    use crate::session_limit_continuation::create_session_limit_continuation_request;
    use crate::session_usage_limits::SessionUsageLimitViolation;
    use crate::types::SessionStateMap;
    use adam_protocol::{
        AssistantContentPart, AssistantMessageContent, InputDisplay, InputOption, InputRequestKind,
        InputResolutionOutcome, JsonObject, JsonValue, ToolCallActionRequest, ToolContentPart,
        ToolResultActionResult, ToolResultOutput, UserContent,
    };
    use serde_json::json;
    use std::collections::HashSet;

    fn object(value: JsonValue) -> JsonObject {
        value.as_object().cloned().expect("object")
    }

    fn create_harness_session() -> HarnessSession {
        HarnessSession {
            continuation_token: "test".into(),
            history: vec![ModelMessage::user_text("previous")].into(),
            session_id: "sess-test".into(),
            ..Default::default()
        }
    }

    fn previous() -> ModelMessage {
        ModelMessage::user_text("previous")
    }

    fn yes_no_options() -> Option<Vec<InputOption>> {
        Some(vec![
            InputOption {
                description: None,
                id: "approve".into(),
                label: "Yes".into(),
                style: None,
            },
            InputOption {
                description: None,
                id: "cancel".into(),
                label: "No".into(),
                style: None,
            },
        ])
    }

    fn approval_of(
        request_id: &str,
        call_id: &str,
        tool_name: &str,
        input: JsonValue,
    ) -> InputRequest {
        InputRequest {
            action: ToolCallActionRequest {
                parent_call_id: None,
                call_id: call_id.into(),
                input: object(input),
                kind: Default::default(),
                tool_name: tool_name.into(),
            },
            allow_freeform: Some(false),
            display: Some(InputDisplay::Confirmation),
            kind: InputRequestKind::ToolApproval,
            options: yes_no_options(),
            prompt: format!("Approve tool call: {tool_name}"),
            request_id: request_id.into(),
        }
    }

    fn bash_approval(request_id: &str, call_id: &str, command: &str) -> InputRequest {
        approval_of(request_id, call_id, "bash", json!({ "command": command }))
    }

    fn question_request(
        request_id: &str,
        call_id: &str,
        display: InputDisplay,
        options: Option<Vec<InputOption>>,
    ) -> InputRequest {
        InputRequest {
            action: ToolCallActionRequest {
                parent_call_id: None,
                call_id: call_id.into(),
                input: object(json!({ "prompt": "Pick one." })),
                kind: Default::default(),
                tool_name: "ask_question".into(),
            },
            allow_freeform: None,
            display: Some(display),
            kind: InputRequestKind::Question,
            options,
            prompt: "Pick one.".into(),
            request_id: request_id.into(),
        }
    }

    fn limit_request() -> InputRequest {
        create_session_limit_continuation_request(
            "sess-test",
            0,
            &SessionUsageLimitViolation::Input {
                limit: 12,
                used_tokens: 12,
            },
        )
    }

    fn assistant_tool_call(
        call_id: &str,
        tool_name: &str,
        input: JsonValue,
    ) -> AssistantContentPart {
        AssistantContentPart::ToolCall {
            tool_call_id: call_id.into(),
            tool_name: tool_name.into(),
            input,
            provider_executed: None,
            provider_options: None,
        }
    }

    fn approval_request_part(approval_id: &str, call_id: &str) -> AssistantContentPart {
        AssistantContentPart::ToolApprovalRequest {
            approval_id: approval_id.into(),
            tool_call_id: call_id.into(),
            is_automatic: None,
        }
    }

    fn assistant(parts: Vec<AssistantContentPart>) -> ModelMessage {
        ModelMessage::Assistant {
            content: AssistantMessageContent::Parts(parts),
            provider_options: None,
        }
    }

    fn batch_output(call_id: &str, tool_name: &str) -> ModelMessage {
        assistant(vec![assistant_tool_call(call_id, tool_name, json!({}))])
    }

    fn tool_message(parts: Vec<ToolContentPart>) -> ModelMessage {
        ModelMessage::Tool {
            content: parts,
            provider_options: None,
        }
    }

    fn question_result(
        call_id: &str,
        option_id: Option<&str>,
        text: Option<&str>,
    ) -> ToolContentPart {
        ToolContentPart::ToolResult {
            tool_call_id: call_id.into(),
            tool_name: "ask_question".into(),
            output: ToolResultOutput::Json {
                value: json!({
                    "optionId": option_id,
                    "text": text,
                    "status": "answered",
                }),
            },
            provider_options: None,
        }
    }

    fn response(request_id: &str, option_id: &str) -> InputResponse {
        InputResponse {
            option_id: Some(option_id.into()),
            request_id: request_id.into(),
            text: None,
        }
    }

    fn responses_input(responses: Vec<InputResponse>) -> StepInput {
        StepInput {
            input_responses: Some(responses),
            ..Default::default()
        }
    }

    fn message_input(message: &str) -> StepInput {
        StepInput {
            message: Some(UserContent::Text(message.into())),
            ..Default::default()
        }
    }

    fn append(
        session: &HarnessSession,
        event: Option<PendingInputBatchEvent>,
        requests: Vec<InputRequest>,
        response_messages: Vec<ModelMessage>,
    ) -> HarnessSession {
        append_pending_input_batch(session, event, None, requests, None, response_messages)
    }

    fn append_with_policy_memory(
        session: &HarnessSession,
        event: Option<PendingInputBatchEvent>,
        requests: Vec<InputRequest>,
        response_messages: Vec<ModelMessage>,
    ) -> HarnessSession {
        use adam_definitions::approval::{
            Approval, ApprovalStatus, RememberRequest, approval_evaluation,
        };
        let mut context = adam_context::ContextContainer::new();
        context.set(
            &adam_context::keys::SESSION_KEY,
            adam_context::keys::Session {
                auth: Default::default(),
                parent: None,
                session_id: session.session_id.clone(),
                turn: adam_protocol::SessionTurn {
                    id: "turn".into(),
                    sequence: 1,
                },
            },
        );
        adam_context::with_context(&adam_context::share(context), || {
            for request in &requests {
                let mut tool = crate::execute_tool::HarnessToolDefinition::new(
                    &request.action.tool_name,
                    "test",
                    Default::default(),
                );
                tool.approval = Some(Approval::Policy(std::sync::Arc::new(|context| {
                    Box::pin(async move {
                        let evaluation = approval_evaluation(&context).unwrap();
                        let key = context
                            .tool_input
                            .as_ref()
                            .and_then(|input| input.get("workspace"))
                            .and_then(JsonValue::as_str)
                            .unwrap_or("once");
                        Ok(evaluation.ask(RememberRequest {
                            key: key.into(),
                            state: None,
                        }))
                    })
                })));
                let tools = crate::tools::build_tool_set_from_definitions(
                    &HashSet::new(),
                    &crate::background_tools::create_background_tool_call_batch(),
                    None,
                    None,
                    &[tool],
                )
                .unwrap();
                assert_eq!(
                    futures::executor::block_on(crate::tools::resolve_tool_approval(
                        &tools,
                        &request.action.tool_name,
                        &request.action.call_id,
                        &JsonValue::Object(request.action.input.clone()),
                        None,
                    ))
                    .unwrap(),
                    Some(ApprovalStatus::UserApproval)
                );
            }
            append(session, event, requests, response_messages)
        })
    }

    fn resolve(
        session: &HarnessSession,
        step_input: Option<&StepInput>,
    ) -> crate::hitl::pending_input_resolution::ResolvePendingInputResult {
        resolve_pending_input(false, None, None, None, false, session, step_input)
            .expect("resolves")
    }

    fn resolve_with_key(
        session: &HarnessSession,
        step_input: Option<&StepInput>,
        resolve_approval_key: ResolveApprovalKeyFn<'_>,
    ) -> crate::hitl::pending_input_resolution::ResolvePendingInputResult {
        resolve_pending_input(
            false,
            None,
            Some(resolve_approval_key),
            None,
            false,
            session,
            step_input,
        )
        .expect("resolves")
    }

    fn resolve_internal_step(
        session: &HarnessSession,
        active_turn_id: &str,
    ) -> crate::hitl::pending_input_resolution::ResolvePendingInputResult {
        resolve_pending_input(false, None, None, Some(active_turn_id), true, session, None)
            .expect("resolves")
    }

    fn ids(values: &[&str]) -> HashSet<String> {
        values.iter().map(|value| value.to_string()).collect()
    }

    fn outcomes(
        batches: &[ResolvedInputBatch],
    ) -> Vec<(
        PendingInputBatchEvent,
        Vec<(InputResolutionOutcome, String, Option<InputResponse>)>,
    )> {
        batches
            .iter()
            .map(|batch| {
                (
                    batch.event.clone(),
                    batch
                        .inputs
                        .iter()
                        .map(|input| {
                            (
                                input.outcome,
                                input.request.request_id.clone(),
                                input.response.clone(),
                            )
                        })
                        .collect(),
                )
            })
            .collect()
    }

    // ---------------------------------------------------------------------------------------
    // hasStepInput
    // ---------------------------------------------------------------------------------------

    #[test]
    fn returns_false_when_input_is_undefined() {
        assert!(!has_step_input(None));
    }

    #[test]
    fn returns_false_when_input_has_no_message() {
        assert!(!has_step_input(Some(&StepInput::default())));
    }

    #[test]
    fn returns_true_when_input_has_a_message() {
        assert!(has_step_input(Some(&message_input("hello"))));
    }

    // ---------------------------------------------------------------------------------------
    // resolvePendingInput
    // ---------------------------------------------------------------------------------------

    #[test]
    fn keeps_approvals_pending_when_another_request_is_answered_first() {
        let session = append(
            &create_harness_session(),
            None,
            vec![
                question_request("question-call", "question-call", InputDisplay::Select, None),
                bash_approval("approval-1", "approval-call", "rm -rf /tmp/demo"),
            ],
            vec![assistant(vec![
                AssistantContentPart::Text {
                    text: "Need input.".into(),
                    provider_options: None,
                },
                assistant_tool_call(
                    "question-call",
                    "ask_question",
                    json!({ "prompt": "Pick one." }),
                ),
            ])],
        );

        let result = resolve(
            &session,
            Some(&responses_input(vec![response("question-call", "yes")])),
        );

        assert_eq!(result.outcome, ResolutionOutcome::Unresolved);
        assert_eq!(result.messages, vec![previous()]);
        assert!(has_deferred_step_input(&result.session));

        let (deferred, _) = consume_deferred_step_input(&result.session, None, false);
        assert_eq!(
            deferred,
            Some(responses_input(vec![response("question-call", "yes")]))
        );
    }

    #[test]
    fn resolves_freeform_question_input_from_a_follow_up_message() {
        let session = append(
            &create_harness_session(),
            None,
            vec![question_request(
                "question-call",
                "question-call",
                InputDisplay::Text,
                None,
            )],
            vec![assistant(vec![
                AssistantContentPart::Text {
                    text: "Need input.".into(),
                    provider_options: None,
                },
                assistant_tool_call(
                    "question-call",
                    "ask_question",
                    json!({ "prompt": "Pick one." }),
                ),
            ])],
        );

        let result = resolve(&session, Some(&message_input("Ignore that and continue.")));

        assert_eq!(result.outcome, ResolutionOutcome::Resolved);
        assert_eq!(
            result.messages.last(),
            Some(&tool_message(vec![question_result(
                "question-call",
                None,
                Some("Ignore that and continue."),
            )]))
        );
    }

    #[test]
    fn defers_a_follow_up_message_until_after_tool_approvals_are_resolved() {
        let session = append(
            &create_harness_session(),
            None,
            vec![bash_approval(
                "approval-1",
                "approval-call",
                "rm -rf /tmp/demo",
            )],
            vec![assistant(vec![
                assistant_tool_call(
                    "approval-call",
                    "bash",
                    json!({ "command": "rm -rf /tmp/demo" }),
                ),
                approval_request_part("approval-1", "approval-call"),
            ])],
        );

        let mut step_input = responses_input(vec![response("approval-1", "cancel")]);
        step_input.message = Some(UserContent::Text("Ignore that and say hi instead.".into()));
        let result = resolve(&session, Some(&step_input));

        assert_eq!(result.outcome, ResolutionOutcome::Resolved);
        assert!(result.deferred_message);
        assert!(has_deferred_step_input(&result.session));

        let (deferred, next) = consume_deferred_step_input(&result.session, None, false);
        assert_eq!(
            deferred,
            Some(message_input("Ignore that and say hi instead."))
        );
        assert!(!has_deferred_step_input(&next));
    }

    #[test]
    fn held_question_answer_bypasses_only_a_cancelled_old_approval_tail() {
        for decisions in [vec![false], vec![true], vec![false, true]] {
            let base = create_harness_session();
            let standing = append(
                &base,
                None,
                vec![bash_approval("standing", "standing-call", "pwd")],
                vec![batch_output("standing-call", "bash")],
            );
            let session = append(
                &standing,
                Some(PendingInputBatchEvent {
                    sequence: 1,
                    step_index: 0,
                    turn_id: "turn_1".into(),
                }),
                vec![question_request(
                    "fresh-q",
                    "fresh-call",
                    InputDisplay::Select,
                    yes_no_options(),
                )],
                vec![batch_output("fresh-call", "ask_question")],
            );
            let session = crate::emission_state::set_harness_emission_state(
                &session,
                &crate::emission_state::HarnessEmissionState {
                    session_started: true,
                    sequence: 1,
                    turn_id: "turn_1".into(),
                    ..Default::default()
                },
            );
            let session = crate::prompt_selection::record_local_requests(&session).unwrap();
            assert!(
                crate::prompt_selection::current_question_hold(&session)
                    .unwrap()
                    .is_some()
            );
            let mut history = session.history.clone();
            history.push(tool_message(
                decisions
                    .iter()
                    .enumerate()
                    .map(|(i, approved)| ToolContentPart::ToolApprovalResponse {
                        approval_id: format!("settled-{i}"),
                        approved: *approved,
                        reason: None,
                    })
                    .collect(),
            ));
            let session = session.with_history(history.clone());
            let input = responses_input(vec![response("fresh-q", "approve")]);
            let result = resolve(&session, Some(&input));
            if decisions.contains(&true) {
                assert!(
                    result.resolved_inputs.is_empty(),
                    "approved or mixed work retains replay priority"
                );
                assert!(
                    get_pending_input_request_ids(result.session.state.as_ref())
                        .contains("fresh-q")
                );
                assert_eq!(
                    get_deferred_step_input(&result.session)
                        .unwrap()
                        .input_responses,
                    input.input_responses
                );
            } else {
                assert_eq!(result.resolved_inputs.len(), 1);
                assert_eq!(
                    result.resolved_inputs[0].inputs[0].request.request_id,
                    "fresh-q"
                );
                assert_eq!(
                    get_pending_input_request_ids(result.session.state.as_ref()),
                    ids(&["standing"])
                );
                assert!(
                    result.messages.starts_with(&history),
                    "retain actual cancelled approval history"
                );
            }
        }
    }

    #[test]
    fn cancelled_approval_tail_admits_new_input_only_when_no_approved_work_remains() {
        for decisions in [
            vec![],
            vec![false],
            vec![false, false],
            vec![true],
            vec![false, true],
        ] {
            let mut session = create_harness_session();
            if !decisions.is_empty() {
                session.history.push(tool_message(
                    decisions
                        .iter()
                        .enumerate()
                        .map(|(i, approved)| ToolContentPart::ToolApprovalResponse {
                            approval_id: format!("approval-{i}"),
                            approved: *approved,
                            reason: Some("retained decision".into()),
                        })
                        .collect(),
                ));
            }
            let history = session.history.clone();
            let input = message_input("first next request");
            let result = resolve(&session, Some(&input));
            let approved = decisions.contains(&true);
            assert_eq!(
                result.outcome,
                if approved {
                    ResolutionOutcome::Resolved
                } else {
                    ResolutionOutcome::Continue
                },
                "{decisions:?}"
            );
            assert_eq!(result.deferred_message, approved, "{decisions:?}");
            assert_eq!(
                get_deferred_step_input(&result.session),
                approved.then_some(input)
            );
            assert_eq!(result.messages, history, "decisions must remain in history");
        }
    }

    #[test]
    fn cancelled_approval_tail_preserves_isolation_of_a_remaining_approval_batch() {
        let mut session = append(
            &create_harness_session(),
            None,
            vec![bash_approval("pending", "pending-call", "pwd")],
            Vec::new(),
        );
        session
            .history
            .push(tool_message(vec![ToolContentPart::ToolApprovalResponse {
                approval_id: "cancelled".into(),
                approved: false,
                reason: None,
            }]));
        let history = session.history.clone();
        let input = message_input("wait for the remaining approval");
        let result = resolve(&session, Some(&input));
        assert_eq!(result.outcome, ResolutionOutcome::Resolved);
        assert_eq!(result.messages, history);
        assert_eq!(
            get_pending_input_batches(result.session.state.as_ref()),
            get_pending_input_batches(session.state.as_ref())
        );
        assert_eq!(get_deferred_step_input(&result.session), Some(input));
    }

    #[test]
    fn defers_channel_context_until_after_tool_approvals_are_resolved() {
        let session = append(
            &create_harness_session(),
            None,
            vec![bash_approval("approval-1", "approval-call", "pwd")],
            vec![assistant(vec![
                assistant_tool_call("approval-call", "bash", json!({ "command": "pwd" })),
                approval_request_part("approval-1", "approval-call"),
            ])],
        );

        let context = "<linear_context>issue metadata</linear_context>";
        let mut step_input = responses_input(vec![response("approval-1", "approve")]);
        step_input.context = Some(vec![context.into()]);
        let result = resolve(&session, Some(&step_input));

        assert_eq!(result.outcome, ResolutionOutcome::Resolved);
        assert!(matches!(
            result.messages.last(),
            Some(ModelMessage::Tool { .. })
        ));
        assert!(has_deferred_step_input(&result.session));

        let (deferred, next) = consume_deferred_step_input(&result.session, None, false);
        assert_eq!(
            deferred,
            Some(StepInput {
                context: Some(vec![context.into()]),
                ..Default::default()
            })
        );
        assert!(!has_deferred_step_input(&next));
    }

    #[test]
    fn resolves_approval_when_follow_up_text_matches_an_option() {
        let session = append(
            &create_harness_session(),
            None,
            vec![bash_approval("approval-1", "approval-call", "pwd")],
            vec![assistant(vec![
                assistant_tool_call("approval-call", "bash", json!({ "command": "pwd" })),
                approval_request_part("approval-1", "approval-call"),
            ])],
        );

        let result = resolve(&session, Some(&message_input("approve")));

        assert_eq!(result.outcome, ResolutionOutcome::Resolved);
        assert!(!result.deferred_message);
        assert!(result.consumed_message);
        assert_eq!(
            result.messages.last(),
            Some(&tool_message(vec![ToolContentPart::ToolApprovalResponse {
                approval_id: "approval-1".into(),
                approved: true,
                reason: None,
            }]))
        );
        assert!(get_approved_tools(&result.session, None).contains("bash"));
        assert!(!has_deferred_step_input(&result.session));
    }

    #[test]
    fn records_compound_approval_key_when_resolve_approval_key_is_provided() {
        let session = append(
            &create_harness_session(),
            None,
            vec![approval_of(
                "approval-1",
                "approval-call",
                "vercel__list_projects",
                json!({ "teamId": "team_abc", "limit": 10 }),
            )],
            vec![assistant(vec![
                assistant_tool_call(
                    "approval-call",
                    "vercel__list_projects",
                    json!({ "teamId": "team_abc", "limit": 10 }),
                ),
                approval_request_part("approval-1", "approval-call"),
            ])],
        );

        let key = |request: &InputRequest| {
            request
                .action
                .input
                .get("teamId")
                .and_then(JsonValue::as_str)
                .map(|team| format!("{}:{team}", request.action.tool_name))
        };
        let key_ref: ResolveApprovalKeyFn<'_> = &key;
        let result = resolve_with_key(
            &session,
            Some(&responses_input(vec![response("approval-1", "approve")])),
            key_ref,
        );

        assert_eq!(result.outcome, ResolutionOutcome::Resolved);
        let approved = get_approved_tools(&result.session, Some(key_ref));
        assert!(approved.contains("vercel__list_projects:team_abc"));
        assert!(!approved.contains("vercel__list_projects"));
    }

    #[test]
    fn emits_a_matching_execution_denied_tool_result_when_the_user_explicitly_denies_an_approval() {
        let session = append(
            &create_harness_session(),
            None,
            vec![bash_approval("approval-1", "approval-call", "pwd")],
            vec![assistant(vec![
                assistant_tool_call("approval-call", "bash", json!({ "command": "pwd" })),
                approval_request_part("approval-1", "approval-call"),
            ])],
        );

        let result = resolve(
            &session,
            Some(&responses_input(vec![response("approval-1", "cancel")])),
        );

        assert_eq!(result.outcome, ResolutionOutcome::Resolved);
        assert_eq!(
            result.messages.last(),
            Some(&tool_message(vec![
                ToolContentPart::ToolApprovalResponse {
                    approval_id: "approval-1".into(),
                    approved: false,
                    reason: Some("Tool execution was denied.".into()),
                },
                ToolContentPart::ToolResult {
                    tool_call_id: "approval-call".into(),
                    tool_name: "bash".into(),
                    output: ToolResultOutput::ExecutionDenied {
                        reason: Some("Tool execution was denied.".into()),
                    },
                    provider_options: None,
                },
            ]))
        );
    }

    #[test]
    fn returns_a_rejected_action_for_an_acp_denial() {
        let event = PendingInputBatchEvent {
            sequence: 5,
            step_index: 1,
            turn_id: "turn_0".into(),
        };
        let session = append(
            &create_harness_session(),
            Some(event.clone()),
            vec![bash_approval("approval-1", "approval-call", "pwd")],
            Vec::new(),
        );

        let result = resolve(
            &session,
            Some(&responses_input(vec![response("approval-1", "deny")])),
        );

        assert_eq!(result.outcome, ResolutionOutcome::Resolved);
        assert_eq!(result.rejected_actions.len(), 1);
        assert_eq!(result.rejected_actions[0].event, event);
        assert_eq!(
            result.rejected_actions[0].results,
            vec![ToolResultActionResult {
                parent_call_id: None,
                call_id: "approval-call".into(),
                is_error: Some(true),
                kind: Default::default(),
                output: json!({
                    "approval": { "requestId": "approval-1", "status": "denied" },
                    "code": "TOOL_EXECUTION_DENIED",
                    "message": "Tool execution was denied.",
                    "tool": { "result": "not_run" },
                }),
                tool_name: "bash".into(),
            }]
        );
        assert_eq!(
            outcomes(&result.resolved_inputs),
            vec![(
                event,
                vec![(
                    InputResolutionOutcome::Denied,
                    "approval-1".to_string(),
                    Some(response("approval-1", "deny")),
                )],
            )]
        );
    }

    #[test]
    fn does_not_return_a_rejected_action_when_an_approval_is_granted() {
        let event = PendingInputBatchEvent {
            sequence: 5,
            step_index: 1,
            turn_id: "turn_0".into(),
        };
        let session = append(
            &create_harness_session(),
            Some(event.clone()),
            vec![bash_approval("approval-1", "approval-call", "pwd")],
            Vec::new(),
        );

        let result = resolve(
            &session,
            Some(&responses_input(vec![response("approval-1", "approve")])),
        );

        assert_eq!(result.outcome, ResolutionOutcome::Resolved);
        assert!(result.rejected_actions.is_empty());
        assert_eq!(
            outcomes(&result.resolved_inputs),
            vec![(
                event,
                vec![(
                    InputResolutionOutcome::Approved,
                    "approval-1".to_string(),
                    Some(response("approval-1", "approve")),
                )],
            )]
        );
    }

    #[test]
    fn does_not_retain_approval_when_a_deferred_response_is_superseded() {
        let session = append(
            &create_harness_session(),
            Some(PendingInputBatchEvent {
                sequence: 5,
                step_index: 1,
                turn_id: "turn_0".into(),
            }),
            vec![
                bash_approval("approval-1", "call-1", "pwd"),
                bash_approval("approval-2", "call-2", "pwd"),
            ],
            Vec::new(),
        );

        let partial = resolve(
            &session,
            Some(&responses_input(vec![response("approval-1", "approve")])),
        );
        let (input, deferred_session) = consume_deferred_step_input(
            &partial.session,
            Some(responses_input(vec![
                response("approval-1", "cancel"),
                response("approval-2", "approve"),
            ])),
            false,
        );
        let key = |request: &InputRequest| Some(request.request_id.clone());
        let key_ref: ResolveApprovalKeyFn<'_> = &key;
        let result = resolve_with_key(&deferred_session, input.as_ref(), key_ref);

        assert_eq!(
            get_approved_tools(&result.session, Some(key_ref)),
            ids(&["approval-2"])
        );
        assert_eq!(
            result.rejected_actions[0]
                .results
                .iter()
                .map(|result| result.call_id.as_str())
                .collect::<Vec<_>>(),
            vec!["call-1"]
        );
    }

    #[test]
    fn retires_a_pending_approval_when_an_unrelated_follow_up_message_steers() {
        let session = append(
            &create_harness_session(),
            Some(PendingInputBatchEvent {
                sequence: 7,
                step_index: 2,
                turn_id: "turn_1".into(),
            }),
            vec![bash_approval("approval-1", "approval-call", "pwd")],
            Vec::new(),
        );

        let result = resolve(
            &session,
            Some(&message_input("Never mind, do something else.")),
        );

        assert_eq!(result.outcome, ResolutionOutcome::Continue);
        assert_eq!(result.rejected_actions.len(), 1);
        assert_eq!(
            result.rejected_actions[0].results[0].output["approval"]["status"],
            "ignored"
        );
        assert!(!has_deferred_step_input(&result.session));
        assert!(get_pending_input_request_ids(result.session.state.as_ref()).is_empty());
    }

    #[test]
    fn preserves_context_only_input_while_a_pending_batch_stays_open() {
        let mut request = bash_approval("approval-1", "approval-call", "pwd");
        request.allow_freeform = None;
        request.display = None;
        request.options = None;
        let session = append(&create_harness_session(), None, vec![request], Vec::new());

        let step_input = StepInput {
            context: Some(vec!["channel context".into()]),
            ..Default::default()
        };
        let result = resolve(&session, Some(&step_input));
        let (deferred, _) = consume_deferred_step_input(&result.session, None, false);

        assert_eq!(result.outcome, ResolutionOutcome::Unresolved);
        assert_eq!(
            deferred,
            Some(StepInput {
                context: Some(vec!["channel context".into()]),
                ..Default::default()
            })
        );
    }

    #[test]
    fn falls_back_to_tool_name_when_no_approval_key_is_provided() {
        let session = append(
            &create_harness_session(),
            None,
            vec![bash_approval("approval-1", "approval-call", "rm -rf /tmp")],
            vec![assistant(vec![
                assistant_tool_call("approval-call", "bash", json!({ "command": "rm -rf /tmp" })),
                approval_request_part("approval-1", "approval-call"),
            ])],
        );

        let result = resolve(
            &session,
            Some(&responses_input(vec![response("approval-1", "approve")])),
        );

        assert_eq!(result.outcome, ResolutionOutcome::Resolved);
        assert!(get_approved_tools(&result.session, None).contains("bash"));
    }

    fn resolve_delegated(
        session: &HarnessSession,
        input: Option<&StepInput>,
    ) -> ResolvePendingInputResult {
        resolve_pending_input_with_text_policy(
            InputTextPolicy::DelegatedMessages,
            false,
            None,
            None,
            None,
            false,
            session,
            input,
        )
        .expect("delegated input resolves")
    }

    #[test]
    fn delegated_text_cannot_approve_answer_dismiss_or_continue_even_after_queue_replay() {
        let cases = [
            (bash_approval("approval-1", "call-1", "pwd"), "approve"),
            (bash_approval("approval-1", "call-1", "pwd"), "1"),
            (collection_question("question-1", "call-1"), "red"),
            (
                collection_question("question-1", "call-1"),
                "do something else",
            ),
            (
                question_request("question-1", "call-1", InputDisplay::Text, None),
                "freeform answer",
            ),
            (limit_request(), "continue"),
        ];
        for (request, message) in cases {
            let session = append(
                &create_harness_session(),
                None,
                vec![request.clone()],
                Vec::new(),
            );
            let input = message_input(message);
            let result = resolve_delegated(&session, Some(&input));
            assert_eq!(result.outcome, ResolutionOutcome::Unresolved, "{message}");
            assert_eq!(result.limit_continuation, None);
            assert!(!result.consumed_message);
            assert!(result.resolved_inputs.is_empty());
            assert!(get_approved_tools(&result.session, None).is_empty());
            assert_eq!(
                get_pending_input_request_ids(result.session.state.as_ref()),
                ids(&[&request.request_id])
            );

            // A durable queue round trip must not turn delegated text into a human answer.
            let restored: HarnessSession =
                serde_json::from_value(serde_json::to_value(&result.session).unwrap()).unwrap();
            let (queued, resumed_session) = consume_deferred_step_input(&restored, None, false);
            assert_eq!(queued, Some(input));
            let replayed = resolve_delegated(&resumed_session, queued.as_ref());
            assert_eq!(
                replayed.outcome,
                ResolutionOutcome::Unresolved,
                "queued {message}"
            );
            assert_eq!(
                get_pending_input_request_ids(replayed.session.state.as_ref()),
                ids(&[&request.request_id])
            );
            assert!(replayed.resolved_inputs.is_empty());
        }
    }

    #[test]
    fn controls_only_text_cannot_approve_after_coalescing_and_cold_replay() {
        let resolve_deferred = |session: &HarnessSession, input: &StepInput| {
            resolve_pending_input_with_text_policy(
                InputTextPolicy::HumanResponses,
                true,
                None,
                None,
                None,
                false,
                session,
                Some(input),
            )
            .unwrap()
        };
        for (request, message) in [
            (bash_approval("approval-1", "call-1", "pwd"), "approve"),
            (limit_request(), "continue"),
        ] {
            let session = append(
                &create_harness_session(),
                None,
                vec![request.clone()],
                Vec::new(),
            );
            let input = StepInput {
                text_responses_disabled: true,
                ..message_input(message)
            };
            let result = resolve_deferred(&session, &input);
            assert_eq!(result.outcome, ResolutionOutcome::Unresolved, "{message}");
            assert!(!result.consumed_message);
            assert!(result.resolved_inputs.is_empty());
            let restored: HarnessSession =
                serde_json::from_value(serde_json::to_value(&result.session).unwrap()).unwrap();
            let (queued, resumed_session) = consume_deferred_step_input(&restored, None, false);
            assert_eq!(queued, Some(input));
            let combined = crate::messages::coalesce_turn_inputs(
                &queued.unwrap(),
                &message_input("more context"),
            );
            assert!(combined.text_responses_disabled);
            let replayed = resolve_deferred(&resumed_session, &combined);
            assert_eq!(replayed.outcome, ResolutionOutcome::Unresolved);
            assert_eq!(
                get_pending_input_request_ids(replayed.session.state.as_ref()),
                ids(&[&request.request_id])
            );
        }
    }

    #[test]
    fn controls_only_question_text_can_steer_without_answering() {
        for message in ["red", "do something else"] {
            let session = append(
                &create_harness_session(),
                None,
                vec![collection_question("question-1", "call-1")],
                Vec::new(),
            );
            let input = StepInput {
                text_responses_disabled: true,
                ..message_input(message)
            };
            let result = resolve(&session, Some(&input));
            assert_eq!(result.outcome, ResolutionOutcome::Resolved);
            assert!(
                !result.consumed_message,
                "message remains ordinary turn input"
            );
            assert!(!has_pending_input_batch(result.session.state.as_ref()));
            let ModelMessage::Tool { content, .. } = result.messages.last().unwrap() else {
                panic!("question has an ignored result")
            };
            let ToolContentPart::ToolResult {
                output: ToolResultOutput::Json { value },
                ..
            } = &content[0]
            else {
                panic!("question result JSON expected")
            };
            assert_eq!(value, &json!({"status":"ignored"}));
        }
    }

    #[test]
    fn controls_only_input_preserves_structured_answers() {
        for (request, option) in [
            (bash_approval("approval-1", "call-1", "pwd"), "approve"),
            (collection_question("question-1", "call-1"), "red"),
        ] {
            let input = StepInput {
                text_responses_disabled: true,
                ..responses_input(vec![response(&request.request_id, option)])
            };
            let session = append(&create_harness_session(), None, vec![request], Vec::new());
            let result = resolve(&session, Some(&input));
            assert_eq!(result.outcome, ResolutionOutcome::Resolved);
            assert!(!has_pending_input_batch(result.session.state.as_ref()));
        }
    }

    #[test]
    fn root_text_still_approves_answers_dismisses_and_continues() {
        for (request, message) in [
            (bash_approval("approval-1", "call-1", "pwd"), "approve"),
            (collection_question("question-1", "call-1"), "red"),
            (
                collection_question("question-1", "call-1"),
                "do something else",
            ),
            (limit_request(), "continue"),
        ] {
            let session = append(&create_harness_session(), None, vec![request], Vec::new());
            let result = resolve(&session, Some(&message_input(message)));
            assert_eq!(result.outcome, ResolutionOutcome::Resolved, "{message}");
            assert!(!has_pending_input_batch(result.session.state.as_ref()));
        }
    }

    #[test]
    fn delegated_policy_preserves_structured_human_answers() {
        for (request, option) in [
            (bash_approval("approval-1", "call-1", "pwd"), "approve"),
            (collection_question("question-1", "call-1"), "red"),
            (limit_request(), "continue"),
        ] {
            let input = responses_input(vec![response(&request.request_id, option)]);
            let session = append(&create_harness_session(), None, vec![request], Vec::new());
            let result = resolve_delegated(&session, Some(&input));
            assert_eq!(result.outcome, ResolutionOutcome::Resolved, "{option}");
            assert!(!has_pending_input_batch(result.session.state.as_ref()));
        }
    }

    #[test]
    fn framework_task_text_cannot_resolve_a_root_sessions_human_prompt() {
        let session = create_limit_batch_session();
        let input = StepInput {
            framework_message_kind: Some(adam_protocol::UserMessageKind::ExecutionBackgroundTask),
            ..message_input("continue")
        };
        let result = resolve(&session, Some(&input));
        assert_eq!(result.outcome, ResolutionOutcome::Unresolved);
        assert_eq!(result.limit_continuation, None);
        assert!(has_pending_input_batch(result.session.state.as_ref()));
    }

    // ---------------------------------------------------------------------------------------
    // pending input batch collection
    // ---------------------------------------------------------------------------------------

    fn collection_approval(request_id: &str, call_id: &str) -> InputRequest {
        bash_approval(request_id, call_id, "pwd")
    }

    fn collection_question(request_id: &str, call_id: &str) -> InputRequest {
        question_request(
            request_id,
            call_id,
            InputDisplay::Select,
            Some(vec![
                InputOption {
                    description: None,
                    id: "red".into(),
                    label: "Red".into(),
                    style: None,
                },
                InputOption {
                    description: None,
                    id: "blue".into(),
                    label: "Blue".into(),
                    style: None,
                },
            ]),
        )
    }

    #[test]
    fn reads_a_legacy_singleton_batch_and_rewrites_it_as_a_list() {
        let mut state = SessionStateMap::new();
        state.insert(
            LEGACY_PENDING_INPUT_BATCH_KEY.into(),
            json!({
                "requests": [collection_approval("approval-1", "call-1")],
                "responseMessages": [batch_output("call-1", "bash")],
            }),
        );
        let legacy_session = HarnessSession {
            state: Some(state),
            ..create_harness_session()
        };

        assert_eq!(
            get_pending_input_request_ids(legacy_session.state.as_ref()),
            ids(&["approval-1"])
        );

        let appended = append(
            &legacy_session,
            None,
            vec![collection_question("question-1", "call-2")],
            vec![batch_output("call-2", "ask_question")],
        );
        assert_eq!(
            appended
                .state
                .as_ref()
                .and_then(|state| state.get(LEGACY_PENDING_INPUT_BATCH_KEY)),
            None
        );
        assert_eq!(
            get_pending_input_request_ids(appended.state.as_ref()),
            ids(&["approval-1", "question-1"])
        );

        let result = resolve(
            &legacy_session,
            Some(&responses_input(vec![response("approval-1", "approve")])),
        );
        assert_eq!(result.outcome, ResolutionOutcome::Resolved);
        assert_eq!(
            result
                .session
                .state
                .as_ref()
                .and_then(|state| state.get(LEGACY_PENDING_INPUT_BATCH_KEY)),
            None
        );
        assert!(!has_pending_input_batch(result.session.state.as_ref()));
    }

    #[test]
    fn keeps_earlier_batches_open_while_a_later_batch_resolves() {
        let mut session = append(
            &create_harness_session(),
            None,
            vec![collection_approval("approval-1", "call-1")],
            vec![batch_output("call-1", "bash")],
        );
        session = append(
            &session,
            None,
            vec![collection_question("question-1", "call-2")],
            vec![batch_output("call-2", "ask_question")],
        );

        let answered = resolve(
            &session,
            Some(&responses_input(vec![response("question-1", "red")])),
        );
        assert_eq!(answered.outcome, ResolutionOutcome::Resolved);
        assert_eq!(
            get_pending_input_request_ids(answered.session.state.as_ref()),
            ids(&["approval-1"])
        );
        assert_eq!(
            answered.messages,
            vec![
                previous(),
                batch_output("call-2", "ask_question"),
                tool_message(vec![question_result("call-2", Some("red"), None)]),
            ]
        );

        let approved = resolve(
            &answered.session,
            Some(&responses_input(vec![response("approval-1", "approve")])),
        );
        assert_eq!(approved.outcome, ResolutionOutcome::Resolved);
        assert!(!has_pending_input_batch(approved.session.state.as_ref()));
    }

    #[test]
    fn resolves_only_the_first_approval_bearing_batch_and_defers_later_responses() {
        let mut session = append(
            &create_harness_session(),
            None,
            vec![collection_approval("approval-1", "call-1")],
            vec![batch_output("call-1", "bash")],
        );
        session = append(
            &session,
            None,
            vec![collection_approval("approval-2", "call-2")],
            vec![batch_output("call-2", "bash")],
        );

        let first = resolve(
            &session,
            Some(&responses_input(vec![
                response("approval-1", "approve"),
                response("approval-2", "approve"),
            ])),
        );

        assert_eq!(first.outcome, ResolutionOutcome::Resolved);
        assert_eq!(
            first.messages,
            vec![
                previous(),
                batch_output("call-1", "bash"),
                tool_message(vec![ToolContentPart::ToolApprovalResponse {
                    approval_id: "approval-1".into(),
                    approved: true,
                    reason: None,
                }]),
            ]
        );
        assert_eq!(
            get_pending_input_request_ids(first.session.state.as_ref()),
            ids(&["approval-2"])
        );

        let (deferred, deferred_session) = consume_deferred_step_input(&first.session, None, false);
        assert_eq!(
            deferred,
            Some(responses_input(vec![response("approval-2", "approve")]))
        );

        let second = resolve(&deferred_session, deferred.as_ref());
        assert_eq!(second.outcome, ResolutionOutcome::Resolved);
        assert_eq!(
            second.messages.last(),
            Some(&tool_message(vec![ToolContentPart::ToolApprovalResponse {
                approval_id: "approval-2".into(),
                approved: true,
                reason: None,
            }]))
        );
        assert!(!has_pending_input_batch(second.session.state.as_ref()));
    }

    #[test]
    fn does_not_apply_an_approval_grant_to_already_pending_calls_with_the_same_key() {
        let mut session = create_harness_session();
        for index in 1..=3 {
            session = append_with_policy_memory(
                &session,
                None,
                vec![collection_approval(
                    &format!("approval-{index}"),
                    &format!("call-{index}"),
                )],
                vec![batch_output(&format!("call-{index}"), "bash")],
            );
        }

        let first = resolve(
            &session,
            Some(&responses_input(vec![response("approval-1", "approve")])),
        );

        assert_eq!(first.outcome, ResolutionOutcome::Resolved);
        assert_eq!(get_approved_tools(&first.session, None), HashSet::new());
        assert_eq!(
            get_pending_input_request_ids(first.session.state.as_ref()),
            ids(&["approval-2", "approval-3"])
        );

        let second = resolve(
            &first.session,
            Some(&responses_input(vec![response("approval-2", "cancel")])),
        );
        assert_eq!(get_approved_tools(&second.session, None), HashSet::new());
        assert_eq!(
            get_pending_input_request_ids(second.session.state.as_ref()),
            ids(&["approval-3"])
        );

        let third = resolve(
            &second.session,
            Some(&responses_input(vec![response("approval-3", "cancel")])),
        );
        assert_eq!(get_approved_tools(&third.session, None), HashSet::new());
        let remembered = crate::approval_memory::approval_memory(&third.session);
        assert!(remembered.pending.is_empty());
        assert_eq!(remembered.remembered.len(), 1);
        assert_eq!(
            remembered.remembered.values().next().unwrap().outcome,
            adam_definitions::approval::RememberedApprovalOutcome::Declined
        );
        assert!(!has_pending_input_batch(third.session.state.as_ref()));
    }

    #[test]
    fn keeps_approval_grants_independent_across_compound_keys() {
        let scoped = |request_id: &str, call_id: &str, workspace: &str| {
            approval_of(
                request_id,
                call_id,
                "notion__notion-update-page",
                json!({ "workspace": workspace }),
            )
        };
        let key = |request: &InputRequest| {
            Some(format!(
                "{}:{}",
                request.action.tool_name,
                request
                    .action
                    .input
                    .get("workspace")
                    .and_then(JsonValue::as_str)
                    .unwrap_or("undefined")
            ))
        };
        let mut session = append_with_policy_memory(
            &create_harness_session(),
            None,
            vec![scoped("approval-1", "call-1", "workspace-a")],
            vec![batch_output("call-1", "notion__notion-update-page")],
        );
        session = append_with_policy_memory(
            &session,
            None,
            vec![scoped("approval-2", "call-2", "workspace-b")],
            vec![batch_output("call-2", "notion__notion-update-page")],
        );
        session = append_with_policy_memory(
            &session,
            None,
            vec![scoped("approval-3", "call-3", "workspace-a")],
            vec![batch_output("call-3", "notion__notion-update-page")],
        );

        let key_ref: ResolveApprovalKeyFn<'_> = &key;
        let first = resolve_with_key(
            &session,
            Some(&responses_input(vec![response("approval-1", "approve")])),
            key_ref,
        );

        assert_eq!(
            get_approved_tools(&first.session, Some(key_ref)),
            HashSet::new()
        );
        assert_eq!(
            get_pending_input_request_ids(first.session.state.as_ref()),
            ids(&["approval-2", "approval-3"])
        );

        let second = resolve_with_key(
            &first.session,
            Some(&responses_input(vec![response("approval-3", "cancel")])),
            key_ref,
        );

        assert_eq!(
            get_approved_tools(&second.session, Some(key_ref)),
            HashSet::new()
        );
        assert_eq!(
            get_pending_input_request_ids(second.session.state.as_ref()),
            ids(&["approval-2"])
        );
        let remembered = crate::approval_memory::approval_memory(&second.session);
        assert_eq!(remembered.remembered.len(), 1);
        assert_eq!(
            remembered.remembered.values().next().unwrap().outcome,
            adam_definitions::approval::RememberedApprovalOutcome::Declined
        );
        assert_eq!(remembered.pending.len(), 1);
        let third = resolve_with_key(
            &second.session,
            Some(&responses_input(vec![response("approval-2", "approve")])),
            key_ref,
        );
        let remembered = crate::approval_memory::approval_memory(&third.session);
        assert!(remembered.pending.is_empty());
        assert_eq!(remembered.remembered.len(), 2);
        assert_eq!(
            remembered
                .remembered
                .values()
                .filter(|entry| entry.outcome
                    == adam_definitions::approval::RememberedApprovalOutcome::Accepted)
                .count(),
            1
        );
        assert_eq!(
            remembered
                .remembered
                .values()
                .filter(|entry| entry.outcome
                    == adam_definitions::approval::RememberedApprovalOutcome::Declined)
                .count(),
            1
        );
    }

    #[test]
    fn steering_retires_approvals_and_resolves_the_remaining_question() {
        let mut session = append(
            &create_harness_session(),
            None,
            vec![collection_approval("approval-1", "call-1")],
            vec![batch_output("call-1", "bash")],
        );
        session = append(
            &session,
            None,
            vec![collection_question("question-1", "call-2")],
            vec![batch_output("call-2", "ask_question")],
        );

        let result = resolve(&session, Some(&message_input("keep going")));

        assert_eq!(result.outcome, ResolutionOutcome::Resolved);
        assert!(!has_deferred_step_input(&result.session));
        assert!(get_pending_input_request_ids(result.session.state.as_ref()).is_empty());
    }

    #[test]
    fn continues_an_internal_step_past_hitl_emitted_by_an_older_turn() {
        let session = append(
            &create_harness_session(),
            Some(PendingInputBatchEvent {
                sequence: 5,
                step_index: 1,
                turn_id: "turn_0".into(),
            }),
            vec![bash_approval("approval-1", "call-1", "pwd")],
            vec![batch_output("call-1", "bash")],
        );

        let result = resolve_internal_step(&session, "turn_1");

        assert_eq!(result.outcome, ResolutionOutcome::Continue);
        assert_eq!(
            get_pending_input_request_ids(result.session.state.as_ref()),
            ids(&["approval-1"])
        );
    }

    #[test]
    fn parks_when_the_current_turn_emitted_the_pending_hitl() {
        let session = append(
            &create_harness_session(),
            Some(PendingInputBatchEvent {
                sequence: 5,
                step_index: 1,
                turn_id: "turn_1".into(),
            }),
            vec![bash_approval("approval-1", "call-1", "pwd")],
            vec![batch_output("call-1", "bash")],
        );

        let result = resolve_internal_step(&session, "turn_1");

        assert_eq!(result.outcome, ResolutionOutcome::Unresolved);
        assert_eq!(
            get_pending_input_request_ids(result.session.state.as_ref()),
            ids(&["approval-1"])
        );
    }

    // ---------------------------------------------------------------------------------------
    // session-limit continuation batches
    // ---------------------------------------------------------------------------------------

    fn create_limit_batch_session() -> HarnessSession {
        append(
            &create_harness_session(),
            None,
            vec![limit_request()],
            Vec::new(),
        )
    }

    #[test]
    fn rejects_a_session_limit_batch_containing_a_model_anchored_request() {
        let session = append(
            &create_harness_session(),
            None,
            vec![
                limit_request(),
                bash_approval("approval-1", "call-1", "pwd"),
            ],
            Vec::new(),
        );

        let error = resolve_pending_input(false, None, None, None, false, &session, None)
            .expect_err("mixed session-limit batches are refused");
        assert_eq!(
            error.to_string(),
            "Session-limit pending input batches must contain only session-limit requests."
        );
    }

    #[test]
    fn resolves_a_continue_answer_without_appending_tool_messages() {
        let result = resolve(
            &create_limit_batch_session(),
            Some(&responses_input(vec![response(
                "sess-test:0:limit:input:12",
                "continue",
            )])),
        );

        assert_eq!(result.outcome, ResolutionOutcome::Resolved);
        assert_eq!(result.limit_continuation, Some(true));
        assert_eq!(result.messages, vec![previous()]);
    }

    #[test]
    fn resolves_a_stop_answer_as_not_granted() {
        let result = resolve(
            &create_limit_batch_session(),
            Some(&responses_input(vec![response(
                "sess-test:0:limit:input:12",
                "stop",
            )])),
        );

        assert_eq!(result.outcome, ResolutionOutcome::Resolved);
        assert_eq!(result.limit_continuation, Some(false));
        assert_eq!(result.messages, vec![previous()]);
    }

    #[test]
    fn keeps_the_prompt_pending_and_queues_a_plain_follow_up_message() {
        let result = resolve(
            &create_limit_batch_session(),
            Some(&message_input("also do this other thing")),
        );

        assert_eq!(result.outcome, ResolutionOutcome::Unresolved);
        assert_eq!(result.limit_continuation, None);
        assert_eq!(result.messages, vec![previous()]);
        assert!(has_deferred_step_input(&result.session));

        let (deferred, _) = consume_deferred_step_input(&result.session, None, false);
        assert_eq!(deferred, Some(message_input("also do this other thing")));
    }

    #[test]
    fn a_message_behind_a_session_limit_cannot_withdraw_the_approval_it_guards() {
        let session = append(
            &create_limit_batch_session(),
            None,
            vec![bash_approval("approval-1", "call-1", "pwd")],
            Vec::new(),
        );
        let result = resolve(&session, Some(&message_input("do something else")));
        assert_eq!(result.outcome, ResolutionOutcome::Unresolved);
        assert!(result.rejected_actions.is_empty());
        assert_eq!(
            get_pending_input_request_ids(result.session.state.as_ref()),
            ids(&["sess-test:0:limit:input:12", "approval-1"])
        );
    }

    #[test]
    fn matches_text_against_the_limit_batch_while_an_approval_batch_is_also_open() {
        let mut session = append(
            &create_harness_session(),
            None,
            vec![bash_approval("approval-1", "call-1", "pwd")],
            Vec::new(),
        );
        session = append(&session, None, vec![limit_request()], Vec::new());

        let result = resolve(&session, Some(&message_input("continue")));

        assert_eq!(result.outcome, ResolutionOutcome::Resolved);
        assert_eq!(result.limit_continuation, Some(true));
        assert!(result.consumed_message);
        assert_eq!(
            get_pending_input_request_ids(result.session.state.as_ref()),
            ids(&["approval-1"])
        );
        assert!(!has_deferred_step_input(&result.session));
    }

    #[test]
    fn defers_an_approval_response_while_the_limit_batch_remains_open() {
        let mut session = append(
            &create_harness_session(),
            None,
            vec![bash_approval("approval-1", "call-1", "pwd")],
            Vec::new(),
        );
        session = append(&session, None, vec![limit_request()], Vec::new());

        let result = resolve(
            &session,
            Some(&responses_input(vec![response("approval-1", "approve")])),
        );

        assert_eq!(result.outcome, ResolutionOutcome::Unresolved);
        assert_eq!(
            get_pending_input_request_ids(result.session.state.as_ref()),
            ids(&["approval-1", "sess-test:0:limit:input:12"])
        );
        let (deferred, _) = consume_deferred_step_input(&result.session, None, false);
        assert_eq!(
            deferred,
            Some(responses_input(vec![response("approval-1", "approve")]))
        );
    }

    // ---------------------------------------------------------------------------------------
    // clearPendingSessionLimitPrompt
    // ---------------------------------------------------------------------------------------

    #[test]
    fn drops_a_pending_batch_made_only_of_session_limit_continuation_prompts() {
        let session = create_limit_batch_session();
        let cleared = clear_pending_session_limit_prompt(&session);
        let result = resolve(&cleared, Some(&message_input("try again")));

        assert_eq!(result.outcome, ResolutionOutcome::Continue);
        assert!(!has_deferred_step_input(&cleared));
    }

    #[test]
    fn keeps_model_anchored_batches_tool_approvals_intact() {
        let session = append(
            &create_harness_session(),
            None,
            vec![bash_approval(
                "approval-1",
                "approval-call",
                "rm -rf /tmp/demo",
            )],
            Vec::new(),
        );

        let kept = clear_pending_session_limit_prompt(&session);
        let result = resolve(&kept, None);

        assert_eq!(
            get_pending_input_request_ids(result.session.state.as_ref()),
            ids(&["approval-1"])
        );
        assert_eq!(result.outcome, ResolutionOutcome::Unresolved);
        assert!(!has_deferred_step_input(&result.session));
    }

    #[test]
    fn is_a_no_op_without_a_pending_batch() {
        let session = create_harness_session();
        assert_eq!(clear_pending_session_limit_prompt(&session), session);
    }
}

#[cfg(test)]
#[path = "input_requests_budget_order_tests.rs"]
mod budget_order_tests;
