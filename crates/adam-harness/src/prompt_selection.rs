//! Native ownership for one-at-a-time typed answers and the channel's read-only prompt view.
use std::collections::{BTreeMap, BTreeSet};

use adam_channel::resolve_text::resolve_text_to_response;
use adam_context::current_context;
use adam_protocol::{AttributedInputResponse, InputRequest, InputRequestKind, InputResponse};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::approval_candidates::{
    APPROVAL_STATE_KEY, ActiveApprovalCandidate, ApprovalSettlementAuditRecord,
};
use crate::error::{HarnessError, HarnessResult};
use crate::pending_input_batches::{
    DEFERRED_STEP_INPUT_KEY, LEGACY_PENDING_INPUT_BATCH_KEY, PENDING_INPUT_BATCHES_KEY,
    PendingInputBatch, queue_deferred_step_input, try_get_pending_input_batches,
};
use crate::types::{HarnessSession, InputTextPolicy, StepInput};

const TYPED_QUESTIONS: &str = "eve.runtime.typedQuestionOrigins";

#[derive(Clone, Serialize, Deserialize)]
struct TypedQuestion {
    owner: String,
    response: String,
    attribution: String,
}

fn invalid() -> HarnessError {
    HarnessError::type_error("Invalid native pending prompt state")
}

fn batches(session: &HarnessSession) -> HarnessResult<Vec<PendingInputBatch>> {
    // This read is used to select a request. A malformed owner cannot mean an empty queue.
    if let Some(value) = session.state_value(PENDING_INPUT_BATCHES_KEY) {
        let values = value.as_array().ok_or_else(invalid)?;
        for value in values {
            serde_json::from_value::<PendingInputBatch>(value.clone()).map_err(|_| invalid())?;
        }
    } else if let Some(value) = session.state_value(LEGACY_PENDING_INPUT_BATCH_KEY) {
        serde_json::from_value::<PendingInputBatch>(value.clone()).map_err(|_| invalid())?;
    }
    try_get_pending_input_batches(session.state.as_ref())
}

fn deferred(session: &HarnessSession) -> HarnessResult<Option<StepInput>> {
    session
        .state_value(DEFERRED_STEP_INPUT_KEY)
        .map(|value| serde_json::from_value(value.clone()).map_err(|_| invalid()))
        .transpose()
}

fn origins(session: &HarnessSession) -> HarnessResult<BTreeMap<String, TypedQuestion>> {
    session
        .state_value(TYPED_QUESTIONS)
        .map(|value| serde_json::from_value(value.clone()).map_err(|_| invalid()))
        .transpose()
        .map(Option::unwrap_or_default)
}

fn owner(session: &HarnessSession, batch: &PendingInputBatch) -> HarnessResult<String> {
    // The saved native batch contains its original event coordinates, requester, descriptors,
    // and call input. Exact serialization binds classification to that owner, not a reused ID.
    let bytes = serde_json::to_vec(&("typed-question-v1", &session.session_id, batch))
        .map_err(|_| invalid())?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

fn digest(value: &impl Serialize) -> HarnessResult<String> {
    let bytes = serde_json::to_vec(value).map_err(|_| invalid())?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

fn response_ids(input: Option<&StepInput>) -> BTreeSet<String> {
    input
        .into_iter()
        .flat_map(|input| {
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
        })
        .cloned()
        .collect()
}

fn deferred_waiting_response_ids(
    session: &HarnessSession,
    pending: &[PendingInputBatch],
) -> HarnessResult<BTreeSet<String>> {
    let input = deferred(session)?;
    let mut ids = response_ids(input.as_ref());
    let current = crate::approval_delivery_coordinator::current_responder();
    ids.retain(|id| {
        let is_budget = pending
            .iter()
            .flat_map(|batch| &batch.requests)
            .any(|request| {
                request.request_id == *id && request.kind == InputRequestKind::SessionLimit
            });
        if !is_budget {
            return true;
        }
        let mut wrappers = input
            .iter()
            .flat_map(|input| input.attributed_input_responses.iter().flatten())
            .filter(|entry| entry.response.request_id == *id)
            .peekable();
        if wrappers.peek().is_some() {
            wrappers.any(|entry| {
                crate::approval_delivery_coordinator::session_limit_answer_matches_requester(
                    session,
                    id,
                    entry.auth.as_ref(),
                )
            })
        } else {
            input.iter().any(|input| {
                let carriers = input.session_delivery_carriers.as_deref();
                input
                    .input_responses
                    .iter()
                    .flatten()
                    .enumerate()
                    .filter(|(_, response)| response.request_id == *id)
                    .any(|(index, _)| {
                        crate::approval_delivery_coordinator::session_limit_answer_matches_requester(
                            session,
                            id,
                            crate::approval_delivery_coordinator::plain_responder(
                                carriers,
                                index,
                                current.clone(),
                            )
                            .as_ref(),
                        )
                    })
            })
        }
    });
    Ok(ids)
}

fn approval_waiting(
    session: &HarnessSession,
) -> HarnessResult<(BTreeSet<String>, BTreeMap<String, String>)> {
    let Some(value) = session.state_value(APPROVAL_STATE_KEY) else {
        return Ok((BTreeSet::new(), BTreeMap::new()));
    };
    let object = value.as_object().ok_or_else(invalid)?;
    let candidates: BTreeMap<String, ActiveApprovalCandidate> = object
        .get("activeCandidates")
        .map(|value| serde_json::from_value(value.clone()).map_err(|_| invalid()))
        .transpose()?
        .unwrap_or_default();
    let settlements: BTreeMap<String, ApprovalSettlementAuditRecord> = object
        .get("settlements")
        .map(|value| serde_json::from_value(value.clone()).map_err(|_| invalid()))
        .transpose()?
        .unwrap_or_default();
    Ok((
        settlements.into_values().map(|s| s.request_id).collect(),
        candidates
            .into_iter()
            .map(|(id, c)| (id, c.request_id))
            .collect(),
    ))
}

/// A native selected owner. Public display metadata cannot construct or retarget this value.
#[derive(Clone)]
pub struct PromptHead {
    row: crate::prompt_origins::Publication,
}
impl PromptHead {
    pub fn request(&self) -> &InputRequest {
        &self.row.request
    }
    pub fn is_proxy(&self) -> bool {
        self.row.source == crate::prompt_origins::Source::Proxy
    }
    /// Rechecks the exact owner when a native receipt binding is made; an old selected value
    /// cannot bind a replacement or a retired request with the same public ID.
    pub fn is_live_in(&self, session: &HarnessSession) -> HarnessResult<bool> {
        Ok(crate::prompt_origins::rows(session, &batches(session)?)?
            .iter()
            .any(|row| {
                row.owner == self.row.owner
                    && row.request == self.row.request
                    && !row.closed
                    && row.waiting.is_empty()
            }))
    }
}

/// The shared native head for local intake and verified child routing.
pub fn next_prompt_head(
    session: &HarnessSession,
    taken: &BTreeSet<String>,
) -> HarnessResult<Option<PromptHead>> {
    let pending = batches(session)?;
    let rows = question_scoped_rows(session, crate::prompt_origins::rows(session, &pending)?)?;
    let (mut waiting, candidates) = approval_waiting(session)?;
    waiting.extend(deferred_waiting_response_ids(session, &pending)?);
    waiting.extend(taken.iter().cloned());
    let selected =
        adam_channel::next_prompt::select_next_prompt(rows.iter().map(|r| &r.request), |id| {
            waiting.contains(id)
                || candidates.values().any(|request| request == id)
                || rows
                    .iter()
                    .any(|r| r.request.request_id == id && (r.closed || !r.waiting.is_empty()))
        });
    Ok(selected
        .and_then(|r| {
            rows.iter()
                .find(|row| row.request.request_id == r.request_id)
        })
        .cloned()
        .map(|row| PromptHead { row }))
}

/// Selectors for the unfinished turn's live questions. These values are not authority:
/// Session must reselect them and verify every native publication admission before holding.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuestionHold {
    pub turn_id: String,
    pub request_ids: Vec<String>,
    pub owners: Vec<String>,
}

/// Selects only questions published by this actual unfinished turn. Historical questions and
/// public prompt views cannot supply a turn owner or revive an already completed turn.
pub fn question_scope_for_turn(
    session: &HarnessSession,
    turn_id: &str,
) -> HarnessResult<Option<QuestionHold>> {
    let emission = crate::emission_state::get_harness_emission_state(session.state.as_ref());
    if turn_id.is_empty() || emission.turn_id.is_empty() || emission.turn_id != turn_id {
        return Ok(None);
    }
    let rows = crate::prompt_origins::rows(session, &batches(session)?)?;
    let selected = rows
        .iter()
        .filter(|row| {
            row.request.kind == InputRequestKind::Question
                && !row.closed
                && row
                    .event
                    .as_ref()
                    .is_some_and(|event| event.turn_id == turn_id)
        })
        .collect::<Vec<_>>();
    let (mut request_ids, mut owners) = (BTreeSet::new(), BTreeSet::new());
    for row in selected {
        request_ids.insert(row.request.request_id.clone());
        owners.insert(row.owner.clone());
    }
    if request_ids.is_empty() {
        return Ok(None);
    }
    Ok(Some(QuestionHold {
        turn_id: turn_id.to_owned(),
        request_ids: request_ids.into_iter().collect(),
        owners: owners.into_iter().collect(),
    }))
}

/// Current-turn approval selectors. Session must independently verify native publication cuts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ApprovalHold {
    pub turn_id: String,
    pub request_ids: Vec<String>,
    pub owners: Vec<String>,
}

pub fn approval_scope_for_turn(
    session: &HarnessSession,
    turn_id: &str,
) -> HarnessResult<Option<ApprovalHold>> {
    let emission = crate::emission_state::get_harness_emission_state(session.state.as_ref());
    if turn_id.is_empty() || emission.turn_id.is_empty() || emission.turn_id != turn_id {
        return Ok(None);
    }
    let rows = crate::prompt_origins::rows(session, &batches(session)?)?;
    let selected: Vec<_> = rows
        .iter()
        .filter(|row| {
            row.request.kind == InputRequestKind::ToolApproval
                && row.source == crate::prompt_origins::Source::Local
                && !row.closed
                && row
                    .event
                    .as_ref()
                    .is_some_and(|event| event.turn_id == turn_id)
        })
        .collect();
    if selected.is_empty() {
        return Ok(None);
    }
    Ok(Some(ApprovalHold {
        turn_id: turn_id.into(),
        request_ids: selected
            .iter()
            .map(|row| row.request.request_id.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect(),
        owners: selected
            .iter()
            .map(|row| row.owner.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect(),
    }))
}

pub fn approval_hold_for_turn(
    session: &HarnessSession,
    turn_id: &str,
) -> HarnessResult<Option<ApprovalHold>> {
    let Some(scope) = approval_scope_for_turn(session, turn_id)? else {
        return Ok(None);
    };
    let rows = crate::prompt_origins::rows(session, &batches(session)?)?;
    Ok(rows
        .iter()
        .any(|row| {
            scope.owners.binary_search(&row.owner).is_ok() && !row.closed && row.waiting.is_empty()
        })
        .then_some(scope))
}

pub fn current_approval_hold(session: &HarnessSession) -> HarnessResult<Option<ApprovalHold>> {
    let emission = crate::emission_state::get_harness_emission_state(session.state.as_ref());
    approval_hold_for_turn(session, &emission.turn_id)
}

/// Original authorization publications keeping the current turn open. Selectors are not consent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthorizationHold {
    pub turn_id: String,
    pub attempt_ids: Vec<String>,
    pub owners: Vec<String>,
}

pub fn authorization_hold_for_turn(
    session: &HarnessSession,
    turn_id: &str,
) -> HarnessResult<Option<AuthorizationHold>> {
    let emission = crate::emission_state::get_harness_emission_state(session.state.as_ref());
    if turn_id.is_empty() || emission.turn_id != turn_id {
        return Ok(None);
    }
    let Some(pending) = crate::authorization::get_pending_authorization(session.state.as_ref())
    else {
        if session
            .state_value(crate::authorization::PENDING_AUTHORIZATION_KEY)
            .is_some()
        {
            return Err(invalid());
        }
        return Ok(None);
    };
    let mut attempts = BTreeSet::new();
    for challenge in &pending.challenges {
        if crate::clear_context::authorization_coordinates(session.state.as_ref(), challenge)?
            .is_some_and(|event| event.turn_id == turn_id && event.sequence == emission.sequence)
        {
            attempts.insert(crate::authorization::authorization_attempt_key(challenge));
        }
    }
    if attempts.is_empty() {
        return Ok(None);
    }
    let owners = crate::clear_context::authorization_publication_owners(session, None)?;
    if owners.len() != attempts.len() {
        return Err(invalid());
    }
    Ok(Some(AuthorizationHold {
        turn_id: turn_id.into(),
        attempt_ids: attempts.into_iter().collect(),
        owners,
    }))
}

pub fn current_authorization_hold(
    session: &HarnessSession,
) -> HarnessResult<Option<AuthorizationHold>> {
    let emission = crate::emission_state::get_harness_emission_state(session.state.as_ref());
    authorization_hold_for_turn(session, &emission.turn_id)
}

/// Selectors for a captured budget prompt on the actual unfinished turn. These values are
/// read-only: Session must verify their persisted native publication before cancellation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionLimitHold {
    pub turn_id: String,
    pub request_ids: Vec<String>,
    pub owners: Vec<String>,
}

/// Budget prompts gate the whole held turn without changing ordinary Question semantics.
/// A historical prompt cannot reopen an already completed turn; malformed active ownership
/// cannot be repaired from the public prompt view or a reused request ID.
pub fn session_limit_scope_for_turn(
    session: &HarnessSession,
    turn_id: &str,
) -> HarnessResult<Option<SessionLimitHold>> {
    let emission = crate::emission_state::get_harness_emission_state(session.state.as_ref());
    if turn_id.is_empty() || emission.turn_id.is_empty() || emission.turn_id != turn_id {
        return Ok(None);
    }
    let pending = batches(session)?;
    let selected = pending
        .iter()
        .filter(|batch| {
            batch
                .event
                .as_ref()
                .is_some_and(|event| event.turn_id == turn_id)
                && batch
                    .requests
                    .iter()
                    .any(|request| request.kind == InputRequestKind::SessionLimit)
        })
        .collect::<Vec<_>>();
    if selected.is_empty() {
        return Ok(None);
    }
    if selected.len() != 1
        || selected[0]
            .requests
            .iter()
            .any(|request| request.kind != InputRequestKind::SessionLimit)
    {
        return Err(invalid());
    }
    let event = selected[0].event.as_ref().ok_or_else(invalid)?;
    if event.sequence != emission.sequence
        || event.step_index > emission.step_index
        || crate::held_turn::event(session).as_ref() != Some(event)
    {
        return Err(invalid());
    }
    let recorded = session
        .state_value(crate::prompt_origins::KEY)
        .and_then(|value| value.get("rows"))
        .and_then(serde_json::Value::as_object)
        .ok_or_else(invalid)?;
    let rows = crate::prompt_origins::rows(session, &pending)?;
    let mut request_ids = BTreeSet::new();
    let mut owners = BTreeSet::new();
    for request in &selected[0].requests {
        let mut matches = rows.iter().filter(|row| {
            row.source == crate::prompt_origins::Source::Local
                && row.request == *request
                && !row.closed
                && row.event.as_ref() == Some(event)
        });
        let row = matches.next().ok_or_else(invalid)?;
        if matches.next().is_some()
            || !recorded.contains_key(&row.owner)
            || !request_ids.insert(request.request_id.clone())
            || !owners.insert(row.owner.clone())
        {
            return Err(invalid());
        }
    }
    Ok(Some(SessionLimitHold {
        turn_id: turn_id.to_owned(),
        request_ids: request_ids.into_iter().collect(),
        owners: owners.into_iter().collect(),
    }))
}

pub fn current_session_limit_hold(
    session: &HarnessSession,
) -> HarnessResult<Option<SessionLimitHold>> {
    let emission = crate::emission_state::get_harness_emission_state(session.state.as_ref());
    session_limit_scope_for_turn(session, &emission.turn_id)
}

/// A human wait needs unanswered work. Its scope still includes prepared sibling answers,
/// which must not become executable after that same question call is cancelled.
pub fn question_hold_for_turn(
    session: &HarnessSession,
    turn_id: &str,
) -> HarnessResult<Option<QuestionHold>> {
    let Some(scope) = question_scope_for_turn(session, turn_id)? else {
        return Ok(None);
    };
    let rows = crate::prompt_origins::rows(session, &batches(session)?)?;
    if rows.iter().any(|row| {
        scope.owners.binary_search(&row.owner).is_ok() && !row.closed && row.waiting.is_empty()
    }) {
        Ok(Some(scope))
    } else {
        Ok(None)
    }
}

/// Selects the actual unfinished turn's Question scope independently of older standing prompts.
/// Native Session admission still verifies every selected owner's saved publication cut.
pub fn current_question_hold(session: &HarnessSession) -> HarnessResult<Option<QuestionHold>> {
    let emission = crate::emission_state::get_harness_emission_state(session.state.as_ref());
    question_hold_for_turn(session, &emission.turn_id)
}

fn question_scoped_rows(
    session: &HarnessSession,
    rows: Vec<crate::prompt_origins::Publication>,
) -> HarnessResult<Vec<crate::prompt_origins::Publication>> {
    let hold = current_question_hold(session)?;
    Ok(rows
        .into_iter()
        .filter(|row| {
            hold.as_ref().is_none_or(|hold| {
                row.waiting.is_empty() && hold.owners.binary_search(&row.owner).is_ok()
            })
        })
        .collect())
}

/// Read-only native publication identity for the Session admission fence. These keys do not
/// authorize a response, and public prompt projections cannot construct a selected owner.
#[doc(hidden)]
pub fn published_request_owners(
    session: &HarnessSession,
    event: &adam_protocol::StreamEventBody,
) -> HarnessResult<Vec<String>> {
    if let adam_protocol::StreamEventBody::InputRequested(input) = event {
        return Ok(crate::prompt_origins::rows(session, &batches(session)?)?
            .into_iter()
            .filter(|row| {
                !row.closed
                    && row.event.as_ref().is_some_and(|e| {
                        e.sequence == input.sequence
                            && e.step_index == input.step_index
                            && e.turn_id == input.turn_id
                    })
                    && input.requests.contains(&row.request)
            })
            .map(|row| row.owner)
            .collect());
    }
    crate::clear_context::authorization_publication_owners(session, Some(event))
}

/// Exact live hold used only to classify a queued message's native arrival. The ordinary
/// typed matcher, responder policy and receipt verification remain authoritative.
#[doc(hidden)]
pub fn held_request_owners(session: &HarnessSession) -> HarnessResult<Vec<String>> {
    match next_prompt_head(session, &BTreeSet::new())? {
        Some(head) => Ok(vec![head.row.owner]),
        None => {
            let authorizations =
                crate::clear_context::authorization_publication_owners(session, None)?;
            if !authorizations.is_empty() {
                return Ok(authorizations);
            }
            Ok(crate::prompt_origins::rows(session, &batches(session)?)?
                .into_iter()
                .filter(|row| !row.closed)
                .map(|row| row.owner)
                .collect())
        }
    }
}

/// Live owner set for retiring only resolved/replaced admission facts, including an owner
/// whose answer is waiting on its normal policy.
#[doc(hidden)]
pub fn live_request_publication_owners(
    session: &HarnessSession,
) -> HarnessResult<BTreeSet<String>> {
    let mut result = crate::prompt_origins::rows(session, &batches(session)?)?
        .into_iter()
        .filter(|row| !row.closed)
        .map(|row| row.owner)
        .collect::<BTreeSet<_>>();
    result.extend(crate::clear_context::all_authorization_publication_owners(
        session,
    )?);
    Ok(result)
}

/// Local intake must leave a proxy head to the existing child router.
pub(crate) fn next_request(session: &HarnessSession) -> HarnessResult<Option<InputRequest>> {
    Ok(next_prompt_head(session, &BTreeSet::new())?
        .filter(|h| !h.is_proxy())
        .map(|h| h.row.request))
}

/// Describes one exact retained proxy publication, including a prepared/waiting row. This
/// does not select an answer or bypass any scope, freshness, caller or responder policy.
#[doc(hidden)]
pub fn retained_proxy_request(
    session: &HarnessSession,
    request_id: &str,
    event: &crate::pending_input_batches::PendingInputBatchEvent,
) -> HarnessResult<InputRequest> {
    let mut matched = crate::prompt_origins::rows(session, &batches(session)?)?
        .into_iter()
        .filter(|row| {
            row.source == crate::prompt_origins::Source::Proxy
                && !row.closed
                && row.request.request_id == request_id
                && row.event.as_ref() == Some(event)
        });
    let request = matched.next().ok_or_else(invalid)?.request;
    if matched.next().is_some() {
        return Err(invalid());
    }
    Ok(request)
}

pub fn record_local_requests(session: &HarnessSession) -> HarnessResult<HarnessSession> {
    crate::prompt_origins::record_local(session, &batches(session)?)
}
pub fn record_proxy_requests(
    session: &HarnessSession,
    requests: &[InputRequest],
    event: crate::pending_input_batches::PendingInputBatchEvent,
) -> HarnessResult<HarnessSession> {
    crate::prompt_origins::record_proxy(session, requests, event, &batches(session)?)
}
pub fn needs_prompt_reconciliation(session: &HarnessSession) -> HarnessResult<bool> {
    crate::prompt_origins::needs_reconciliation(session, &batches(session)?)
}
pub fn reconcile_prompt_events(
    session: &HarnessSession,
    events: &[adam_protocol::StreamEventBody],
) -> HarnessResult<HarnessSession> {
    crate::prompt_origins::reconcile(session, &batches(session)?, events)
}
/// Native admitted child lifecycle facts, never arbitrary authored output.
pub fn observe_proxy_prompt_event(
    session: &HarnessSession,
    event: &adam_protocol::StreamEventBody,
) -> HarnessResult<HarnessSession> {
    crate::prompt_origins::observe(session, event)
}

/// Refresh display-only metadata from private native owners, before any channel callback.
pub fn publish_prompt_view(session: &HarnessSession) -> HarnessResult<()> {
    let Some(context) = current_context() else {
        return Ok(());
    };
    publish_prompt_view_in(&context, session)
}
pub fn publish_prompt_view_in(
    context: &adam_context::SharedContext,
    session: &HarnessSession,
) -> HarnessResult<()> {
    match bind_native_prompt_view(context, session) {
        Ok(()) => Ok(()),
        Err(_) => {
            // Display unavailability does not revoke otherwise valid explicit structured input.
            adam_channel::next_prompt::invalidate_prompt_view(&mut context.lock());
            Ok(())
        }
    }
}
fn bind_native_prompt_view(
    context: &adam_context::SharedContext,
    session: &HarnessSession,
) -> HarnessResult<()> {
    let pending = batches(session)?;
    let rows = question_scoped_rows(session, crate::prompt_origins::rows(session, &pending)?)?;
    let (mut waiting, candidates) = approval_waiting(session)?;
    waiting.extend(deferred_waiting_response_ids(session, &pending)?);
    waiting.extend(
        rows.iter()
            .filter(|r| r.closed || !r.waiting.is_empty())
            .map(|r| r.request.request_id.clone()),
    );
    adam_channel::next_prompt::bind_prompt_view(
        &mut context.lock(),
        rows.into_iter()
            .map(|row| adam_channel::next_prompt::PromptViewEntry {
                request: row.request,
                owner_key: row.owner,
                event: row
                    .event
                    .map(|event| adam_channel::next_prompt::PromptEventCoordinates {
                        sequence: event.sequence,
                        step_index: event.step_index,
                        turn_id: event.turn_id,
                    }),
            })
            .collect(),
        waiting,
        candidates,
    )
    .map_err(HarnessError::from_box)
}

/// Match the fresh delivery before stored partial answers or queued work are coalesced.
pub(crate) fn prepare_fresh_typed_input(
    policy: InputTextPolicy,
    session: &HarnessSession,
    input: Option<&StepInput>,
) -> HarnessResult<(HarnessSession, Option<StepInput>)> {
    let session = prune(session)?;
    let Some(input) = input else {
        return Ok((session, None));
    };
    if !policy.allows_responses(Some(input))
        || input.answer_text().is_none()
        || !response_ids(Some(input)).is_empty()
    {
        return Ok((session, Some(input.clone())));
    }
    let Some(request) = next_request(&session)? else {
        return Ok((session, Some(input.clone())));
    };
    let mut result =
        crate::input_requests::promote_authenticated_typed_answers(policy, &session, Some(input))?
            .unwrap_or_default();
    if result.message.is_some() {
        let pending = batches(&session)?;
        if pending
            .iter()
            .any(|b| b.requires_response_auth(&request.request_id))
        {
            return Ok((session, Some(result)));
        }
        let Some(response) =
            resolve_text_to_response(input.answer_text().expect("checked"), &request)
        else {
            return Ok((session, Some(result)));
        };
        // A typed approval or budget answer is given by whoever wrote the message. A question
        // gets its attribution below, beside its record.
        let attributed = match &input.message_auth {
            Some(auth) if request.kind != InputRequestKind::Question => {
                result
                    .attributed_input_responses
                    .get_or_insert_with(Vec::new)
                    .push(AttributedInputResponse {
                        auth: auth.clone(),
                        source_delivery_id: input.message_source_delivery_id.clone(),
                        response,
                    });
                true
            }
            _ => {
                result
                    .input_responses
                    .get_or_insert_with(Vec::new)
                    .push(response);
                false
            }
        };
        crate::usage_handoff::promote_message_delivery_carrier(&mut result, attributed);
        result.message = None;
        result.message_auth = None;
        result.input_text = None;
        result.message_source_delivery_id = None;
        result.context = None;
        result.client_context = None;
    }
    if request.kind != InputRequestKind::Question {
        return Ok((session, Some(result)));
    }
    let response = result
        .attributed_input_responses
        .iter()
        .flatten()
        .map(|r| &r.response)
        .chain(result.input_responses.iter().flatten())
        .find(|r| r.request_id == request.request_id)
        .cloned()
        .ok_or_else(invalid)?;
    let answer = AttributedInputResponse {
        auth: input.message_auth.clone().flatten(),
        source_delivery_id: input.message_source_delivery_id.clone(),
        response,
    };
    let batch = batches(&session)?
        .into_iter()
        .find(|b| b.request_ids().any(|id| id == request.request_id))
        .ok_or_else(invalid)?;
    let mut records = origins(&session)?;
    records.insert(
        request.request_id,
        TypedQuestion {
            owner: owner(&session, &batch)?,
            response: digest(&answer.response)?,
            attribution: digest(&answer)?,
        },
    );
    let attributed = result
        .attributed_input_responses
        .get_or_insert_with(Vec::new);
    if !attributed.contains(&answer) {
        attributed.push(answer);
        if let Some(carriers) = &mut result.session_delivery_carriers {
            let selector = carriers.plain_responses.last().cloned().flatten();
            carriers.attributed_responses.push(selector);
        }
    }
    let session = session.with_state_entry(
        TYPED_QUESTIONS,
        serde_json::to_value(records).map_err(|_| invalid())?,
    );
    Ok((session, Some(result)))
}

/// A typed partial question answer waits with its exact native provenance. Explicit structured
/// responses which did not originate from typed matching retain their existing batch behavior.
pub(crate) fn hold_partial_questions(
    session: &HarnessSession,
    input: Option<&StepInput>,
    responses: &[InputResponse],
) -> HarnessResult<bool> {
    let records = origins(session)?;
    if records.is_empty() {
        return Ok(false);
    }
    let mut seen = BTreeSet::new();
    for entry in input
        .into_iter()
        .flat_map(|i| i.attributed_input_responses.iter().flatten())
    {
        if records.contains_key(&entry.response.request_id)
            && !seen.insert(&entry.response.request_id)
        {
            return Err(HarnessError::type_error(
                "Duplicate typed question answer provenance",
            ));
        }
        if let Some(record) = records.get(&entry.response.request_id)
            && digest(entry)? != record.attribution
        {
            return Err(HarnessError::type_error(
                "Typed question answer provenance changed",
            ));
        }
    }
    for response in responses {
        if let Some(record) = records.get(&response.request_id)
            && digest(response)? != record.response
        {
            return Err(HarnessError::type_error("Typed question answer changed"));
        }
    }
    for batch in batches(session)? {
        let questions: Vec<_> = batch
            .requests
            .iter()
            .filter(|r| r.kind == InputRequestKind::Question)
            .collect();
        let answers: Vec<_> = responses
            .iter()
            .filter(|r| questions.iter().any(|q| q.request_id == r.request_id))
            .collect();
        if answers.is_empty()
            || questions
                .iter()
                .all(|q| answers.iter().any(|r| r.request_id == q.request_id))
        {
            continue;
        }
        let fingerprint = owner(session, &batch)?;
        let mut all_typed = true;
        for response in answers {
            match records.get(&response.request_id) {
                Some(record)
                    if record.owner == fingerprint && digest(response)? == record.response => {}
                _ => {
                    all_typed = false;
                    break;
                }
            }
        }
        if !all_typed {
            continue;
        }
        return Ok(true);
    }
    Ok(false)
}

pub(crate) fn has_typed_question_waiting(session: &HarnessSession) -> HarnessResult<bool> {
    Ok(!origins(session)?.is_empty())
}

/// Retire classification and its exact deferred answer when its native owner is gone/replaced.
pub(crate) fn prune(session: &HarnessSession) -> HarnessResult<HarnessSession> {
    let mut records = origins(session)?;
    if records.is_empty() {
        return Ok(session.clone());
    }
    let batches = batches(session)?;
    let mut stale = Vec::new();
    for (id, record) in &records {
        let valid = batches
            .iter()
            .find(|b| b.request_ids().any(|request| request == id))
            .map(|b| owner(session, b))
            .transpose()?
            .is_some_and(|fingerprint| fingerprint == record.owner);
        if !valid {
            stale.push((id.clone(), record.clone()));
        }
    }
    records.retain(|id, _| !stale.iter().any(|(stale_id, _)| stale_id == id));
    let mut next = if records.is_empty() {
        session.without_state_entry(TYPED_QUESTIONS)
    } else {
        session.with_state_entry(
            TYPED_QUESTIONS,
            serde_json::to_value(records).map_err(|_| invalid())?,
        )
    };
    if let Some(mut input) = deferred(session)? {
        // A stale native owner may retire only its exact original answer. Different provenance
        // under the same ID is an invariant failure, never an answer to a replacement owner.
        for entry in input.attributed_input_responses.iter().flatten() {
            if let Some((_, record)) = stale
                .iter()
                .find(|(id, _)| *id == entry.response.request_id)
                && digest(entry)? != record.attribution
            {
                return Err(invalid());
            }
        }
        for response in input.input_responses.iter().flatten() {
            if let Some((_, record)) = stale.iter().find(|(id, _)| *id == response.request_id)
                && digest(response)? != record.response
            {
                return Err(invalid());
            }
        }
        let plain_positions: Vec<_> = input
            .input_responses
            .iter()
            .flatten()
            .enumerate()
            .filter(|(_, response)| !stale.iter().any(|(id, _)| *id == response.request_id))
            .map(|(index, _)| index)
            .collect();
        let attributed_positions: Vec<_> = input
            .attributed_input_responses
            .iter()
            .flatten()
            .enumerate()
            .filter(|(_, entry)| !stale.iter().any(|(id, _)| *id == entry.response.request_id))
            .map(|(index, _)| index)
            .collect();
        let carriers = crate::usage_handoff::project_delivery_carriers(
            &input,
            &plain_positions,
            &attributed_positions,
            true,
        );
        if let Some(entries) = &mut input.input_responses {
            entries.retain(|r| !stale.iter().any(|(id, _)| *id == r.request_id));
        }
        if let Some(entries) = &mut input.attributed_input_responses {
            entries.retain(|r| !stale.iter().any(|(id, _)| *id == r.response.request_id));
        }
        input.session_delivery_carriers = carriers.filter(|map| {
            !map.plain_responses.is_empty()
                || !map.attributed_responses.is_empty()
                || map.message.is_some()
        });
        next = next.without_state_entry(DEFERRED_STEP_INPUT_KEY);
        if input != StepInput::default() {
            next = queue_deferred_step_input(&next, &input);
        }
    }
    Ok(next)
}

#[cfg(test)]
#[path = "prompt_selection_tests.rs"]
mod tests;

#[cfg(test)]
mod question_hold_tests {
    use super::*;
    use crate::emission_state::{HarnessEmissionState, set_harness_emission_state};
    use crate::pending_input_batches::{PendingInputBatchEvent, append_pending_input_batch};
    use serde_json::json;

    fn request(id: &str, kind: InputRequestKind) -> InputRequest {
        let mut request: InputRequest = serde_json::from_value(json!({
            "kind":"question", "requestId":id, "prompt":id, "allowFreeform":true,
            "action":{"kind":"tool-call","callId":id,"toolName":"ask","input":{}}
        }))
        .unwrap();
        request.kind = kind;
        request
    }

    fn active() -> HarnessSession {
        set_harness_emission_state(
            &HarnessSession {
                session_id: "question-hold".into(),
                ..Default::default()
            },
            &HarnessEmissionState {
                assistant_output_started: None,
                session_started: true,
                sequence: 2,
                step_index: 3,
                turn_id: "turn_2".into(),
            },
        )
    }

    fn publish(
        session: &HarnessSession,
        turn: &str,
        id: &str,
        kind: InputRequestKind,
    ) -> HarnessSession {
        record_local_requests(&append_pending_input_batch(
            session,
            Some(PendingInputBatchEvent {
                sequence: 2,
                step_index: 3,
                turn_id: turn.into(),
            }),
            None,
            vec![request(id, kind)],
            None,
            Vec::new(),
        ))
        .unwrap()
    }

    fn hold(session: &HarnessSession) -> Option<QuestionHold> {
        current_question_hold(session).unwrap()
    }

    fn head(session: &HarnessSession) -> Option<String> {
        next_prompt_head(session, &BTreeSet::new())
            .unwrap()
            .map(|head| head.request().request_id.clone())
    }

    #[test]
    fn fresh_current_questions_select_sorted_scope_without_changing_state() {
        let first = publish(&active(), "turn_2", "z", InputRequestKind::Question);
        let session = publish(&first, "turn_2", "a", InputRequestKind::Question);
        let before = session.state.clone();
        let hold = hold(&session).unwrap();
        assert_eq!(hold.turn_id, "turn_2");
        assert_eq!(hold.request_ids, vec!["a", "z"]);
        assert_eq!(hold.owners.len(), 2);
        assert!(hold.owners.windows(2).all(|pair| pair[0] < pair[1]));
        assert_eq!(
            question_hold_for_turn(&session, "turn_2").unwrap(),
            Some(hold)
        );
        assert_eq!(session.state, before);
    }

    #[test]
    fn finished_foreign_and_unknown_turns_do_not_hold() {
        let session = publish(&active(), "turn_2", "q", InputRequestKind::Question);
        assert!(
            question_hold_for_turn(&session, "turn_1")
                .unwrap()
                .is_none()
        );
        assert!(question_hold_for_turn(&session, "").unwrap().is_none());
        let mut emission =
            crate::emission_state::get_harness_emission_state(session.state.as_ref());
        emission.turn_id.clear();
        let finished = set_harness_emission_state(&session, &emission);
        assert!(hold(&finished).is_none());
        assert_eq!(head(&finished).as_deref(), Some("q"));
        assert!(
            question_hold_for_turn(&finished, "turn_2")
                .unwrap()
                .is_none()
        );
        assert!(hold(&HarnessSession::default()).is_none());
        assert!(hold(&active()).is_none());
    }

    #[test]
    fn current_question_precedes_another_turns_standing_question() {
        let old = publish(&active(), "turn_1", "old", InputRequestKind::Question);
        let session = publish(&old, "turn_2", "current", InputRequestKind::Question);
        assert!(hold(&old).is_none());
        assert_eq!(head(&old).as_deref(), Some("old"));
        assert_eq!(hold(&session).unwrap().request_ids, vec!["current"]);
        assert_eq!(head(&session).as_deref(), Some("current"));
    }

    #[test]
    fn question_native_and_display_head_precede_standing_gates_without_retargeting_them() {
        for kind in [
            InputRequestKind::ToolApproval,
            InputRequestKind::SessionLimit,
        ] {
            let old = publish(&active(), "turn_1", "gate", kind);
            assert!(hold(&old).is_none());
            assert_eq!(head(&old).as_deref(), Some("gate"));
            let session = publish(&old, "turn_2", "q", InputRequestKind::Question);
            assert_eq!(head(&session).as_deref(), Some("q"));
            let context = adam_context::share(adam_context::ContextContainer::new());
            publish_prompt_view_in(&context, &session).unwrap();
            assert_eq!(
                adam_channel::next_prompt(&*context.lock())
                    .unwrap()
                    .unwrap()
                    .request_id,
                "q"
            );
            assert!(
                batches(&session)
                    .unwrap()
                    .iter()
                    .flat_map(|batch| &batch.requests)
                    .any(|request| request.request_id == "gate" && request.kind == kind)
            );
            assert_eq!(hold(&session).unwrap().request_ids, vec!["q"]);
            assert!(
                next_prompt_head(&session, &BTreeSet::from(["q".to_string()]))
                    .unwrap()
                    .is_none()
            );
        }
    }

    #[test]
    fn resolved_current_question_releases_priority_to_the_standing_prompt() {
        let old = publish(&active(), "turn_1", "gate", InputRequestKind::ToolApproval);
        let session = publish(&old, "turn_2", "q", InputRequestKind::Question);
        let resolved = observe_proxy_prompt_event(
            &session,
            &serde_json::from_value(json!({
                "type":"input.resolved", "data":{"sequence":2, "stepIndex":3, "turnId":"turn_2",
                "resolutions":[{"requestId":"q","kind":"question","outcome":"answered"}]}
            }))
            .unwrap(),
        )
        .unwrap();
        assert!(hold(&resolved).is_none());
        assert_eq!(head(&resolved).as_deref(), Some("gate"));
    }

    #[test]
    fn unavailable_native_rows_are_not_an_empty_successful_scope() {
        let session =
            active().with_state_entry(PENDING_INPUT_BATCHES_KEY, json!({"invalid":"batches"}));
        assert!(current_question_hold(&session).is_err());
        assert!(question_hold_for_turn(&session, "turn_2").is_err());
    }
    #[test]
    fn budget_hold_requires_its_captured_owner_and_never_reopens_completed_turn() {
        let published = publish(
            &active(),
            "turn_2",
            "budget",
            InputRequestKind::SessionLimit,
        );
        assert!(
            current_session_limit_hold(&published).is_err(),
            "publication data alone is not a held owner"
        );
        let captured = crate::held_turn::latest_input(&published).unwrap();
        let hold = current_session_limit_hold(&captured).unwrap().unwrap();
        assert_eq!(hold.turn_id, "turn_2");
        assert_eq!(hold.request_ids, vec!["budget"]);
        assert_eq!(hold.owners.len(), 1);
        assert!(
            session_limit_scope_for_turn(&captured, "different")
                .unwrap()
                .is_none()
        );
        assert!(current_question_hold(&captured).unwrap().is_none());
        let unbound = captured.without_state_entry(crate::prompt_origins::KEY);
        assert!(current_session_limit_hold(&unbound).is_err());
        let forged = captured.with_state_entry(
            crate::held_turn::KEY,
            json!({"kind":"input","event":{
            "sequence":2,"stepIndex":3,"turnId":"turn_2"},"requests":["unbound"]}),
        );
        assert!(current_session_limit_hold(&forged).is_err());
        let completed = set_harness_emission_state(
            &captured,
            &HarnessEmissionState {
                session_started: true,
                sequence: 3,
                ..Default::default()
            },
        );
        assert!(current_session_limit_hold(&completed).unwrap().is_none());
        assert!(
            session_limit_scope_for_turn(&completed, "turn_2")
                .unwrap()
                .is_none()
        );
    }
}

#[cfg(test)]
mod retained_proxy_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn exact_native_descriptor_is_readable_while_waiting_without_selecting_or_rebinding_it() {
        let payload:adam_protocol::SubagentInputRequestHookPayload=serde_json::from_value(json!({
            "kind":"subagent-input-request","callId":"delegate","childSessionId":"child","childContinuationToken":"child-inbox","subagentName":"worker","inputSource":"source-a",
            "event":{"sequence":2,"stepIndex":3,"turnId":"child-turn","requests":[{"requestId":"approval","kind":"tool-approval","prompt":"Continue?","action":{"kind":"tool-call","callId":"tool-call","toolName":"write","input":{}}}]}
        })).unwrap();
        let entries = crate::proxy_input_requests::to_proxy_input_request_entries(&payload, None);
        let initial = HarnessSession {
            session_id: "parent".into(),
            ..Default::default()
        };
        let mut native = crate::proxy_input_requests::upsert_scoped_proxy_input_requests(
            &initial,
            &entries,
            crate::proxy_input_requests::ProxyInputRequestScope {
                child_continuation_token: &payload.child_continuation_token,
                request_owner: entries[0].1.request_owner.as_ref(),
                task_id: None,
                input_source: payload.input_source.as_deref(),
            },
        )
        .unwrap()
        .0;
        let event = crate::pending_input_batches::PendingInputBatchEvent {
            sequence: 2,
            step_index: 3,
            turn_id: "child-turn".into(),
        };
        native.state = crate::clear_context::remember_proxy_coordinates(
            native.state.as_ref(),
            &["approval".into()],
            event.clone(),
        )
        .unwrap();
        native = record_proxy_requests(&native, &payload.event.requests, event.clone()).unwrap();
        let pending:adam_protocol::StreamEventBody=serde_json::from_value(json!({"type":"approval.candidate","data":{"requestId":"approval","candidateId":"candidate","outcome":"pending","responderPrincipalId":"alice","sequence":2,"stepIndex":3,"turnId":"child-turn"}})).unwrap();
        let waiting = observe_proxy_prompt_event(&native, &pending).unwrap();
        assert!(
            next_prompt_head(&waiting, &BTreeSet::new())
                .unwrap()
                .is_none()
        );
        assert_eq!(
            retained_proxy_request(&waiting, "approval", &event).unwrap(),
            payload.event.requests[0]
        );
        let mut wrong = event.clone();
        wrong.step_index += 1;
        assert!(retained_proxy_request(&waiting, "approval", &wrong).is_err());
        assert!(retained_proxy_request(&waiting, "foreign", &event).is_err());
        let closed = observe_proxy_prompt_event(
            &waiting,
            &adam_protocol::StreamEventBody::InputResolved(adam_protocol::InputResolvedData {
                sequence: 2,
                step_index: 3,
                turn_id: "child-turn".into(),
                resolutions: vec![adam_protocol::InputResolution {
                    request_id: "approval".into(),
                    kind: adam_protocol::InputRequestKind::ToolApproval,
                    outcome: adam_protocol::InputResolutionOutcome::Ignored,
                    response: None,
                }],
            }),
        )
        .unwrap();
        assert!(retained_proxy_request(&closed, "approval", &event).is_err());
        let mut changed = waiting.clone();
        changed
            .state
            .as_mut()
            .unwrap()
            .get_mut(crate::proxy_input_requests::PROXY_INPUT_REQUESTS_KEY)
            .unwrap()["approval"]["requestOwner"]["childSessionId"] = json!("foreign");
        assert!(retained_proxy_request(&changed, "approval", &event).is_err());
        let local = crate::pending_input_batches::append_pending_input_batch(
            &initial,
            Some(event.clone()),
            None,
            payload.event.requests.clone(),
            None,
            Vec::new(),
        );
        let local = record_local_requests(&local).unwrap();
        assert!(retained_proxy_request(&local, "approval", &event).is_err());
    }
}
