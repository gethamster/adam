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
    let rows = crate::prompt_origins::rows(session, &pending)?;
    let (mut waiting, candidates) = approval_waiting(session)?;
    waiting.extend(response_ids(deferred(session)?.as_ref()));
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
    let rows = crate::prompt_origins::rows(session, &batches(session)?)?;
    let (mut waiting, candidates) = approval_waiting(session)?;
    waiting.extend(response_ids(deferred(session)?.as_ref()));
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
        result
            .input_responses
            .get_or_insert_with(Vec::new)
            .push(response);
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
        if let Some(entries) = &mut input.input_responses {
            entries.retain(|r| !stale.iter().any(|(id, _)| *id == r.request_id));
        }
        if let Some(entries) = &mut input.attributed_input_responses {
            entries.retain(|r| !stale.iter().any(|(id, _)| *id == r.response.request_id));
        }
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
