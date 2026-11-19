//! Response-only carry while an independent runtime control still waits. Consent remains in
//! the ordinary coordinator; existing candidate audit owns optional native receipt provenance.
use super::*;
use crate::types::StepInput;
use adam_protocol::AttributedInputResponse;

fn deferred(session: &HarnessSession) -> HarnessResult<Option<StepInput>> {
    session
        .state_value(crate::pending_input_batches::DEFERRED_STEP_INPUT_KEY)
        .map(|value| serde_json::from_value(value.clone()).map_err(|_| invalid()))
        .transpose()
}
fn write_deferred(session: &HarnessSession, input: StepInput) -> HarnessResult<HarnessSession> {
    let next = session.without_state_entry(crate::pending_input_batches::DEFERRED_STEP_INPUT_KEY);
    if input == StepInput::default() {
        Ok(next)
    } else {
        Ok(next.with_state_entry(
            crate::pending_input_batches::DEFERRED_STEP_INPUT_KEY,
            serde_json::to_value(input).map_err(|_| invalid())?,
        ))
    }
}

/// Validate live native receipts into existing Pending candidates, never settle or run a policy.
/// Store only original response wrappers in the existing deferred input, bound to exact owners.
pub(crate) fn retain_answers(
    now: u64,
    session: &HarnessSession,
    coordination: &PendingCoordinationBatch,
    input: Option<&StepInput>,
) -> HarnessResult<HarnessSession> {
    let Some(input) = input else {
        return Ok(session.clone());
    };
    let mut saved = records(session)?;
    let binding = digest(coordination)?;
    let pending = try_get_pending_input_batches(session.state.as_ref())?;
    let mut answers = input.attributed_input_responses.clone().unwrap_or_default();
    for response in input.input_responses.iter().flatten() {
        if !answers.iter().any(|entry| entry.response == *response) {
            // Freeze the existing native fallback responder NOW, never after cold restoration.
            answers.push(AttributedInputResponse {
                auth: crate::approval_delivery_coordinator::current_responder(),
                source_delivery_id: None,
                response: response.clone(),
            });
        }
    }
    let mut next = session.clone();
    let mut orders = BTreeMap::new();
    for answer in answers {
        let Some(batch) = pending.iter().find(|batch| {
            batch
                .request_ids()
                .any(|id| id == answer.response.request_id)
        }) else {
            continue;
        };
        let key = owner(session, batch)?;
        let Some(record) = saved
            .get_mut(&key)
            .filter(|record| record.published && record.coordination == binding)
        else {
            continue;
        };
        let fingerprint = digest(&answer)?;
        if record
            .answers
            .iter()
            .any(|old| old.fingerprint == fingerprint)
        {
            continue;
        }
        let request = batch
            .requests
            .iter()
            .find(|r| r.request_id == answer.response.request_id)
            .expect("matching native request");
        let order = if crate::input_request_class::is_approval_request(request) {
            let source = answer.source_delivery_id.clone();
            match orders.get(&source) {
                Some(order) => Some(*order),
                None => {
                    let (order, state) =
                        crate::approval_candidates::begin_approval_response_delivery(
                            next.state.as_ref(),
                        )?;
                    next = next.with_state(Some(state));
                    orders.insert(source, order);
                    Some(order)
                }
            }
        } else {
            None
        };
        let live = StepInput {
            attributed_input_responses: Some(vec![answer.clone()]),
            native_approval_receipts: input.native_approval_receipts.clone(),
            ..Default::default()
        };
        let (admitted, candidate_id) = crate::approval_delivery_coordinator::admit_task_answer(
            now,
            &next,
            request,
            &answer,
            batch.requires_response_auth(&request.request_id),
            &live,
            order,
        )?;
        next = admitted;
        record.answers.push(BoundAnswer {
            request_id: answer.response.request_id.clone(),
            fingerprint,
            candidate_id,
            delivered: false,
        });
        next = crate::pending_input_batches::queue_deferred_step_input(
            &next,
            &StepInput {
                attributed_input_responses: Some(vec![answer]),
                ..Default::default()
            },
        );
    }
    write(&next, saved)
}

/// Take only the exact owned wrappers once after full native coordination. No capability is
/// deserialized; the ordinary policy later consumes the real, previously admitted audit.
pub(crate) fn take_answers(
    now: u64,
    session: &HarnessSession,
    input: Option<&StepInput>,
) -> HarnessResult<(HarnessSession, Option<StepInput>)> {
    let mut next = session.with_state(crate::approval_candidates::expire_approval_candidates(
        now,
        session.state.as_ref(),
    ));
    let mut saved = records(&next)?;
    let Some(mut deferred) = deferred(&next)? else {
        return Ok((next, input.cloned()));
    };
    let pending = try_get_pending_input_batches(next.state.as_ref())?;
    let mut result = input.cloned().unwrap_or_default();
    for batch in &pending {
        let Some(record) = saved.get_mut(&owner(&next, batch)?).filter(|r| r.published) else {
            continue;
        };
        for binding in record
            .answers
            .iter_mut()
            .filter(|binding| !binding.delivered)
        {
            let entries = deferred
                .attributed_input_responses
                .get_or_insert_with(Vec::new);
            let index = entries
                .iter()
                .position(|entry| {
                    entry.response.request_id == binding.request_id
                        && digest(entry).ok().as_ref() == Some(&binding.fingerprint)
                })
                .ok_or_else(invalid)?;
            let answer = entries.remove(index);
            binding.delivered = true;
            // An expired/lost candidate cannot be recreated as consent from an old JSON body.
            if let Some(id) = &binding.candidate_id
                && crate::approval_candidates::get_active_approval_candidate(
                    next.state.as_ref(),
                    id,
                )
                .is_none()
            {
                continue;
            }
            let delivered = result
                .attributed_input_responses
                .get_or_insert_with(Vec::new);
            if !delivered.contains(&answer) {
                delivered.push(answer);
            }
        }
    }
    next = write_deferred(&next, deferred)?;
    next = write(&next, saved)?;
    Ok((next, (result != StepInput::default()).then_some(result)))
}

/// Select only an existing admitted candidate bound to this owner and original wrapper.
/// Public response JSON cannot supply its ID, source provenance, or native receipt credit.
pub(crate) fn candidate_for(
    session: &HarnessSession,
    answer: &AttributedInputResponse,
) -> HarnessResult<Option<String>> {
    let saved = records(session)?;
    let fingerprint = digest(answer)?;
    for batch in try_get_pending_input_batches(session.state.as_ref())? {
        let Some(record) = saved.get(&owner(session, &batch)?) else {
            continue;
        };
        for binding in record.answers.iter().filter(|b| {
            b.delivered
                && b.request_id == answer.response.request_id
                && b.fingerprint == fingerprint
        }) {
            if let Some(id) = &binding.candidate_id {
                let candidate = crate::approval_candidates::get_active_approval_candidate(
                    session.state.as_ref(),
                    id,
                )
                .ok_or_else(invalid)?;
                let actor = answer
                    .auth
                    .clone()
                    .unwrap_or_else(crate::approval_delivery_coordinator::anonymous_responder);
                if candidate.request_id != answer.response.request_id
                    || !crate::approval_candidates::same_responder(&candidate.responder, &actor)
                {
                    return Err(invalid());
                }
                return Ok(Some(id.clone()));
            }
        }
    }
    Ok(None)
}

pub(super) fn retire(
    session: &HarnessSession,
    stale: &[BoundAnswer],
    now: u64,
) -> HarnessResult<HarnessSession> {
    let mut next = session.clone();
    if let Some(mut deferred) = deferred(&next)? {
        if let Some(entries) = &mut deferred.attributed_input_responses {
            entries.retain(|entry| {
                !stale.iter().any(|old| {
                    old.request_id == entry.response.request_id
                        && digest(entry).ok().as_ref() == Some(&old.fingerprint)
                })
            });
        }
        next = write_deferred(&next, deferred)?;
    }
    for binding in stale {
        if let Some(id) = &binding.candidate_id {
            next = next.with_state(crate::approval_candidates::finish_approval_candidate(
                id,
                now,
                Some("The original request is no longer pending.".into()),
                next.state.as_ref(),
                crate::approval_candidates::ApprovalCandidateStatus::Stale,
            ));
        }
    }
    Ok(next)
}
