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
fn write_deferred(session: &HarnessSession, mut input: StepInput) -> HarnessResult<HarnessSession> {
    if input.session_delivery_carriers.as_ref().is_some_and(|map| {
        map.plain_responses.is_empty()
            && map.attributed_responses.is_empty()
            && map.message.is_none()
    }) {
        input.session_delivery_carriers = None;
    }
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
    let mut answers: Vec<_> = input
        .attributed_input_responses
        .iter()
        .flatten()
        .enumerate()
        .map(|(index, answer)| {
            (
                answer.clone(),
                input
                    .session_delivery_carriers
                    .as_ref()
                    .and_then(|map| map.attributed_responses.get(index))
                    .cloned()
                    .flatten(),
            )
        })
        .collect();
    for (index, response) in input.input_responses.iter().flatten().enumerate() {
        if !answers.iter().any(|(entry, _)| entry.response == *response) {
            // Freeze the existing native fallback responder NOW, never after cold restoration.
            answers.push((
                AttributedInputResponse {
                    auth: crate::approval_delivery_coordinator::current_responder(),
                    source_delivery_id: None,
                    response: response.clone(),
                },
                input
                    .session_delivery_carriers
                    .as_ref()
                    .and_then(|map| map.plain_responses.get(index))
                    .cloned()
                    .flatten(),
            ));
        }
    }
    let mut next = session.clone();
    let mut orders = BTreeMap::new();
    for (answer, selector) in answers {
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
        let live = StepInput {
            session_delivery_carriers: selector.clone().map(|selector| {
                Box::new(adam_protocol::SessionDeliveryCarriers {
                    attributed_responses: vec![Some(selector)],
                    ..Default::default()
                })
            }),
            attributed_input_responses: Some(vec![answer.clone()]),
            native_approval_receipts: input.native_approval_receipts.clone(),
            ..Default::default()
        };
        let fingerprint = digest(&answer)?;
        if record
            .answers
            .iter()
            .any(|old| old.fingerprint == fingerprint)
        {
            crate::usage_handoff::record_delivery_decision(
                &live,
                crate::usage_handoff::SessionDeliveryCarrierSelection::AttributedResponse {
                    index: 0,
                },
                &answer.response.request_id,
                Some(&answer.response),
                batch.event.as_ref(),
                crate::usage_handoff::SessionDeliveryDecisionOutcome::Ignored {
                    reason: "This task-bound answer was already retained.".into(),
                },
            )?;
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
                session_delivery_carriers: selector.map(|selector| {
                    Box::new(adam_protocol::SessionDeliveryCarriers {
                        attributed_responses: vec![Some(selector)],
                        ..Default::default()
                    })
                }),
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
    let expired: Vec<_> =
        crate::approval_candidates::get_approval_audit_state(session.state.as_ref())
            .active_candidates
            .into_iter()
            .filter(|candidate| candidate.expires_at <= now)
            .map(|candidate| candidate.candidate_id)
            .collect();
    let mut next = session.with_state(crate::approval_candidates::expire_approval_candidates(
        now,
        session.state.as_ref(),
    ));
    for id in expired {
        crate::approval_delivery_coordinator::record_candidate_carrier(
            input,
            &next,
            &id,
            crate::usage_handoff::SessionDeliveryDecisionOutcome::Refused {
                reason: "Approval response expired.".into(),
            },
        )?;
    }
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
            let selector = deferred
                .session_delivery_carriers
                .as_mut()
                .and_then(|map| {
                    (index < map.attributed_responses.len())
                        .then(|| map.attributed_responses.remove(index))
                })
                .flatten();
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
                let prior_len = delivered.len();
                delivered.push(answer);
                if selector.is_some() && result.session_delivery_carriers.is_none() {
                    result.session_delivery_carriers =
                        Some(Box::new(adam_protocol::SessionDeliveryCarriers {
                            plain_responses: vec![
                                None;
                                result.input_responses.iter().flatten().count()
                            ],
                            attributed_responses: vec![None; prior_len],
                            message: None,
                        }));
                }
                if let Some(map) = &mut result.session_delivery_carriers {
                    map.attributed_responses.push(selector);
                }
            } else if let Some(selector) = selector {
                let selected = result
                    .session_delivery_carriers
                    .as_ref()
                    .is_some_and(|map| map.attributed_responses.contains(&Some(selector.clone())));
                if !selected {
                    let input = StepInput {
                        attributed_input_responses: Some(vec![answer.clone()]),
                        session_delivery_carriers: Some(Box::new(
                            adam_protocol::SessionDeliveryCarriers {
                                attributed_responses: vec![Some(selector)],
                                ..Default::default()
                            },
                        )),
                        ..Default::default()
                    };
                    crate::usage_handoff::record_delivery_decision(
                        &input,
                        crate::usage_handoff::SessionDeliveryCarrierSelection::AttributedResponse {
                            index: 0,
                        },
                        &answer.response.request_id,
                        Some(&answer.response),
                        batch.event.as_ref(),
                        crate::usage_handoff::SessionDeliveryDecisionOutcome::Ignored {
                            reason: "The current response carrier superseded this deferred answer."
                                .into(),
                        },
                    )?;
                }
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
            let mut position = 0;
            let mut kept = Vec::new();
            entries.retain(|entry| {
                let index = position;
                position += 1;
                let keep = !stale.iter().any(|old| {
                    old.request_id == entry.response.request_id
                        && digest(entry).ok().as_ref() == Some(&old.fingerprint)
                });
                if keep {
                    kept.push(index);
                }
                keep
            });
            if let Some(map) = &mut deferred.session_delivery_carriers {
                map.attributed_responses = kept
                    .into_iter()
                    .map(|index| map.attributed_responses.get(index).cloned().flatten())
                    .collect();
            }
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
