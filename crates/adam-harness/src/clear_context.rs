//! Clear-owned interaction withdrawal and display provenance. These records contain no consent.
use crate::authorization::{
    AuthorizationChallenge, PENDING_AUTHORIZATION_KEY, authorization_attempt_key,
    clear_pending_authorization, get_pending_authorization,
};
use crate::pending_input_batches::{
    DEFERRED_STEP_INPUT_KEY, PendingInputBatchEvent, remove_pending_input_batches,
    try_get_pending_input_batches,
};
use crate::proxy_input_requests::{
    PROXY_INPUT_REQUESTS_KEY, clear_all_proxy_input_requests, get_proxy_input_requests,
};
use crate::types::{HarnessEmitFn, HarnessSession};
use crate::{HarnessError, HarnessResult};
use adam_protocol::{
    AuthorizationCompletedData, AuthorizationOutcome, InputResolution, InputResolutionOutcome,
    InputResolvedData, JsonObject, StreamEventBody,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

const PROXY_EVENTS: &str = "eve.runtime.proxyInputRequestEvents";
const AUTH_EVENTS: &str = "eve.runtime.authorizationEvents";
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Origin {
    fingerprint: String,
    event: PendingInputBatchEvent,
}
fn invalid() -> HarnessError {
    HarnessError::message(
        "The cleared interaction's original owner or event could not be verified.",
    )
}
fn fingerprint(value: &impl Serialize) -> HarnessResult<String> {
    Ok(hex::encode(Sha256::digest(
        serde_json::to_vec(value).map_err(|_| invalid())?,
    )))
}
fn origins(state: Option<&JsonObject>, key: &str) -> HarnessResult<BTreeMap<String, Origin>> {
    state
        .and_then(|s| s.get(key))
        .map(|v| serde_json::from_value(v.clone()).map_err(|_| invalid()))
        .unwrap_or_else(|| Ok(BTreeMap::new()))
}
fn write_origins(mut state: JsonObject, key: &str, values: BTreeMap<String, Origin>) -> JsonObject {
    if values.is_empty() {
        state.remove(key);
    } else {
        state.insert(
            key.into(),
            serde_json::to_value(values).expect("native origin"),
        );
    }
    state
}

/// Called only after native child admission has accepted the exact current proxy routes.
pub fn remember_proxy_coordinates(
    state: Option<&JsonObject>,
    ids: &[String],
    event: PendingInputBatchEvent,
) -> HarnessResult<Option<JsonObject>> {
    let routes = get_proxy_input_requests(state);
    let mut saved = origins(state, PROXY_EVENTS)?;
    saved.retain(|id, origin| {
        routes
            .get(id)
            .is_some_and(|route| fingerprint(route).ok().as_ref() == Some(&origin.fingerprint))
    });
    for id in ids {
        let route = routes.get(id).ok_or_else(invalid)?;
        saved.insert(
            id.clone(),
            Origin {
                fingerprint: fingerprint(route)?,
                event: event.clone(),
            },
        );
    }
    Ok(Some(write_origins(
        state.cloned().unwrap_or_default(),
        PROXY_EVENTS,
        saved,
    )))
}
/// Reads only provenance captured by verified native child admission and checks the live route.
/// This conveys event identity, never consent or caller authority.
pub(crate) fn verified_proxy_event(
    state: Option<&JsonObject>,
    id: &str,
) -> HarnessResult<PendingInputBatchEvent> {
    let routes = get_proxy_input_requests(state);
    let route = routes.get(id).ok_or_else(invalid)?;
    let saved = origins(state, PROXY_EVENTS)?;
    let origin = saved.get(id).ok_or_else(invalid)?;
    if origin.fingerprint != fingerprint(route)? {
        return Err(invalid());
    }
    Ok(origin.event.clone())
}

/// Reads recorded native display provenance without inferring coordinates for old histories.
/// Absence grants no display event; a present record retains the strict fingerprint checks.
#[doc(hidden)]
pub fn verified_proxy_event_if_recorded(
    state: Option<&JsonObject>,
    id: &str,
) -> HarnessResult<Option<PendingInputBatchEvent>> {
    if !origins(state, PROXY_EVENTS)?.contains_key(id) {
        return Ok(None);
    }
    verified_proxy_event(state, id).map(Some)
}

/// Route removal/replacement retires display provenance with it. Malformed provenance is not repaired.
pub fn prune_proxy_coordinates(state: Option<JsonObject>) -> Option<JsonObject> {
    let mut state = state?;
    let Ok(mut saved) = origins(Some(&state), PROXY_EVENTS) else {
        return Some(state);
    };
    let routes = get_proxy_input_requests(Some(&state));
    saved.retain(|id, origin| {
        routes
            .get(id)
            .is_some_and(|route| fingerprint(route).ok().as_ref() == Some(&origin.fingerprint))
    });
    state = write_origins(state, PROXY_EVENTS, saved);
    Some(state)
}

/// Captures actual emitted sign-in coordinates before the requesting turn's epilogue.
pub fn remember_authorization_coordinates(
    state: JsonObject,
    challenges: &[AuthorizationChallenge],
    event: PendingInputBatchEvent,
) -> HarnessResult<JsonObject> {
    let pending = get_pending_authorization(Some(&state)).ok_or_else(invalid)?;
    let mut saved = origins(Some(&state), AUTH_EVENTS)?;
    saved.retain(|id, origin| {
        pending.challenges.iter().any(|challenge| {
            authorization_attempt_key(challenge) == *id
                && fingerprint(challenge).ok().as_ref() == Some(&origin.fingerprint)
        })
    });
    for challenge in challenges {
        if !pending.challenges.contains(challenge) {
            return Err(invalid());
        }
        saved.insert(
            authorization_attempt_key(challenge),
            Origin {
                fingerprint: fingerprint(challenge)?,
                event: event.clone(),
            },
        );
    }
    crate::held_turn::authorization(write_origins(state, AUTH_EVENTS, saved), challenges, event)
}
pub fn prune_authorization_coordinates(state: Option<JsonObject>) -> Option<JsonObject> {
    let mut state = state?;
    let Ok(mut saved) = origins(Some(&state), AUTH_EVENTS) else {
        return Some(state);
    };
    let current = get_pending_authorization(Some(&state));
    saved.retain(|id, origin| {
        current.as_ref().is_some_and(|pending| {
            pending.challenges.iter().any(|challenge| {
                authorization_attempt_key(challenge) == *id
                    && fingerprint(challenge).ok().as_ref() == Some(&origin.fingerprint)
            })
        })
    });
    state = write_origins(state, AUTH_EVENTS, saved);
    Some(state)
}

/// The exact privately captured publication coordinate, never inferred from a callback payload.
#[doc(hidden)]
pub fn authorization_coordinates(
    state: Option<&JsonObject>,
    challenge: &AuthorizationChallenge,
) -> HarnessResult<Option<PendingInputBatchEvent>> {
    Ok(origins(state, AUTH_EVENTS)?
        .get(&authorization_attempt_key(challenge))
        .filter(|origin| fingerprint(challenge).ok().as_ref() == Some(&origin.fingerprint))
        .map(|origin| origin.event.clone()))
}

fn authorization_owners(
    session: &HarnessSession,
    event: Option<&StreamEventBody>,
    all: bool,
) -> HarnessResult<Vec<String>> {
    let Some(pending) = get_pending_authorization(session.state.as_ref()) else {
        if session.state_value(PENDING_AUTHORIZATION_KEY).is_some() {
            return Err(invalid());
        }
        return Ok(Vec::new());
    };
    let saved = origins(session.state.as_ref(), AUTH_EVENTS)?;
    let held = crate::held_turn::event(session);
    let mut result = Vec::new();
    for challenge in &pending.challenges {
        let attempt = authorization_attempt_key(challenge);
        let Some(origin) = saved.get(&attempt) else {
            continue;
        };
        if origin.fingerprint != fingerprint(challenge)? {
            continue;
        }
        let matches = match event {
            Some(StreamEventBody::AuthorizationRequired(e)) => {
                origin.event.sequence == e.sequence
                    && origin.event.step_index == e.step_index
                    && origin.event.turn_id == e.turn_id
                    && challenge.name == e.name
                    && e.attempt_id
                        .as_ref()
                        .is_none_or(|id| challenge.attempt_id.as_ref() == Some(id))
                    && e.authorization.as_ref() == Some(&challenge.challenge)
                    && challenge.candidate_id == e.candidate_id
            }
            Some(_) => false,
            None => {
                all || held.as_ref().is_some_and(|e| {
                    e.sequence == origin.event.sequence && e.turn_id == origin.event.turn_id
                })
            }
        };
        if matches {
            result.push(fingerprint(&(
                "held-authorization-v1",
                &session.session_id,
                attempt,
                origin,
            ))?);
        }
    }
    if event.is_some() && result.len() > 1 {
        return Err(invalid());
    }
    Ok(result)
}
pub(crate) fn authorization_publication_owners(
    session: &HarnessSession,
    event: Option<&StreamEventBody>,
) -> HarnessResult<Vec<String>> {
    authorization_owners(session, event, false)
}
pub(crate) fn all_authorization_publication_owners(
    session: &HarnessSession,
) -> HarnessResult<Vec<String>> {
    authorization_owners(session, None, true)
}

/// A genuine steering message ends only sign-ins belonging to its actual native held turn.
/// Missing ownership evidence is not authority to withdraw anything.
pub(crate) async fn withdraw_held_authorizations(
    session: &HarnessSession,
    emit: Option<&HarnessEmitFn>,
) -> HarnessResult<HarnessSession> {
    let Some(held) = crate::held_turn::event(session) else {
        return Ok(session.clone());
    };
    let Some(pending) = get_pending_authorization(session.state.as_ref()) else {
        return Ok(session.clone());
    };
    let Ok(saved) = origins(session.state.as_ref(), AUTH_EVENTS) else {
        return Ok(session.clone());
    };
    let selected = pending
        .challenges
        .iter()
        .filter_map(|challenge| {
            let key = authorization_attempt_key(challenge);
            let origin = saved.get(&key)?;
            (origin.event.sequence == held.sequence
                && origin.event.turn_id == held.turn_id
                && fingerprint(challenge).ok().as_ref() == Some(&origin.fingerprint))
            .then_some((key, challenge, origin))
        })
        .collect::<Vec<_>>();
    if selected.is_empty() {
        return Ok(session.clone());
    }
    // Refuse uncertain native completion before publishing any withdrawal fact.
    crate::signin_resume::cancelled(session, &held.turn_id)?;
    if let Some(emit) = emit {
        for (_, challenge, origin) in &selected {
            emit(
                StreamEventBody::AuthorizationCompleted(AuthorizationCompletedData {
                    name: challenge.name.clone(),
                    outcome: AuthorizationOutcome::Declined,
                    sequence: origin.event.sequence,
                    step_index: origin.event.step_index,
                    turn_id: origin.event.turn_id.clone(),
                    attempt_id: challenge.attempt_id.clone(),
                    authorization: Some(challenge.challenge.clone()),
                    candidate_id: challenge.candidate_id.clone(),
                    reason: Some("The request changed.".into()),
                }),
                None,
            )
            .await?;
        }
    }
    let ids = selected
        .into_iter()
        .map(|(id, _, _)| id)
        .collect::<Vec<_>>();
    let next = crate::signin_resume::retire_attempts(
        &session.with_state(clear_pending_authorization(
            session.state.as_ref(),
            Some(&ids),
        )),
        &ids,
        emit,
    )
    .await?;
    Ok(next
        .with_state(prune_authorization_coordinates(next.state.clone()))
        .without_state_entry(crate::held_turn::KEY))
}

#[doc(hidden)]
pub fn has_cancelled_signins(session: &HarnessSession, turn_id: &str) -> HarnessResult<bool> {
    Ok(!crate::signin_resume::cancelled(session, turn_id)?
        .calls
        .is_empty())
}

/// Resolves only the current private held sign-in owner, never a historical turn label.
#[doc(hidden)]
pub fn held_signin_cancel_turn(
    session: &HarnessSession,
    requested_turn_id: Option<&str>,
) -> HarnessResult<Option<String>> {
    let Some(held) = crate::held_turn::event(session) else {
        return Ok(None);
    };
    if held.turn_id.is_empty()
        || requested_turn_id.is_some_and(|requested| requested != held.turn_id)
        || !has_cancelled_signins(session, &held.turn_id)?
    {
        return Ok(None);
    }
    Ok(Some(held.turn_id))
}

/// Retires only ordinary captured calls owned by the native cancelled execution turn.
#[doc(hidden)]
pub async fn retire_cancelled_signins(
    session: &HarnessSession,
    turn_id: &str,
    emit: &HarnessEmitFn,
) -> HarnessResult<HarnessSession> {
    let selected = crate::signin_resume::cancelled(session, turn_id)?;
    if selected.calls.is_empty() {
        return Ok(session.clone());
    }
    for (challenge, origin) in &selected.challenges {
        emit(
            StreamEventBody::AuthorizationCompleted(AuthorizationCompletedData {
                name: challenge.name.clone(),
                outcome: AuthorizationOutcome::Failed,
                sequence: origin.sequence,
                step_index: origin.step_index,
                turn_id: origin.turn_id.clone(),
                attempt_id: challenge.attempt_id.clone(),
                authorization: Some(challenge.challenge.clone()),
                candidate_id: None,
                reason: Some("The turn was cancelled.".into()),
            }),
            None,
        )
        .await?;
    }
    let attempts = selected
        .challenges
        .iter()
        .map(|(challenge, _)| authorization_attempt_key(challenge))
        .collect::<Vec<_>>();
    let retired = Box::pin(crate::signin_resume::retire_calls(
        session,
        &selected.calls,
        Some(emit),
        "The turn was cancelled before this call finished.",
    ))
    .await?;
    Ok(retired.with_state(clear_pending_authorization(
        retired.state.as_ref(),
        Some(&attempts),
    )))
}

/// Retires only this unfinished turn's captured local Question requests after publication.
/// Native Session admission separately verifies every selected owner's persisted publication cut.
/// Legacy fallback rows alone are not proof that a question belongs to this cancellation.
pub async fn retire_cancelled_questions(
    session: &HarnessSession,
    turn_id: &str,
    emit: &HarnessEmitFn,
) -> HarnessResult<HarnessSession> {
    let Some(held) = crate::prompt_selection::question_scope_for_turn(session, turn_id)? else {
        return Ok(session.clone());
    };
    retire_cancelled_local_requests(
        session,
        turn_id,
        &held.request_ids,
        &held.owners,
        adam_protocol::InputRequestKind::Question,
        emit,
    )
    .await
}

/// Stops only this active turn's captured approval calls, including accepted but unstarted siblings.
pub async fn retire_cancelled_approvals(
    session: &HarnessSession,
    turn_id: &str,
    emit: &HarnessEmitFn,
) -> HarnessResult<HarnessSession> {
    let Some(held) = crate::prompt_selection::approval_scope_for_turn(session, turn_id)? else {
        return Ok(session.clone());
    };
    retire_cancelled_local_requests(
        session,
        turn_id,
        &held.request_ids,
        &held.owners,
        adam_protocol::InputRequestKind::ToolApproval,
        emit,
    )
    .await
}

/// Withdraws only the active turn's captured budget prompt, without granting a window.
/// Session verifies the selected native publication owners before entering this operation.
pub async fn retire_cancelled_session_limit(
    session: &HarnessSession,
    turn_id: &str,
    emit: &HarnessEmitFn,
) -> HarnessResult<HarnessSession> {
    let Some(held) = crate::prompt_selection::session_limit_scope_for_turn(session, turn_id)?
    else {
        return Ok(session.clone());
    };
    let retained = cancelled_budget_deferred_input(session, &held.request_ids)?;
    let retired = retire_cancelled_local_requests(
        session,
        turn_id,
        &held.request_ids,
        &held.owners,
        adam_protocol::InputRequestKind::SessionLimit,
        emit,
    )
    .await?;
    let Some(retained) = retained else {
        return Ok(retired);
    };
    let empty = crate::types::StepInput {
        text_responses_disabled: retained.text_responses_disabled,
        ..Default::default()
    };
    let retired = retired.without_state_entry(DEFERRED_STEP_INPUT_KEY);
    Ok(if retained == empty {
        retired
    } else {
        crate::pending_input_batches::queue_deferred_step_input(&retired, &retained)
    })
}

fn cancelled_budget_deferred_input(
    session: &HarnessSession,
    request_ids: &[String],
) -> HarnessResult<Option<crate::types::StepInput>> {
    let Some(value) = session.state_value(DEFERRED_STEP_INPUT_KEY) else {
        return Ok(None);
    };
    let deferred: crate::types::StepInput =
        serde_json::from_value(value.clone()).map_err(|_| invalid())?;
    let retained_plain: Vec<_> = deferred
        .input_responses
        .iter()
        .flatten()
        .enumerate()
        .filter(|(_, response)| !request_ids.contains(&response.request_id))
        .map(|(index, _)| index)
        .collect();
    let retained_attributed: Vec<_> = deferred
        .attributed_input_responses
        .iter()
        .flatten()
        .enumerate()
        .filter(|(_, entry)| !request_ids.contains(&entry.response.request_id))
        .map(|(index, _)| index)
        .collect();
    let session_delivery_carriers = crate::usage_handoff::project_delivery_carriers(
        &deferred,
        &retained_plain,
        &retained_attributed,
        false,
    )
    .filter(|carriers| {
        !carriers.plain_responses.is_empty() || !carriers.attributed_responses.is_empty()
    });
    // This turn's queued work cannot become runnable merely because cancellation removed its
    // budget gate. Other request answers and native runtime results retain their own owners.
    Ok(Some(crate::types::StepInput {
        session_delivery_carriers,
        message: None,
        message_auth: None,
        input_text: None,
        message_source_delivery_id: None,
        framework_message_kind: None,
        context: None,
        client_context: None,
        output_schema: None,
        input_responses: deferred
            .input_responses
            .map(|responses| {
                responses
                    .into_iter()
                    .filter(|response| !request_ids.contains(&response.request_id))
                    .collect::<Vec<_>>()
            })
            .filter(|responses| !responses.is_empty()),
        attributed_input_responses: deferred
            .attributed_input_responses
            .map(|responses| {
                responses
                    .into_iter()
                    .filter(|entry| !request_ids.contains(&entry.response.request_id))
                    .collect::<Vec<_>>()
            })
            .filter(|responses| !responses.is_empty()),
        ..deferred
    }))
}

async fn retire_cancelled_local_requests(
    session: &HarnessSession,
    turn_id: &str,
    request_ids: &[String],
    owners: &[String],
    kind: adam_protocol::InputRequestKind,
    emit: &HarnessEmitFn,
) -> HarnessResult<HarnessSession> {
    let batches = try_get_pending_input_batches(session.state.as_ref())?;
    let selected = crate::prompt_origins::rows(session, &batches)?
        .into_iter()
        .filter(|row| {
            row.source == crate::prompt_origins::Source::Local
                && row.request.kind == kind
                && !row.closed
                && request_ids.contains(&row.request.request_id)
                && owners.contains(&row.owner)
                && row
                    .event
                    .as_ref()
                    .is_some_and(|event| event.turn_id == turn_id)
        })
        .map(|row| (row.request.request_id.clone(), row))
        .collect::<BTreeMap<_, _>>();
    if selected.is_empty() {
        return Ok(session.clone());
    }
    // Current native publication records are required. Never retire the synthesized local
    // ordering fallback of a historical singleton or silently drop an undecodable batch.
    let raw = session
        .state_value(crate::pending_input_batches::PENDING_INPUT_BATCHES_KEY)
        .ok_or_else(invalid)?;
    let raw_batches = raw.as_array().ok_or_else(invalid)?;
    if session
        .state_value(crate::pending_input_batches::LEGACY_PENDING_INPUT_BATCH_KEY)
        .is_some()
        || raw_batches.len() != batches.len()
        || serde_json::from_value::<Vec<crate::pending_input_batches::PendingInputBatch>>(
            raw.clone(),
        )
        .is_err()
    {
        return Err(invalid());
    }
    let recorded = session
        .state_value(crate::prompt_origins::KEY)
        .and_then(|value| value.get("rows"))
        .and_then(serde_json::Value::as_object)
        .ok_or_else(invalid)?;
    if selected
        .values()
        .any(|row| !recorded.contains_key(&row.owner))
    {
        return Err(invalid());
    }

    let mut remaining = Vec::new();
    let mut history = session.history.clone();
    let mut events = Vec::new();
    let mut found = BTreeSet::new();
    let audit = crate::approval_candidates::get_approval_audit_state(session.state.as_ref());
    for mut batch in batches {
        let mut resolutions = Vec::new();
        for request in &batch.requests {
            if let Some(row) = selected.get(&request.request_id) {
                if row.request != *request || row.event != batch.event {
                    return Err(invalid());
                }
                found.insert(request.request_id.clone());
                let response = (kind == adam_protocol::InputRequestKind::ToolApproval)
                    .then(|| {
                        audit
                            .settlements
                            .iter()
                            .find(|entry| entry.request_id == request.request_id)
                    })
                    .flatten()
                    .map(|entry| adam_protocol::InputResponse {
                        request_id: request.request_id.clone(),
                        option_id: Some(
                            if entry.outcome
                                == crate::approval_candidates::ApprovalSettlementOutcome::Allowed
                            {
                                "approve"
                            } else {
                                "cancel"
                            }
                            .into(),
                        ),
                        text: entry.text.clone(),
                    });
                resolutions.push(InputResolution {
                    request_id: request.request_id.clone(),
                    kind: request.kind,
                    outcome: if response.is_some() {
                        crate::input_request_resolution::resolve_approval_outcome(response.as_ref())
                            .status
                    } else {
                        InputResolutionOutcome::Ignored
                    },
                    response,
                });
            }
        }
        let selected_batch = !resolutions.is_empty();
        if selected_batch {
            let event = batch.event.as_ref().ok_or_else(invalid)?;
            events.push(StreamEventBody::InputResolved(InputResolvedData {
                resolutions,
                sequence: event.sequence,
                step_index: event.step_index,
                turn_id: event.turn_id.clone(),
            }));
            let retired = crate::pending_input_batches::PendingInputBatch {
                requests: batch
                    .requests
                    .iter()
                    .filter(|request| selected.contains_key(&request.request_id))
                    .cloned()
                    .collect(),
                ..batch.clone()
            };
            if kind == adam_protocol::InputRequestKind::ToolApproval {
                let (parts, actions) =
                    crate::hitl::approval_input_requests::cancelled_call_results(&retired);
                if retired.requests.len() == batch.requests.len() {
                    crate::hitl::pending_input_resolution::append_resolved_batch_transcript(
                        &mut history,
                        &batch,
                        parts,
                    );
                } else {
                    batch
                        .response_messages
                        .push(adam_protocol::ModelMessage::Tool {
                            content: parts,
                            provider_options: None,
                        });
                }
                if let Some(actions) = actions {
                    for result in actions.results {
                        events.push(adam_protocol::create_action_result_event(
                            None,
                            true,
                            adam_protocol::RuntimeActionResult::ToolResult(result),
                            actions.event.sequence,
                            actions.event.step_index,
                            actions.event.turn_id.clone(),
                        ));
                    }
                }
                let retired_calls: BTreeSet<_> = retired
                    .requests
                    .iter()
                    .map(|request| &request.action.call_id)
                    .collect();
                batch
                    .workflow_calls
                    .retain(|call, _| !retired_calls.contains(call));
                batch
                    .turn_tools
                    .retain(|call, _| !retired_calls.contains(call));
                batch
                    .approval_memory
                    .retain(|id, _| !selected.contains_key(id));
            }
            batch
                .requests
                .retain(|request| !selected.contains_key(&request.request_id));
            if let Some(required) = &mut batch.response_auth_required_request_ids {
                required.retain(|id| !selected.contains_key(id));
            }
        }
        if !selected_batch || !batch.requests.is_empty() {
            remaining.push(batch);
        }
    }
    if found.len() != selected.len() {
        return Err(invalid());
    }
    // Prepare the existing native tombstones before any callback. A failed emitter returns no
    // retirement transition; no request is treated as answered and no consent is minted.
    let mut next = session.clone();
    for event in &events {
        next = crate::prompt_origins::observe(&next, event)?;
    }
    next = crate::pending_input_batches::set_pending_input_batches(&next, remaining)
        .with_history(history);
    for event in events {
        emit(event, None).await?;
    }
    Ok(next)
}

/// Includes malformed private records, which must refuse rather than disappear in a tolerant reader.
pub fn has_interaction_state(state: Option<&JsonObject>) -> bool {
    state.is_some_and(|state| {
        [
            PROXY_EVENTS,
            AUTH_EVENTS,
            PROXY_INPUT_REQUESTS_KEY,
            PENDING_AUTHORIZATION_KEY,
            crate::pending_input_batches::PENDING_INPUT_BATCHES_KEY,
            crate::pending_input_batches::LEGACY_PENDING_INPUT_BATCH_KEY,
        ]
        .iter()
        .any(|key| state.contains_key(*key))
    })
}

/// Withdraws known prompts without pretending a person answered or granting consent. History
/// stays intact until the Session owner has positively stopped the work and applies clear.
pub async fn withdraw_interactions(
    session: &HarnessSession,
    emit: Option<&HarnessEmitFn>,
    at: u64,
) -> HarnessResult<HarnessSession> {
    let batches = try_get_pending_input_batches(session.state.as_ref())?;
    if let Some(raw) = session
        .state
        .as_ref()
        .and_then(|s| s.get(crate::pending_input_batches::PENDING_INPUT_BATCHES_KEY))
    {
        if raw
            .as_array()
            .is_none_or(|values| values.len() != batches.len())
        {
            return Err(invalid());
        }
    } else if session.state.as_ref().is_some_and(|s| {
        s.contains_key(crate::pending_input_batches::LEGACY_PENDING_INPUT_BATCH_KEY)
    }) && batches.len() != 1
    {
        return Err(invalid());
    }

    let proxies = get_proxy_input_requests(session.state.as_ref());
    if let Some(raw) = session
        .state
        .as_ref()
        .and_then(|s| s.get(PROXY_INPUT_REQUESTS_KEY))
        && raw.as_object().is_none_or(|map| map.len() != proxies.len())
    {
        return Err(invalid());
    }
    let proxy_events = origins(session.state.as_ref(), PROXY_EVENTS)?;
    let auth_events = origins(session.state.as_ref(), AUTH_EVENTS)?;
    let pending = get_pending_authorization(session.state.as_ref());
    if session
        .state
        .as_ref()
        .is_some_and(|s| s.contains_key(PENDING_AUTHORIZATION_KEY))
        && pending.is_none()
    {
        return Err(invalid());
    }
    let mut events = Vec::new();
    let mut seen = BTreeSet::new();
    for batch in &batches {
        if batch.requests.is_empty() {
            continue;
        }
        let origin = batch.event.as_ref().ok_or_else(invalid)?;
        let resolutions = batch
            .requests
            .iter()
            .filter(|request| seen.insert(request.request_id.clone()))
            .map(|request| InputResolution {
                request_id: request.request_id.clone(),
                kind: request.kind,
                outcome: InputResolutionOutcome::Ignored,
                response: None,
            })
            .collect();
        events.push(StreamEventBody::InputResolved(InputResolvedData {
            resolutions,
            sequence: origin.sequence,
            step_index: origin.step_index,
            turn_id: origin.turn_id.clone(),
        }));
    }
    for (id, route) in &proxies {
        let origin = proxy_events
            .get(id)
            .filter(|origin| fingerprint(route).ok().as_ref() == Some(&origin.fingerprint))
            .ok_or_else(invalid)?;
        if seen.insert(id.clone()) {
            events.push(StreamEventBody::InputResolved(InputResolvedData {
                resolutions: vec![InputResolution {
                    kind: route.kind,
                    outcome: InputResolutionOutcome::Ignored,
                    request_id: id.clone(),
                    response: None,
                }],
                sequence: origin.event.sequence,
                step_index: origin.event.step_index,
                turn_id: origin.event.turn_id.clone(),
            }));
        }
    }
    if let Some(pending) = &pending {
        for challenge in &pending.challenges {
            let origin = auth_events
                .get(&authorization_attempt_key(challenge))
                .filter(|origin| fingerprint(challenge).ok().as_ref() == Some(&origin.fingerprint))
                .ok_or_else(invalid)?;
            events.push(StreamEventBody::AuthorizationCompleted(
                AuthorizationCompletedData {
                    name: challenge.name.clone(),
                    outcome: AuthorizationOutcome::Declined,
                    sequence: origin.event.sequence,
                    step_index: origin.event.step_index,
                    turn_id: origin.event.turn_id.clone(),
                    attempt_id: challenge.attempt_id.clone(),
                    authorization: Some(challenge.challenge.clone()),
                    candidate_id: challenge.candidate_id.clone(),
                    reason: Some("The context was cleared.".into()),
                },
            ));
        }
    }
    let mut next = session.clone();
    for event in &events {
        next = crate::prompt_origins::observe(&next, event)?;
    }
    if let Some(emit) = emit {
        for event in events {
            emit(event, None).await?;
        }
    }
    let mut next = remove_pending_input_batches(&next, &batches);
    for candidate in
        crate::approval_candidates::get_approval_audit_state(next.state.as_ref()).active_candidates
    {
        next = next.with_state(crate::approval_candidates::finish_approval_candidate(
            &candidate.candidate_id,
            at,
            Some("The context was cleared.".into()),
            next.state.as_ref(),
            crate::approval_candidates::ApprovalCandidateStatus::Stale,
        ));
    }
    next = crate::signin_resume::retire(
        &next.with_state(clear_pending_authorization(next.state.as_ref(), None)),
    );
    next = clear_all_proxy_input_requests(&next);
    Ok(next
        .without_state_entry(PROXY_EVENTS)
        .without_state_entry(AUTH_EVENTS)
        .without_state_entry(crate::held_turn::KEY))
}

/// No cancellation/effect claim is inferred here; the Session's strict preflight owns it.
pub fn retire_execution(session: &HarnessSession) -> HarnessResult<HarnessSession> {
    let retired = crate::prompt_origins::retain_closed_local_rows(session)?;
    let mut next = crate::coordination::clear_pending_coordination_batch(
        &retired
            .without_state_entry(DEFERRED_STEP_INPUT_KEY)
            .without_state_entry(crate::held_turn::KEY)
            .without_state_entry(crate::task_prompt_publication::KEY),
    );
    let blocking =
        adam_tasks::workflow_tool_runs::get_blocking_workflow_tool_runs(next.state.as_ref(), None)
            .map_err(|e| HarnessError::message(e.to_string()))?;
    let owners = blocking
        .iter()
        .map(|entry| entry.address.run_id.clone())
        .collect();
    next = crate::handles::transitions::abandon_agent_invocation_owners(&next, &owners)?;
    next = crate::handles::transitions::abandon_running_agent_turns(&next)?;
    for entry in blocking {
        next = next.with_state(
            adam_tasks::workflow_tool_runs::remove_blocking_workflow_tool_runs(
                next.state.as_ref(),
                &entry.origin.turn_id,
                None,
            )
            .map_err(|e| HarnessError::message(e.to_string()))?,
        );
    }
    Ok(next)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proxy_input_requests::{
        ProxyInputRequest, retire_proxy_input_requests, upsert_proxy_input_requests,
    };
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    fn held_local_questions() -> HarnessSession {
        use crate::pending_input_batches::append_pending_input_batch;
        let request = |id: &str, kind: &str| {
            serde_json::from_value(json!({
                "kind":kind,"requestId":id,"prompt":id,"allowFreeform":true,
                "action":{"kind":"tool-call","callId":id,"toolName":"ask","input":{}}
            }))
            .unwrap()
        };
        let session = HarnessSession {
            session_id: "questions".into(),
            ..Default::default()
        };
        let session = append_pending_input_batch(
            &session,
            Some(PendingInputBatchEvent {
                sequence: 1,
                step_index: 0,
                turn_id: "old-turn".into(),
            }),
            None,
            vec![request("old-question", "question")],
            None,
            Vec::new(),
        );
        let session = append_pending_input_batch(
            &session,
            Some(PendingInputBatchEvent {
                sequence: 17,
                step_index: 4,
                turn_id: "owning-turn".into(),
            }),
            None,
            vec![
                request("question", "question"),
                request("approval", "tool-approval"),
                request("limit", "session-limit"),
            ],
            Some(vec!["question".into(), "approval".into()]),
            Vec::new(),
        );
        let session = crate::emission_state::set_harness_emission_state(
            &session,
            &crate::emission_state::HarnessEmissionState {
                session_started: true,
                sequence: 17,
                step_index: 4,
                turn_id: "owning-turn".into(),
                ..Default::default()
            },
        );
        crate::prompt_selection::record_local_requests(&session).unwrap()
    }

    #[tokio::test]
    async fn cancelled_local_question_preserves_old_questions_approvals_and_limits() {
        let session = held_local_questions();
        let before = try_get_pending_input_batches(session.state.as_ref()).unwrap();
        let owners = crate::prompt_selection::question_hold_for_turn(&session, "owning-turn")
            .unwrap()
            .unwrap()
            .owners;
        let events = Arc::new(Mutex::new(Vec::new()));
        let recorded = events.clone();
        let emit: HarnessEmitFn = Arc::new(move |event, _| {
            let recorded = recorded.clone();
            Box::pin(async move {
                recorded.lock().unwrap().push(event);
                Ok(())
            })
        });
        let next = retire_cancelled_questions(&session, "owning-turn", &emit)
            .await
            .unwrap();
        let remaining = try_get_pending_input_batches(next.state.as_ref()).unwrap();
        assert_eq!(remaining.len(), 2);
        assert_eq!(remaining[0], before[0], "older question remains unchanged");
        assert_eq!(remaining[1].requests, before[1].requests[1..]);
        assert_eq!(
            remaining[1].response_auth_required_request_ids,
            Some(vec!["approval".into()])
        );
        assert_eq!(remaining[1].event, before[1].event);
        let recorded = events.lock().unwrap();
        let [StreamEventBody::InputResolved(event)] = recorded.as_slice() else {
            panic!("only the cancelled owner's native question resolves")
        };
        assert_eq!(
            (event.sequence, event.step_index, event.turn_id.as_str()),
            (17, 4, "owning-turn")
        );
        assert_eq!(event.resolutions.len(), 1);
        assert_eq!(event.resolutions[0].request_id, "question");
        assert_eq!(
            event.resolutions[0].kind,
            adam_protocol::InputRequestKind::Question
        );
        assert_eq!(
            event.resolutions[0].outcome,
            InputResolutionOutcome::Ignored
        );
        assert!(
            event.resolutions[0].response.is_none(),
            "no answer or approval is fabricated"
        );
        for owner in owners {
            assert_eq!(
                next.state_value(crate::prompt_origins::KEY).unwrap()["rows"][owner.as_str()]["closed"],
                true
            );
        }
        assert!(
            crate::prompt_selection::question_hold_for_turn(&next, "owning-turn")
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn cancellation_retires_waiting_question_sibling_without_losing_accepted_partial() {
        use crate::pending_input_batches::{append_pending_input_batch, queue_deferred_step_input};
        let request = |id: &str, kind: &str| {
            serde_json::from_value(json!({
                "kind":kind,"requestId":id,"prompt":id,"allowFreeform":true,
                "action":{"kind":"tool-call","callId":id,"toolName":"ask","input":{}}
            }))
            .unwrap()
        };
        let session = HarnessSession {
            session_id: "partial-questions".into(),
            history: vec![adam_protocol::ModelMessage::user_text(
                "accepted partial answer",
            )]
            .into(),
            ..Default::default()
        };
        let session = append_pending_input_batch(
            &session,
            Some(PendingInputBatchEvent {
                sequence: 1,
                step_index: 0,
                turn_id: "old-turn".into(),
            }),
            None,
            vec![request("standing-approval", "tool-approval")],
            None,
            Vec::new(),
        );
        let session = append_pending_input_batch(
            &session,
            Some(PendingInputBatchEvent {
                sequence: 17,
                step_index: 4,
                turn_id: "owning-turn".into(),
            }),
            None,
            vec![
                request("partial", "question"),
                request("unanswered", "question"),
            ],
            None,
            Vec::new(),
        );
        let session = crate::emission_state::set_harness_emission_state(
            &session,
            &crate::emission_state::HarnessEmissionState {
                session_started: true,
                sequence: 17,
                step_index: 4,
                turn_id: "owning-turn".into(),
                ..Default::default()
            },
        );
        let session = crate::prompt_selection::record_local_requests(&session).unwrap();
        let accepted = crate::types::StepInput {
            input_responses: Some(vec![adam_protocol::InputResponse {
                request_id: "partial".into(),
                option_id: None,
                text: Some("accepted partial answer".into()),
            }]),
            ..Default::default()
        };
        let session = queue_deferred_step_input(&session, &accepted);
        // Reopened native-row fixture: this exact sibling has an accepted partial still
        // waiting on the unanswered sibling. The deferred accepted input is kept as evidence.
        let rows = crate::prompt_origins::rows(
            &session,
            &try_get_pending_input_batches(session.state.as_ref()).unwrap(),
        )
        .unwrap();
        let partial_owner = rows
            .iter()
            .find(|row| row.request.request_id == "partial")
            .unwrap()
            .owner
            .clone();
        let mut recorded = session
            .state_value(crate::prompt_origins::KEY)
            .unwrap()
            .clone();
        recorded["rows"][partial_owner.as_str()]["waiting"] = json!(["accepted-partial"]);
        let session = session.with_state_entry(crate::prompt_origins::KEY, recorded);
        let standing = try_get_pending_input_batches(session.state.as_ref()).unwrap()[0].clone();
        let accepted_before = session
            .state_value(DEFERRED_STEP_INPUT_KEY)
            .unwrap()
            .clone();
        let events = Arc::new(Mutex::new(Vec::new()));
        let recorded = events.clone();
        let emit: HarnessEmitFn = Arc::new(move |event, _| {
            let recorded = recorded.clone();
            Box::pin(async move {
                recorded.lock().unwrap().push(event);
                Ok(())
            })
        });
        let next = retire_cancelled_questions(&session, "owning-turn", &emit)
            .await
            .unwrap();
        assert_eq!(
            try_get_pending_input_batches(next.state.as_ref()).unwrap(),
            vec![standing]
        );
        assert_eq!(
            next.state_value(DEFERRED_STEP_INPUT_KEY),
            Some(&accepted_before)
        );
        assert_eq!(
            next.history, session.history,
            "accepted history is not rewritten"
        );
        assert!(
            !crate::input_requests::has_runnable_deferred_step_input(&next).unwrap(),
            "accepted partial cannot execute a cancelled Question remainder"
        );
        assert_eq!(
            next.state_value(crate::prompt_origins::KEY).unwrap()["rows"][partial_owner.as_str()]["closed"],
            true
        );
        let recorded = events.lock().unwrap();
        let [StreamEventBody::InputResolved(event)] = recorded.as_slice() else {
            panic!("one exact native batch resolution")
        };
        assert_eq!(
            event
                .resolutions
                .iter()
                .map(|resolution| resolution.request_id.as_str())
                .collect::<Vec<_>>(),
            vec!["partial", "unanswered"]
        );
        assert!(event.resolutions.iter().all(|resolution| resolution.outcome
            == InputResolutionOutcome::Ignored
            && resolution.response.is_none()));
    }

    #[tokio::test]
    async fn cancelled_question_publication_failure_returns_no_retirement() {
        let session = held_local_questions();
        let original = serde_json::to_value(&session).unwrap();
        let emit: HarnessEmitFn = Arc::new(|_, _| {
            Box::pin(async { Err(HarnessError::message("question callback or writer failed")) })
        });
        assert!(
            retire_cancelled_questions(&session, "owning-turn", &emit)
                .await
                .is_err()
        );
        assert_eq!(serde_json::to_value(&session).unwrap(), original);
        assert!(
            crate::prompt_selection::question_hold_for_turn(&session, "owning-turn")
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn completed_or_other_turn_questions_never_get_cancellation_resolution() {
        let session = held_local_questions();
        let emit: HarnessEmitFn = Arc::new(|_, _| panic!("no eligible cancellation publication"));
        let untouched = retire_cancelled_questions(&session, "old-turn", &emit)
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(&untouched).unwrap(),
            serde_json::to_value(&session).unwrap()
        );
        let completed =
            crate::emission_state::set_harness_emission_state(&session, &Default::default());
        let untouched = retire_cancelled_questions(&completed, "owning-turn", &emit)
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(&untouched).unwrap(),
            serde_json::to_value(&completed).unwrap()
        );
    }

    #[tokio::test]
    async fn unknown_or_malformed_question_origin_refuses_before_publication() {
        let valid = held_local_questions();
        let mut unknown = valid
            .state_value(crate::pending_input_batches::PENDING_INPUT_BATCHES_KEY)
            .unwrap()
            .clone();
        unknown[1]["requests"][0]["kind"] = json!("future-kind");
        let mut malformed = valid
            .state_value(crate::pending_input_batches::PENDING_INPUT_BATCHES_KEY)
            .unwrap()
            .clone();
        malformed
            .as_array_mut()
            .unwrap()
            .push(json!({"requests":[]}));
        let cases = [
            valid.without_state_entry(crate::prompt_origins::KEY),
            valid.with_state_entry(crate::prompt_origins::KEY, json!(42)),
            valid.with_state_entry(
                crate::pending_input_batches::PENDING_INPUT_BATCHES_KEY,
                unknown,
            ),
            valid.with_state_entry(
                crate::pending_input_batches::PENDING_INPUT_BATCHES_KEY,
                malformed,
            ),
        ];
        let emit: HarnessEmitFn =
            Arc::new(|_, _| panic!("unknown provenance must fail before publication"));
        for session in cases {
            let original = serde_json::to_value(&session).unwrap();
            assert!(
                retire_cancelled_questions(&session, "owning-turn", &emit)
                    .await
                    .is_err()
            );
            assert_eq!(serde_json::to_value(&session).unwrap(), original);
        }
    }

    fn route(child: &str) -> ProxyInputRequest {
        serde_json::from_value(json!({"childContinuationToken":child,"kind":"question","requestOwner":{"callId":"call-original","childSessionId":"child-original","turnId":"child-turn"}})).unwrap()
    }
    fn event() -> PendingInputBatchEvent {
        PendingInputBatchEvent {
            sequence: 17,
            step_index: 4,
            turn_id: "child-turn".into(),
        }
    }
    fn proxy() -> HarnessSession {
        let session = upsert_proxy_input_requests(
            &HarnessSession::default(),
            &[("question".into(), route("child-token"))],
            "child-token",
        );
        session.with_state(
            remember_proxy_coordinates(session.state.as_ref(), &["question".into()], event())
                .unwrap(),
        )
    }

    #[test]
    fn optional_proxy_origin_preserves_reopened_identity_without_inventing_legacy_history() {
        let session: HarnessSession =
            serde_json::from_slice(&serde_json::to_vec(&proxy()).unwrap()).unwrap();
        let before = serde_json::to_value(&session).unwrap();
        assert_eq!(
            verified_proxy_event_if_recorded(session.state.as_ref(), "question").unwrap(),
            Some(event())
        );
        assert_eq!(
            serde_json::to_value(&session).unwrap(),
            before,
            "read-only display lookup"
        );
        let legacy = session.without_state_entry(PROXY_EVENTS);
        assert_eq!(
            verified_proxy_event_if_recorded(legacy.state.as_ref(), "question").unwrap(),
            None
        );
        assert!(
            verified_proxy_event(legacy.state.as_ref(), "question").is_err(),
            "strict getter still refuses absent provenance"
        );
    }

    #[test]
    fn optional_proxy_origin_refuses_malformed_and_replaced_recorded_routes() {
        let session = proxy();
        let malformed = session.with_state_entry(PROXY_EVENTS, json!(42));
        assert!(verified_proxy_event_if_recorded(malformed.state.as_ref(), "question").is_err());
        let replaced = session.with_state_entry(
            PROXY_INPUT_REQUESTS_KEY,
            json!({"question":route("replacement")}),
        );
        assert!(verified_proxy_event_if_recorded(replaced.state.as_ref(), "question").is_err());
    }

    #[test]
    fn retired_proxy_origin_cannot_be_projected_or_backfilled_again() {
        let session = retire_proxy_input_requests(&proxy(), &["question".into()]);
        let reopened: HarnessSession =
            serde_json::from_slice(&serde_json::to_vec(&session).unwrap()).unwrap();
        assert_eq!(
            verified_proxy_event_if_recorded(reopened.state.as_ref(), "question").unwrap(),
            None
        );
        assert!(verified_proxy_event(reopened.state.as_ref(), "question").is_err());
    }

    #[tokio::test]
    async fn clear_proxy_origin_survives_reopen_and_withdraws_exact_original_request() {
        let session: HarnessSession =
            serde_json::from_slice(&serde_json::to_vec(&proxy()).unwrap()).unwrap();
        let events = Arc::new(Mutex::new(Vec::new()));
        let recorded = events.clone();
        let emit: HarnessEmitFn = Arc::new(move |event, _| {
            let recorded = recorded.clone();
            Box::pin(async move {
                recorded.lock().unwrap().push(event);
                Ok(())
            })
        });
        let cleared = withdraw_interactions(&session, Some(&emit), 99)
            .await
            .unwrap();
        assert!(get_proxy_input_requests(cleared.state.as_ref()).is_empty());
        assert!(
            !cleared
                .state
                .as_ref()
                .is_some_and(|s| s.contains_key(PROXY_EVENTS))
        );
        let events = events.lock().unwrap();
        let [StreamEventBody::InputResolved(data)] = events.as_slice() else {
            panic!("exact withdrawal required")
        };
        assert_eq!(
            (data.sequence, data.step_index, data.turn_id.as_str()),
            (17, 4, "child-turn")
        );
        assert_eq!(data.resolutions[0].request_id, "question");
        assert_eq!(data.resolutions[0].outcome, InputResolutionOutcome::Ignored);
        assert!(data.resolutions[0].response.is_none());
    }

    #[tokio::test]
    async fn a_replaced_route_cannot_reuse_the_old_origin_and_normal_retirement_prunes_it() {
        let session = proxy();
        let next = upsert_proxy_input_requests(
            &session,
            &[("question".into(), route("replacement"))],
            "replacement",
        );
        assert!(withdraw_interactions(&next, None, 99).await.is_err());
        let retired = retire_proxy_input_requests(&session, &["question".into()]);
        assert!(
            !retired
                .state
                .as_ref()
                .is_some_and(|s| s.contains_key(PROXY_EVENTS))
        );
    }

    #[tokio::test]
    async fn a_failed_withdrawal_sink_does_not_retire_request_state() {
        let session = proxy();
        let emit: HarnessEmitFn =
            Arc::new(|_, _| Box::pin(async { Err(HarnessError::message("writer unavailable")) }));
        assert!(
            withdraw_interactions(&session, Some(&emit), 99)
                .await
                .is_err()
        );
        assert_eq!(get_proxy_input_requests(session.state.as_ref()).len(), 1);
    }

    #[tokio::test]
    async fn malformed_proxy_state_or_origin_cannot_be_silently_dropped_by_clear() {
        for state in [
            json!({PROXY_INPUT_REQUESTS_KEY:{"bad":42}}),
            json!({PROXY_EVENTS:42}),
        ] {
            let session = HarnessSession {
                state: state.as_object().cloned(),
                ..Default::default()
            };
            assert!(withdraw_interactions(&session, None, 99).await.is_err());
        }
    }
    #[tokio::test]
    async fn clear_declines_only_the_bound_native_authorization_and_prunes_replacements() {
        let challenge:AuthorizationChallenge=serde_json::from_value(json!({"name":"github","attemptId":"original","challenge":{"url":"https://idp.example/signin"},"hookUrl":"https://agent.example/callback"})).unwrap();
        let state =
            crate::authorization::set_pending_authorization(None, std::slice::from_ref(&challenge));
        let state =
            remember_authorization_coordinates(state, std::slice::from_ref(&challenge), event())
                .unwrap();
        let session = HarnessSession {
            state: Some(state),
            ..Default::default()
        };
        let events = Arc::new(Mutex::new(Vec::new()));
        let recorded = events.clone();
        let emit: HarnessEmitFn = Arc::new(move |event, _| {
            let recorded = recorded.clone();
            Box::pin(async move {
                recorded.lock().unwrap().push(event);
                Ok(())
            })
        });
        let cleared = withdraw_interactions(&session, Some(&emit), 99)
            .await
            .unwrap();
        assert!(get_pending_authorization(cleared.state.as_ref()).is_none());
        {
            let events = events.lock().unwrap();
            let [StreamEventBody::AuthorizationCompleted(data)] = events.as_slice() else {
                panic!("exact authorization withdrawal")
            };
            assert_eq!(data.attempt_id.as_deref(), Some("original"));
            assert_eq!(data.outcome, AuthorizationOutcome::Declined);
            assert_eq!(
                (data.sequence, data.step_index, data.turn_id.as_str()),
                (17, 4, "child-turn")
            );
        }
        let replacement = AuthorizationChallenge {
            attempt_id: Some("new".into()),
            ..challenge
        };
        let replaced =
            crate::authorization::set_pending_authorization(session.state.as_ref(), &[replacement]);
        assert!(!replaced.contains_key(AUTH_EVENTS));
        assert!(
            withdraw_interactions(&session.with_state(Some(replaced)), None, 99)
                .await
                .is_err()
        );
    }
    fn held_budget() -> HarnessSession {
        let original = held_local_questions();
        let mut batches = try_get_pending_input_batches(original.state.as_ref()).unwrap();
        let budget = batches[1].requests.pop().unwrap();
        assert_eq!(budget.kind, adam_protocol::InputRequestKind::SessionLimit);
        let event = batches[1].event.clone();
        let base = crate::pending_input_batches::set_pending_input_batches(&original, batches);
        let session = crate::pending_input_batches::append_pending_input_batch(
            &base,
            event,
            None,
            vec![budget],
            None,
            vec![],
        );
        crate::held_turn::latest_input(
            &crate::prompt_selection::record_local_requests(&session).unwrap(),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn budget_withdrawal_discards_only_held_work_and_keeps_other_answers() {
        let selector = adam_protocol::SessionDeliveryCarrier {
            source_event_id: "native-queued-delivery".into(),
            payload_index: 0,
            response_index: Some(1),
            kind: adam_protocol::SessionDeliveryCarrierKind::InputResponse,
        };
        let deferred = crate::types::StepInput {
            session_delivery_carriers: Some(Box::new(adam_protocol::SessionDeliveryCarriers {
                plain_responses: vec![None, Some(selector.clone())],
                message: Some(adam_protocol::SessionDeliveryCarrier {
                    response_index: None,
                    kind: adam_protocol::SessionDeliveryCarrierKind::Message,
                    ..selector.clone()
                }),
                ..Default::default()
            })),
            message: Some("work cancelled with budget hold".into()),
            context: Some(vec!["held context".into()]),
            client_context: Some(vec!["held client context".into()]),
            output_schema: Some(serde_json::Map::new()),
            input_responses: Some(vec![
                adam_protocol::InputResponse {
                    request_id: "limit".into(),
                    option_id: Some("continue".into()),
                    text: None,
                },
                adam_protocol::InputResponse {
                    request_id: "old-question".into(),
                    option_id: None,
                    text: Some("unrelated answer".into()),
                },
            ]),
            ..Default::default()
        };
        let session =
            crate::pending_input_batches::queue_deferred_step_input(&held_budget(), &deferred);
        let before = try_get_pending_input_batches(session.state.as_ref()).unwrap();
        let events = Arc::new(Mutex::new(Vec::new()));
        let recorded = events.clone();
        let emit: HarnessEmitFn = Arc::new(move |event, _| {
            let recorded = recorded.clone();
            Box::pin(async move {
                recorded.lock().unwrap().push(event);
                Ok(())
            })
        });
        let next = retire_cancelled_session_limit(&session, "owning-turn", &emit)
            .await
            .unwrap();
        let pending = try_get_pending_input_batches(next.state.as_ref()).unwrap();
        assert_eq!(pending, before[..2]);
        let queued = crate::pending_input_batches::get_deferred_step_input(&next).unwrap();
        assert!(
            queued.message.is_none()
                && queued.context.is_none()
                && queued.client_context.is_none()
                && queued.output_schema.is_none()
        );
        assert_eq!(
            queued.input_responses,
            Some(vec![deferred.input_responses.unwrap()[1].clone()])
        );
        assert_eq!(
            queued.session_delivery_carriers,
            Some(Box::new(adam_protocol::SessionDeliveryCarriers {
                plain_responses: vec![Some(selector.clone())],
                ..Default::default()
            }))
        );
        let message_only = crate::types::StepInput {
            message: Some("cancelled queued message".into()),
            session_delivery_carriers: Some(Box::new(adam_protocol::SessionDeliveryCarriers {
                message: Some(selector),
                ..Default::default()
            })),
            ..Default::default()
        };
        let message_only =
            crate::pending_input_batches::queue_deferred_step_input(&held_budget(), &message_only);
        assert!(
            cancelled_budget_deferred_input(&message_only, &["limit".into()])
                .unwrap()
                .unwrap()
                .session_delivery_carriers
                .is_none()
        );
        let events = events.lock().unwrap();
        let [StreamEventBody::InputResolved(resolved)] = events.as_slice() else {
            panic!("one owned withdrawal")
        };
        assert_eq!(
            (
                resolved.sequence,
                resolved.step_index,
                resolved.turn_id.as_str()
            ),
            (17, 4, "owning-turn")
        );
        assert_eq!(resolved.resolutions.len(), 1);
        assert_eq!(resolved.resolutions[0].request_id, "limit");
        assert_eq!(
            resolved.resolutions[0].outcome,
            InputResolutionOutcome::Ignored
        );
        assert!(resolved.resolutions[0].response.is_none());
    }

    #[tokio::test]
    async fn budget_withdrawal_error_returns_no_retired_transition() {
        let session = held_budget();
        let emit: HarnessEmitFn = Arc::new(|_, _| {
            Box::pin(async { Err(HarnessError::message("actual withdrawal refused")) })
        });
        assert!(
            retire_cancelled_session_limit(&session, "owning-turn", &emit)
                .await
                .is_err()
        );
        assert!(
            crate::prompt_selection::current_session_limit_hold(&session)
                .unwrap()
                .is_some()
        );
        let completed = crate::emission_state::set_harness_emission_state(
            &session,
            &crate::emission_state::HarnessEmissionState {
                session_started: true,
                sequence: 18,
                ..Default::default()
            },
        );
        let never: HarnessEmitFn =
            Arc::new(|_, _| Box::pin(async { panic!("completed turn cannot be withdrawn") }));
        assert_eq!(
            retire_cancelled_session_limit(&completed, "owning-turn", &never)
                .await
                .unwrap(),
            completed
        );
    }
}
