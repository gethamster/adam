//! The actual native owner whose turn a steering message can end. This is not consent.
use adam_protocol::JsonObject;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

use crate::authorization::{
    AuthorizationChallenge, authorization_attempt_key, get_pending_authorization,
};
use crate::pending_input_batches::{
    PendingInputBatch, PendingInputBatchEvent, try_get_pending_input_batches,
};
use crate::types::HarnessSession;
use crate::{HarnessError, HarnessResult};

pub(crate) const KEY: &str = "eve.runtime.heldTurnOwner";
#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
enum Owner {
    Input {
        event: PendingInputBatchEvent,
        requests: BTreeSet<String>,
    },
    Coordination {
        event: PendingInputBatchEvent,
        fingerprint: String,
    },
    Authorization {
        event: PendingInputBatchEvent,
        attempts: BTreeSet<String>,
    },
    Running {
        event: PendingInputBatchEvent,
    },
}
fn invalid() -> HarnessError {
    HarnessError::type_error("The held turn owner is unavailable")
}
fn digest(value: &impl Serialize) -> HarnessResult<String> {
    Ok(hex::encode(Sha256::digest(
        serde_json::to_vec(value).map_err(|_| invalid())?,
    )))
}
fn request_owner(
    session: &HarnessSession,
    batch: &PendingInputBatch,
    request: &adam_protocol::InputRequest,
) -> HarnessResult<String> {
    digest(&(
        &session.session_id,
        &batch.event,
        request,
        &batch.requester,
        batch.requires_response_auth(&request.request_id),
    ))
}
fn save(session: &HarnessSession, owner: Owner) -> HarnessResult<HarnessSession> {
    Ok(session.with_state_entry(KEY, serde_json::to_value(owner).map_err(|_| invalid())?))
}
pub(crate) fn input(
    session: &HarnessSession,
    batch: &PendingInputBatch,
) -> HarnessResult<HarnessSession> {
    let Some(event) = batch.event.clone() else {
        return Ok(session.without_state_entry(KEY));
    };
    let requests = batch
        .requests
        .iter()
        .map(|r| request_owner(session, batch, r))
        .collect::<HarnessResult<BTreeSet<_>>>()?;
    save(session, Owner::Input { event, requests })
}
pub(crate) fn latest_input(session: &HarnessSession) -> HarnessResult<HarnessSession> {
    let Some(batch) = try_get_pending_input_batches(session.state.as_ref())?
        .into_iter()
        .last()
    else {
        return Ok(session.without_state_entry(KEY));
    };
    input(session, &batch)
}
pub(crate) fn coordination(session: &HarnessSession) -> HarnessResult<HarnessSession> {
    let Some(value) = session.state_value(crate::coordination::PENDING_COORDINATION_BATCH_KEY)
    else {
        return Ok(session.without_state_entry(KEY));
    };
    let batch: crate::coordination::PendingCoordinationBatch =
        serde_json::from_value(value.clone()).map_err(|_| invalid())?;
    save(
        session,
        Owner::Coordination {
            event: PendingInputBatchEvent {
                sequence: batch.event.sequence,
                step_index: batch.event.step_index,
                turn_id: batch.event.turn_id.clone(),
            },
            fingerprint: digest(&batch)?,
        },
    )
}
pub(crate) fn authorization(
    mut state: JsonObject,
    challenges: &[AuthorizationChallenge],
    event: PendingInputBatchEvent,
) -> HarnessResult<JsonObject> {
    if !challenges.is_empty() {
        let attempts = challenges
            .iter()
            .map(|c| digest(&(authorization_attempt_key(c), c)))
            .collect::<HarnessResult<BTreeSet<_>>>()?;
        state.insert(
            KEY.into(),
            serde_json::to_value(Owner::Authorization { event, attempts })
                .map_err(|_| invalid())?,
        );
    }
    Ok(state)
}
pub(crate) fn running(
    session: &HarnessSession,
    event: &crate::emission_state::HarnessEmissionState,
) -> HarnessResult<HarnessSession> {
    if event.turn_id.is_empty() {
        return Ok(session.without_state_entry(KEY));
    }
    save(
        session,
        Owner::Running {
            event: PendingInputBatchEvent {
                sequence: event.sequence,
                step_index: event.step_index,
                turn_id: event.turn_id.clone(),
            },
        },
    )
}

/// Missing/stale/malformed evidence never chooses a different historical turn to withdraw.
pub(crate) fn event(session: &HarnessSession) -> Option<PendingInputBatchEvent> {
    let owner: Owner = serde_json::from_value(session.state_value(KEY)?.clone()).ok()?;
    match owner {
        Owner::Input { event, requests } => {
            let valid = try_get_pending_input_batches(session.state.as_ref())
                .ok()?
                .iter()
                .any(|batch| {
                    batch.event.as_ref() == Some(&event)
                        && batch.requests.iter().any(|request| {
                            request_owner(session, batch, request)
                                .ok()
                                .is_some_and(|key| requests.contains(&key))
                        })
                });
            valid.then_some(event)
        }
        Owner::Coordination { event, fingerprint } => {
            let batch: crate::coordination::PendingCoordinationBatch = serde_json::from_value(
                session
                    .state_value(crate::coordination::PENDING_COORDINATION_BATCH_KEY)?
                    .clone(),
            )
            .ok()?;
            (digest(&batch).ok()? == fingerprint).then_some(event)
        }
        Owner::Authorization { event, attempts } => {
            let pending = get_pending_authorization(session.state.as_ref())?;
            pending
                .challenges
                .iter()
                .any(|c| {
                    digest(&(authorization_attempt_key(c), c))
                        .ok()
                        .is_some_and(|key| attempts.contains(&key))
                })
                .then_some(event)
        }
        Owner::Running { event } => {
            let current = crate::emission_state::get_harness_emission_state(session.state.as_ref());
            (current.sequence == event.sequence
                && current.turn_id == event.turn_id
                && !current.turn_id.is_empty())
            .then_some(event)
        }
    }
}
pub(crate) fn prune(session: &HarnessSession, settled: bool) -> HarnessSession {
    if settled || event(session).is_none() {
        session.without_state_entry(KEY)
    } else {
        session.clone()
    }
}
