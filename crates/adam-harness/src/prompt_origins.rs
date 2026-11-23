//! Parent publication order for current native local and child prompt owners.
//! This private data is not consent. Every read rebinds it to the actual pending owner.
use std::collections::{BTreeMap, BTreeSet};

use adam_protocol::{InputRequest, StreamEventBody};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::pending_input_batches::{PendingInputBatch, PendingInputBatchEvent};
use crate::proxy_input_requests::{PROXY_INPUT_REQUESTS_KEY, get_proxy_input_requests};
use crate::types::HarnessSession;
use crate::{HarnessError, HarnessResult};

pub(crate) const KEY: &str = "eve.runtime.promptPublications";
// Refuse rather than silently forget an owner whose late duplicate could resurrect a prompt.
const MAX_OWNERS: usize = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Source {
    Local,
    Proxy,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Publication {
    pub owner: String,
    pub request: InputRequest,
    pub event: Option<PendingInputBatchEvent>,
    pub ordinal: u64,
    pub source: Source,
    #[serde(default)]
    pub closed: bool,
    #[serde(default)]
    pub waiting: BTreeSet<String>,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Publications {
    next: u64,
    rows: BTreeMap<String, Publication>,
}

fn unavailable() -> HarnessError {
    HarnessError::type_error("The native pending prompt order is unavailable")
}
fn hash(value: &impl Serialize) -> HarnessResult<String> {
    Ok(hex::encode(Sha256::digest(
        serde_json::to_vec(value).map_err(|_| unavailable())?,
    )))
}
fn saved(session: &HarnessSession) -> HarnessResult<Publications> {
    let result: Publications = session
        .state_value(KEY)
        .map(|v| serde_json::from_value(v.clone()))
        .transpose()
        .map_err(|_| unavailable())?
        .unwrap_or_default();
    let mut ordinals = BTreeSet::new();
    if result.rows.len() > MAX_OWNERS
        || result.rows.iter().any(|(key, row)| {
            key != &row.owner || row.ordinal >= result.next || !ordinals.insert(row.ordinal)
        })
    {
        return Err(unavailable());
    }
    Ok(result)
}
fn write(session: &HarnessSession, data: Publications) -> HarnessResult<HarnessSession> {
    if data.rows.len() > MAX_OWNERS {
        return Err(unavailable());
    }
    Ok(session.with_state_entry(KEY, serde_json::to_value(data).map_err(|_| unavailable())?))
}
fn local_owner(
    session: &HarnessSession,
    batch: &PendingInputBatch,
    request: &InputRequest,
) -> HarnessResult<String> {
    hash(&(
        "local-prompt-v1",
        &session.session_id,
        &batch.event,
        request,
        &batch.requester,
        batch.requires_response_auth(&request.request_id),
    ))
}
fn proxy_owner(
    session: &HarnessSession,
    id: &str,
) -> HarnessResult<(String, PendingInputBatchEvent)> {
    // The tolerant route accessor must not turn malformed current private owners into emptiness.
    if let Some(raw) = session.state_value(PROXY_INPUT_REQUESTS_KEY) {
        let object = raw.as_object().ok_or_else(unavailable)?;
        if object.len() != get_proxy_input_requests(session.state.as_ref()).len() {
            return Err(unavailable());
        }
    }
    let routes = get_proxy_input_requests(session.state.as_ref());
    let route = routes.get(id).ok_or_else(unavailable)?;
    let event = crate::clear_context::verified_proxy_event(session.state.as_ref(), id)?;
    Ok((
        hash(&("proxy-prompt-v1", &session.session_id, id, route, &event))?,
        event,
    ))
}
fn insert(
    data: &mut Publications,
    owner: String,
    request: InputRequest,
    event: PendingInputBatchEvent,
    source: Source,
) -> HarnessResult<()> {
    if let Some(row) = data.rows.get(&owner) {
        if row.request != request || row.event.as_ref() != Some(&event) || row.source != source {
            return Err(unavailable());
        }
        return Ok(());
    }
    let ordinal = data.next;
    data.next = data.next.checked_add(1).ok_or_else(unavailable)?;
    data.rows.insert(
        owner.clone(),
        Publication {
            owner,
            request,
            event: Some(event),
            ordinal,
            source,
            closed: false,
            waiting: BTreeSet::new(),
        },
    );
    Ok(())
}
fn insert_locals(
    session: &HarnessSession,
    data: &mut Publications,
    batches: &[PendingInputBatch],
) -> HarnessResult<()> {
    for batch in batches {
        if crate::task_prompt_publication::is_hidden(session, batch)? {
            continue;
        }
        // Legacy local owners retain their native vector order, but cannot establish
        // a relative publication order with a child without captured coordinates.
        let Some(event) = batch.event.clone() else {
            continue;
        };
        for request in &batch.requests {
            insert(
                data,
                local_owner(session, batch, request)?,
                request.clone(),
                event.clone(),
                Source::Local,
            )?;
        }
    }
    Ok(())
}

/// Captures a new local publication before its event reaches any channel callback.
pub(crate) fn record_local(
    session: &HarnessSession,
    batches: &[PendingInputBatch],
) -> HarnessResult<HarnessSession> {
    let mut data = saved(session)?;
    // Existing proxies must already have a native publication, not an inferred map order.
    for id in get_proxy_input_requests(session.state.as_ref()).keys() {
        let (owner, _) = proxy_owner(session, id)?;
        if !data.rows.contains_key(&owner) {
            return Err(unavailable());
        }
    }
    insert_locals(session, &mut data, batches)?;
    write(session, data)
}

/// Called after the route and Clear provenance were captured from the admitted child payload.
pub(crate) fn record_proxy(
    session: &HarnessSession,
    requests: &[InputRequest],
    event: PendingInputBatchEvent,
    batches: &[PendingInputBatch],
) -> HarnessResult<HarnessSession> {
    let mut data = saved(session)?;
    for id in get_proxy_input_requests(session.state.as_ref()).keys() {
        let (owner, _) = proxy_owner(session, id)?;
        if !requests.iter().any(|r| &r.request_id == id) && !data.rows.contains_key(&owner) {
            return Err(unavailable());
        }
    }
    // Before any proxy exists, ordered local batches are the existing native local queue.
    insert_locals(session, &mut data, batches)?;
    let routes = get_proxy_input_requests(session.state.as_ref());
    for request in requests {
        let (owner, captured) = proxy_owner(session, &request.request_id)?;
        if captured != event
            || routes
                .get(&request.request_id)
                .is_none_or(|r| r.kind != request.kind)
        {
            return Err(unavailable());
        }
        insert(
            &mut data,
            owner,
            request.clone(),
            event.clone(),
            Source::Proxy,
        )?;
    }
    write(session, data)
}

/// Strict combined rows. A missing cross-source record is unavailable, never an empty queue.
pub(crate) fn rows(
    session: &HarnessSession,
    batches: &[PendingInputBatch],
) -> HarnessResult<Vec<Publication>> {
    let data = saved(session)?;
    let routes = get_proxy_input_requests(session.state.as_ref());
    if let Some(raw) = session.state_value(PROXY_INPUT_REQUESTS_KEY)
        && raw.as_object().is_none_or(|o| o.len() != routes.len())
    {
        return Err(unavailable());
    }
    let mut result = Vec::new();
    for batch in batches {
        if crate::task_prompt_publication::is_hidden(session, batch)? {
            continue;
        }
        for request in &batch.requests {
            let owner = local_owner(session, batch, request)?;
            match data.rows.get(&owner) {
                Some(row)
                    if row.source == Source::Local
                        && row.request == *request
                        && batch.event == row.event =>
                {
                    let mut row = row.clone();
                    if routes.is_empty() {
                        row.ordinal = result.len() as u64;
                    }
                    result.push(row)
                }
                None if routes.is_empty() => {
                    // Legacy all-local queues already have an authoritative vector order.
                    result.push(Publication {
                        owner,
                        request: request.clone(),
                        event: batch.event.clone(),
                        ordinal: result.len() as u64,
                        source: Source::Local,
                        closed: false,
                        waiting: BTreeSet::new(),
                    });
                }
                _ => return Err(unavailable()),
            }
        }
    }
    for id in routes.keys() {
        let (owner, event) = proxy_owner(session, id)?;
        let row = data.rows.get(&owner).ok_or_else(unavailable)?;
        if row.source != Source::Proxy
            || row.request.request_id != *id
            || row.event.as_ref() != Some(&event)
            || row.request.kind != routes[id].kind
        {
            return Err(unavailable());
        }
        // A current link/callback-only sign-in is displayed by authorization.required.
        // Its retained publication prevents resurrection but cannot claim ordinary typed text.
        if routes[id].remote_interaction.as_ref().is_some_and(|owner| {
            owner.request.kind == "sign-in"
                && owner.request.options.as_ref().is_none_or(Vec::is_empty)
                && owner.request.allow_freeform != Some(true)
        }) {
            continue;
        }
        result.push(row.clone());
    }
    let mut ids = BTreeSet::new();
    if result
        .iter()
        .any(|row| !ids.insert(&row.request.request_id))
    {
        return Err(unavailable());
    }
    result.sort_by_key(|r| r.ordinal);
    Ok(result)
}

pub(crate) fn needs_reconciliation(
    session: &HarnessSession,
    batches: &[PendingInputBatch],
) -> HarnessResult<bool> {
    Ok(rows(session, batches).is_err())
}

/// Reconciles only current exact owners using actual parent stream order. Duplicate matches are
/// ambiguous; no child turn counters, route-map order or mutable channel view infer publication.
pub(crate) fn reconcile(
    session: &HarnessSession,
    batches: &[PendingInputBatch],
    events: &[StreamEventBody],
) -> HarnessResult<HarnessSession> {
    let previous = saved(session)?;
    let mut data = Publications::default();
    let routes = get_proxy_input_requests(session.state.as_ref());
    let mut matched = BTreeSet::new();
    for event in events {
        if let StreamEventBody::InputRequested(input) = event {
            let coords = PendingInputBatchEvent {
                sequence: input.sequence,
                step_index: input.step_index,
                turn_id: input.turn_id.clone(),
            };
            for request in &input.requests {
                let local = batches
                    .iter()
                    .find(|b| b.event.as_ref() == Some(&coords) && b.requests.contains(request));
                let proxy = routes
                    .contains_key(&request.request_id)
                    .then(|| proxy_owner(session, &request.request_id))
                    .transpose()?;
                let proxy = proxy.filter(|(_, e)| e == &coords);
                if proxy.is_some() {
                    let route = &routes[&request.request_id];
                    if route.kind != request.kind
                        || route.question.as_ref().is_some_and(|q| {
                            q.allow_freeform != request.allow_freeform
                                || q.options != request.options
                        })
                    {
                        return Err(unavailable());
                    }
                }
                let candidate = match (local, proxy) {
                    (Some(_), Some(_)) => return Err(unavailable()),
                    (Some(batch), None) => {
                        Some((local_owner(session, batch, request)?, Source::Local))
                    }
                    (None, Some((owner, _))) => Some((owner, Source::Proxy)),
                    _ => None,
                };
                if let Some((owner, source)) = candidate {
                    if !matched.insert(owner.clone()) {
                        return Err(unavailable());
                    }
                    insert(
                        &mut data,
                        owner.clone(),
                        request.clone(),
                        coords.clone(),
                        source,
                    )?;
                    if let Some(prior) = previous.rows.get(&owner) {
                        if prior.request != *request
                            || prior.event.as_ref() != Some(&coords)
                            || prior.source != source
                        {
                            return Err(unavailable());
                        }
                        data.rows.get_mut(&owner).expect("inserted").closed = prior.closed;
                    }
                }
            }
        }
        apply_event(&mut data, event);
    }
    // Previously closed owners stay retired if a duplicate old native request arrives later.
    // Only current rows need stream order; inactive tombstones carry no selectable prompt.
    for (owner, prior) in previous.rows {
        if !data.rows.contains_key(&owner) {
            let ordinal = data.next;
            data.next = data.next.checked_add(1).ok_or_else(unavailable)?;
            data.rows.insert(owner, Publication { ordinal, ..prior });
        }
    }
    let next = write(session, data)?;
    rows(&next, batches)?;
    Ok(next)
}

fn apply_event(data: &mut Publications, event: &StreamEventBody) {
    for row in data.rows.values_mut() {
        let Some(coords) = &row.event else {
            continue;
        };
        let matching = |sequence, step_index, turn_id: &str| {
            coords.sequence == sequence
                && coords.step_index == step_index
                && coords.turn_id == turn_id
        };
        match event {
            StreamEventBody::InputResolved(e) if matching(e.sequence, e.step_index, &e.turn_id) => {
                if e.resolutions
                    .iter()
                    .any(|r| r.request_id == row.request.request_id)
                {
                    row.closed = true;
                }
            }
            StreamEventBody::ApprovalCandidate(e)
                if matching(e.sequence, e.step_index, &e.turn_id)
                    && e.request_id == row.request.request_id =>
            {
                if e.outcome == adam_protocol::message::ApprovalCandidateOutcome::Pending {
                    row.waiting.insert(e.candidate_id.clone());
                } else {
                    row.waiting.remove(&e.candidate_id);
                }
            }
            StreamEventBody::ApprovalSettled(e)
                if matching(e.sequence, e.step_index, &e.turn_id)
                    && e.request_id == row.request.request_id =>
            {
                row.closed = true
            }
            _ => {}
        }
    }
}
/// Retiring a route after an acknowledged answer/child completion also retires its exact
/// publication. A duplicate old request cannot revive that already-consumed native owner.
pub(crate) fn retire_proxy_rows(session: &HarnessSession, ids: &[String]) -> HarnessSession {
    let Ok(mut data) = saved(session) else {
        return session.clone();
    };
    if data.rows.is_empty() || ids.is_empty() {
        return session.clone();
    }
    for id in ids {
        if let Ok((owner, _)) = proxy_owner(session, id)
            && let Some(row) = data.rows.get_mut(&owner)
        {
            row.closed = true;
        }
    }
    write(session, data).unwrap_or_else(|_| session.clone())
}

/// Namespaced remote ids cannot be reopened after an authoritative child settlement.
pub(crate) fn is_proxy_request_retired(session: &HarnessSession, id: &str) -> HarnessResult<bool> {
    Ok(saved(session)?
        .rows
        .values()
        .any(|row| row.source == Source::Proxy && row.closed && row.request.request_id == id))
}

pub(crate) fn retain_closed_local_rows(session: &HarnessSession) -> HarnessResult<HarnessSession> {
    let mut data = saved(session)?;
    data.rows
        .retain(|_, row| row.source == Source::Local && row.closed);
    if data.rows.is_empty() {
        Ok(session.without_state_entry(KEY))
    } else {
        write(session, data)
    }
}

pub(crate) fn record_local_resolutions(
    session: &HarnessSession,
    resolved: &[crate::input_request_resolution::ResolvedInputBatch],
) -> HarnessResult<HarnessSession> {
    let mut data = saved(session)?;
    for batch in resolved {
        for row in data.rows.values_mut() {
            if row.source == Source::Local
                && row.event.as_ref() == Some(&batch.event)
                && batch
                    .inputs
                    .iter()
                    .any(|input| input.request == row.request)
            {
                row.closed = true;
            }
        }
    }
    write(session, data)
}

/// Closed native local publications are tombstones, not fresh conversation input.
/// Callers must let a currently pending request with the same id take precedence.
pub(crate) fn retired_local_request_ids(
    session: &HarnessSession,
) -> HarnessResult<BTreeSet<String>> {
    Ok(saved(session)?
        .rows
        .values()
        .filter(|row| row.source == Source::Local && row.closed)
        .map(|row| row.request.request_id.clone())
        .collect())
}

/// Only the verified native child event path calls this, before authored observation.
pub(crate) fn observe(
    session: &HarnessSession,
    event: &StreamEventBody,
) -> HarnessResult<HarnessSession> {
    let mut data = saved(session)?;
    apply_event(&mut data, event);
    write(session, data)
}

#[cfg(test)]
#[path = "prompt_origins_tests.rs"]
mod tests;
