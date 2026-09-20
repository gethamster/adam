//! Durable approval candidate state (`harness/approval-candidates.ts`).

use adam_protocol::{JsonValue, SessionAuthContext};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use crate::authorization::AuthorizationChallenge;
use crate::error::{HarnessError, HarnessResult};
use crate::types::{SessionStateMap, state_entry, write_state_entry};

pub const APPROVAL_STATE_KEY: &str = "eve.runtime.hitl.approvalState";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ApprovalCandidateStatus {
    Pending,
    AuthorizationRequired,
    Allowed,
    Rejected,
    Failed,
    TimedOut,
    Stale,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalResponderIdentity {
    pub authenticator: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,
    pub principal_id: String,
    pub principal_type: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalCandidateAuditRecord {
    pub candidate_id: String,
    pub request_id: String,
    pub responder: ApprovalResponderIdentity,
    pub status: ApprovalCandidateStatus,
    pub created_at: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_emitted: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ApprovalSettlementOutcome {
    Allowed,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalSettlementAuditRecord {
    pub actor: ApprovalResponderIdentity,
    pub outcome: ApprovalSettlementOutcome,
    pub request_id: String,
    pub settled_at: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_emitted: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActiveApprovalCandidate {
    pub candidate_id: String,
    pub request_id: String,
    pub responder: SessionAuthContext,
    pub status: ApprovalCandidateStatus,
    pub created_at: u64,
    pub expires_at: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authorization_challenges: Option<Vec<AuthorizationChallenge>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_event_emitted: Option<bool>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DurableApprovalState {
    #[serde(default)]
    active_candidates: IndexMap<String, ActiveApprovalCandidate>,
    #[serde(default)]
    next_candidate_sequence: u64,
    #[serde(default)]
    candidate_history: Vec<ApprovalCandidateAuditRecord>,
    #[serde(default)]
    settlements: IndexMap<String, ApprovalSettlementAuditRecord>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ApprovalStateTransition {
    pub changed: bool,
    pub state: Option<SessionStateMap>,
}

pub struct CreateApprovalCandidateInput<'a> {
    pub candidate_id_prefix: String,
    pub created_at: u64,
    pub expires_at: u64,
    pub request_id: String,
    pub responder: SessionAuthContext,
    pub state: Option<&'a SessionStateMap>,
}

/// Creates or deduplicates one responder's Allow candidate for a pending request.
pub fn create_approval_candidate(
    input: CreateApprovalCandidateInput<'_>,
) -> HarnessResult<ApprovalStateTransition> {
    let expired_state = expire_approval_candidates(input.created_at, input.state);
    let approval_state = read_approval_state(expired_state.as_ref());
    if approval_state.settlements.contains_key(&input.request_id) {
        return Ok(ApprovalStateTransition {
            changed: false,
            state: expired_state,
        });
    }
    let duplicate = approval_state.active_candidates.values().any(|candidate| {
        candidate.request_id == input.request_id
            && same_responder(&candidate.responder, &input.responder)
    });
    if duplicate {
        return Ok(ApprovalStateTransition {
            changed: false,
            state: expired_state,
        });
    }
    let prefix_was_used = approval_state
        .active_candidates
        .contains_key(&input.candidate_id_prefix)
        || approval_state
            .candidate_history
            .iter()
            .any(|candidate| candidate.candidate_id == input.candidate_id_prefix);
    let candidate_id = if prefix_was_used {
        format!(
            "{}.{}",
            input.candidate_id_prefix,
            radix36(approval_state.next_candidate_sequence)
        )
    } else {
        input.candidate_id_prefix.clone()
    };
    if approval_state.active_candidates.contains_key(&candidate_id)
        || approval_state
            .candidate_history
            .iter()
            .any(|c| c.candidate_id == candidate_id)
    {
        return Err(HarnessError::message(format!(
            "Approval candidate id collision: \"{candidate_id}\"."
        )));
    }
    let candidate = ActiveApprovalCandidate {
        candidate_id: candidate_id.clone(),
        created_at: input.created_at,
        expires_at: input.expires_at,
        request_id: input.request_id,
        responder: input.responder,
        status: ApprovalCandidateStatus::Pending,
        authorization_challenges: None,
        pending_event_emitted: None,
    };
    let mut next = approval_state.clone();
    next.active_candidates.insert(candidate_id, candidate);
    next.next_candidate_sequence += 1;
    Ok(ApprovalStateTransition {
        changed: true,
        state: Some(write_approval_state(expired_state.as_ref(), &next)),
    })
}

fn radix36(mut value: u64) -> String {
    const DIGITS: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    if value == 0 {
        return "0".into();
    }
    let mut out = Vec::new();
    while value > 0 {
        out.push(DIGITS[(value % 36) as usize]);
        value /= 36;
    }
    out.reverse();
    String::from_utf8(out).expect("ascii")
}

pub fn mark_approval_candidate_pending_event_emitted(
    candidate_id: &str,
    state: Option<&SessionStateMap>,
) -> Option<SessionStateMap> {
    let mut approval_state = read_approval_state(state);
    let Some(candidate) = approval_state.active_candidates.get_mut(candidate_id) else {
        return state.cloned();
    };
    if candidate.pending_event_emitted == Some(true) {
        return state.cloned();
    }
    candidate.pending_event_emitted = Some(true);
    Some(write_approval_state(state, &approval_state))
}

pub fn mark_approval_candidate_history_event_emitted(
    candidate_id: &str,
    state: Option<&SessionStateMap>,
) -> Option<SessionStateMap> {
    let mut approval_state = read_approval_state(state);
    let mut changed = false;
    for candidate in &mut approval_state.candidate_history {
        if candidate.candidate_id == candidate_id && candidate.event_emitted != Some(true) {
            candidate.event_emitted = Some(true);
            changed = true;
        }
    }
    if changed {
        Some(write_approval_state(state, &approval_state))
    } else {
        state.cloned()
    }
}

pub fn mark_approval_settlement_event_emitted(
    request_id: &str,
    state: Option<&SessionStateMap>,
) -> Option<SessionStateMap> {
    let mut approval_state = read_approval_state(state);
    let Some(settlement) = approval_state.settlements.get_mut(request_id) else {
        return state.cloned();
    };
    if settlement.event_emitted == Some(true) {
        return state.cloned();
    }
    settlement.event_emitted = Some(true);
    Some(write_approval_state(state, &approval_state))
}

/// Marks a candidate as waiting on a private authorization challenge.
pub fn mark_approval_candidate_authorization_required(
    authorization_challenges: Vec<AuthorizationChallenge>,
    candidate_id: &str,
    expires_at: Option<u64>,
    state: Option<&SessionStateMap>,
) -> Option<SessionStateMap> {
    let mut approval_state = read_approval_state(state);
    let Some(candidate) = approval_state.active_candidates.get_mut(candidate_id) else {
        return state.cloned();
    };
    candidate.authorization_challenges = Some(authorization_challenges);
    if let Some(expires_at) = expires_at {
        candidate.expires_at = expires_at;
    }
    candidate.status = ApprovalCandidateStatus::AuthorizationRequired;
    Some(write_approval_state(state, &approval_state))
}

/// Finishes one candidate without settling the shared request.
pub fn finish_approval_candidate(
    candidate_id: &str,
    completed_at: u64,
    reason: Option<String>,
    state: Option<&SessionStateMap>,
    status: ApprovalCandidateStatus,
) -> Option<SessionStateMap> {
    let mut approval_state = read_approval_state(state);
    let Some(candidate) = approval_state.active_candidates.shift_remove(candidate_id) else {
        return state.cloned();
    };
    approval_state
        .candidate_history
        .push(to_candidate_audit_record(
            &candidate,
            completed_at,
            reason,
            status,
        ));
    Some(write_approval_state(state, &approval_state))
}

/// Expires active candidates whose deterministic deadline has passed.
pub fn expire_approval_candidates(
    now: u64,
    state: Option<&SessionStateMap>,
) -> Option<SessionStateMap> {
    let mut state = state.cloned();
    let candidates: Vec<ActiveApprovalCandidate> = read_approval_state(state.as_ref())
        .active_candidates
        .into_values()
        .collect();
    for candidate in candidates {
        if candidate.expires_at > now {
            continue;
        }
        state = finish_approval_candidate(
            &candidate.candidate_id,
            now,
            None,
            state.as_ref(),
            ApprovalCandidateStatus::TimedOut,
        );
    }
    state
}

/// Atomically settles an allowed candidate; every losing candidate becomes stale.
pub fn settle_allowed_candidate(
    candidate_id: &str,
    settled_at: u64,
    state: Option<&SessionStateMap>,
) -> HarnessResult<ApprovalStateTransition> {
    let expired_state = expire_approval_candidates(settled_at, state);
    let approval_state = read_approval_state(expired_state.as_ref());
    let Some(candidate) = approval_state.active_candidates.get(candidate_id) else {
        let historical = approval_state
            .candidate_history
            .iter()
            .find(|c| c.candidate_id == candidate_id);
        if historical.is_some_and(|h| approval_state.settlements.contains_key(&h.request_id)) {
            return Ok(ApprovalStateTransition {
                changed: false,
                state: expired_state,
            });
        }
        return Err(HarnessError::message(format!(
            "Unknown approval candidate \"{candidate_id}\"."
        )));
    };
    Ok(settle_request(
        project_responder(&candidate.responder),
        Some(candidate.candidate_id.clone()),
        ApprovalSettlementOutcome::Allowed,
        candidate.request_id.clone(),
        settled_at,
        expired_state.as_ref(),
    ))
}

/// Atomically settles a direct authenticated approval response.
pub fn settle_direct_approval_response(
    actor: &SessionAuthContext,
    outcome: ApprovalSettlementOutcome,
    request_id: &str,
    settled_at: u64,
    state: Option<&SessionStateMap>,
) -> ApprovalStateTransition {
    let state = expire_approval_candidates(settled_at, state);
    settle_request(
        project_responder(actor),
        None,
        outcome,
        request_id.to_string(),
        settled_at,
        state.as_ref(),
    )
}

pub fn get_active_approval_candidate(
    state: Option<&SessionStateMap>,
    candidate_id: &str,
) -> Option<ActiveApprovalCandidate> {
    read_approval_state(state)
        .active_candidates
        .get(candidate_id)
        .cloned()
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ApprovalAuditState {
    pub active_candidates: Vec<ActiveApprovalCandidate>,
    pub candidate_history: Vec<ApprovalCandidateAuditRecord>,
    pub settlements: Vec<ApprovalSettlementAuditRecord>,
}

/// A copy of the durable candidate/audit state for inspection and replay.
pub fn get_approval_audit_state(state: Option<&SessionStateMap>) -> ApprovalAuditState {
    let approval_state = read_approval_state(state);
    ApprovalAuditState {
        active_candidates: approval_state.active_candidates.into_values().collect(),
        candidate_history: approval_state.candidate_history,
        settlements: approval_state.settlements.into_values().collect(),
    }
}

fn settle_request(
    actor: ApprovalResponderIdentity,
    candidate_id: Option<String>,
    outcome: ApprovalSettlementOutcome,
    request_id: String,
    settled_at: u64,
    state: Option<&SessionStateMap>,
) -> ApprovalStateTransition {
    let approval_state = read_approval_state(state);
    if approval_state.settlements.contains_key(&request_id) {
        return ApprovalStateTransition {
            changed: false,
            state: state.cloned(),
        };
    }
    let settlement = ApprovalSettlementAuditRecord {
        actor,
        candidate_id: candidate_id.clone(),
        outcome,
        request_id: request_id.clone(),
        settled_at,
        event_emitted: None,
    };
    let mut active_candidates = IndexMap::new();
    let mut candidate_history = approval_state.candidate_history.clone();
    for (id, candidate) in &approval_state.active_candidates {
        if candidate.request_id != request_id {
            active_candidates.insert(id.clone(), candidate.clone());
            continue;
        }
        let status = if Some(&candidate.candidate_id) == candidate_id.as_ref() {
            ApprovalCandidateStatus::Allowed
        } else {
            ApprovalCandidateStatus::Stale
        };
        candidate_history.push(to_candidate_audit_record(
            candidate, settled_at, None, status,
        ));
    }
    let mut settlements = approval_state.settlements.clone();
    settlements.insert(request_id, settlement);
    let next = DurableApprovalState {
        active_candidates,
        candidate_history,
        next_candidate_sequence: approval_state.next_candidate_sequence,
        settlements,
    };
    ApprovalStateTransition {
        changed: true,
        state: Some(write_approval_state(state, &next)),
    }
}

fn to_candidate_audit_record(
    candidate: &ActiveApprovalCandidate,
    completed_at: u64,
    reason: Option<String>,
    status: ApprovalCandidateStatus,
) -> ApprovalCandidateAuditRecord {
    ApprovalCandidateAuditRecord {
        candidate_id: candidate.candidate_id.clone(),
        request_id: candidate.request_id.clone(),
        responder: project_responder(&candidate.responder),
        status,
        created_at: candidate.created_at,
        completed_at: Some(completed_at),
        event_emitted: None,
        expires_at: Some(candidate.expires_at),
        reason,
    }
}

pub fn project_responder(responder: &SessionAuthContext) -> ApprovalResponderIdentity {
    ApprovalResponderIdentity {
        authenticator: responder.authenticator.clone(),
        issuer: responder.issuer.clone(),
        principal_id: responder.principal_id.clone(),
        principal_type: responder.principal_type.clone(),
    }
}

fn same_responder(a: &SessionAuthContext, b: &SessionAuthContext) -> bool {
    a.authenticator == b.authenticator
        && a.issuer == b.issuer
        && a.principal_id == b.principal_id
        && a.principal_type == b.principal_type
}

fn read_approval_state(state: Option<&SessionStateMap>) -> DurableApprovalState {
    let Some(value) = state_entry(state, APPROVAL_STATE_KEY) else {
        return DurableApprovalState::default();
    };
    let Some(object) = value.as_object() else {
        return DurableApprovalState::default();
    };
    let active_candidates = object
        .get("activeCandidates")
        .and_then(|v| serde_json::from_value(v.clone()).ok())
        .unwrap_or_default();
    let candidate_history: Vec<ApprovalCandidateAuditRecord> = object
        .get("candidateHistory")
        .and_then(|v| serde_json::from_value(v.clone()).ok())
        .unwrap_or_default();
    let settlements = object
        .get("settlements")
        .and_then(|v| serde_json::from_value(v.clone()).ok())
        .unwrap_or_default();
    let mut state = DurableApprovalState {
        active_candidates,
        next_candidate_sequence: 0,
        candidate_history,
        settlements,
    };
    state.next_candidate_sequence = match object
        .get("nextCandidateSequence")
        .and_then(JsonValue::as_u64)
    {
        Some(sequence) => sequence,
        None => (state.active_candidates.len() + state.candidate_history.len()) as u64,
    };
    state
}

fn write_approval_state(
    state: Option<&SessionStateMap>,
    approval_state: &DurableApprovalState,
) -> SessionStateMap {
    write_state_entry(
        state,
        APPROVAL_STATE_KEY,
        serde_json::to_value(approval_state).expect("serializes"),
    )
}
