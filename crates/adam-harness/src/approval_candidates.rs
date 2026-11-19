//! Durable approval candidate state (`harness/approval-candidates.ts`).

use adam_definitions::approval::ApprovalResponseKind;
use adam_protocol::{JsonValue, SessionAuthContext};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use crate::authorization::AuthorizationChallenge;
use crate::error::{HarnessError, HarnessResult};
use crate::types::{SessionStateMap, state_entry, write_state_entry};

const VERIFIED_RESPONDERS_KEY: &str = "eve.runtime.hitl.verifiedApprovalResponders";

pub const APPROVAL_STATE_KEY: &str = "eve.runtime.hitl.approvalState";

fn is_approve(decision: &ApprovalResponseKind) -> bool {
    *decision == ApprovalResponseKind::Approve
}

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

pub use adam_protocol::ResponderIdentity as ApprovalResponderIdentity;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalCandidateAuditRecord {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "adam_protocol::deserialize_optional_receipt_id"
    )]
    pub receipt_id: Option<String>,
    #[serde(default, skip_serializing_if = "is_approve")]
    pub decision: ApprovalResponseKind,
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
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "adam_protocol::deserialize_optional_receipt_id"
    )]
    pub deciding_receipt_id: Option<String>,
    /// Logical admission order shared by responses submitted in one delivery.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_order: Option<u64>,
    /// The original accepted answer note; later answers cannot replace it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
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
    /// The first native admitted answer for this candidate. Later submissions never replace it.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "adam_protocol::deserialize_optional_receipt_id"
    )]
    pub receipt_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_order: Option<u64>,
    /// Old records only represented approval; omission retains that meaning and wire shape.
    #[serde(default, skip_serializing_if = "is_approve")]
    pub decision: ApprovalResponseKind,
    /// Saved with the candidate before authorization and copied only to its settlement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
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
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    request_events:
        std::collections::BTreeMap<String, crate::pending_input_batches::PendingInputBatchEvent>,
    #[serde(default, skip_serializing_if = "is_zero")]
    next_response_sequence: u64,
    #[serde(default)]
    active_candidates: IndexMap<String, ActiveApprovalCandidate>,
    #[serde(default)]
    next_candidate_sequence: u64,
    #[serde(default)]
    candidate_history: Vec<ApprovalCandidateAuditRecord>,
    #[serde(default)]
    settlements: IndexMap<String, ApprovalSettlementAuditRecord>,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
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
    create_approval_candidate_for_decision(input, ApprovalResponseKind::Approve)
}

/// Persist the submitted decision before its response policy runs.
pub fn create_approval_candidate_for_decision(
    input: CreateApprovalCandidateInput<'_>,
    decision: ApprovalResponseKind,
) -> HarnessResult<ApprovalStateTransition> {
    create_approval_candidate_with_note(input, decision, None)
}

/// Persists the first submitted note with its responder-bound decision.
pub fn create_approval_candidate_with_note(
    input: CreateApprovalCandidateInput<'_>,
    decision: ApprovalResponseKind,
    text: Option<String>,
) -> HarnessResult<ApprovalStateTransition> {
    create_approval_candidate_with_note_at(input, decision, text, None, None)
}

pub(crate) fn create_approval_candidate_with_note_at(
    input: CreateApprovalCandidateInput<'_>,
    decision: ApprovalResponseKind,
    text: Option<String>,
    response_order: Option<u64>,
    receipt_id: Option<String>,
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
            && candidate.decision == decision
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
        receipt_id: receipt_id.filter(|id| adam_protocol::is_receipt_identifier(id)),
        response_order,
        decision,
        text,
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

/// Fails the unavailable call's candidate and retires every competing answer to its request.
pub(crate) fn fail_unavailable_approval_request(
    candidate_id: &str,
    request_id: &str,
    completed_at: u64,
    state: Option<&SessionStateMap>,
) -> Option<SessionStateMap> {
    let candidates = get_approval_audit_state(state).active_candidates;
    let mut state = state.cloned();
    for candidate in candidates
        .iter()
        .filter(|candidate| candidate.request_id == request_id)
    {
        state = crate::authorization::clear_pending_authorization(
            state.as_ref(),
            Some(
                &candidate
                    .authorization_challenges
                    .iter()
                    .flatten()
                    .map(crate::authorization::authorization_attempt_key)
                    .collect::<Vec<_>>(),
            ),
        );
        state = finish_approval_candidate(
            &candidate.candidate_id,
            completed_at,
            Some(crate::input_request_resolution::TOOL_UNAVAILABLE_MESSAGE.into()),
            state.as_ref(),
            if candidate.candidate_id == candidate_id {
                ApprovalCandidateStatus::Failed
            } else {
                ApprovalCandidateStatus::Stale
            },
        );
    }
    state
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
        candidate.responder.clone(),
        Some(candidate.candidate_id.clone()),
        match candidate.decision {
            ApprovalResponseKind::Approve => ApprovalSettlementOutcome::Allowed,
            ApprovalResponseKind::Cancel => ApprovalSettlementOutcome::Cancelled,
        },
        candidate.request_id.clone(),
        settled_at,
        expired_state.as_ref(),
        candidate.text.clone(),
        candidate.response_order,
        candidate.receipt_id.clone(),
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
    settle_direct_approval_response_with_note(actor, outcome, request_id, settled_at, state, None)
}

/// Atomically preserves the first accepted direct decision and its note.
pub fn settle_direct_approval_response_with_note(
    actor: &SessionAuthContext,
    outcome: ApprovalSettlementOutcome,
    request_id: &str,
    settled_at: u64,
    state: Option<&SessionStateMap>,
    text: Option<String>,
) -> ApprovalStateTransition {
    settle_direct_approval_response_with_note_at(
        actor, outcome, request_id, settled_at, state, text, None, None,
    )
}

pub(crate) fn settle_direct_approval_response_with_note_at(
    actor: &SessionAuthContext,
    outcome: ApprovalSettlementOutcome,
    request_id: &str,
    settled_at: u64,
    state: Option<&SessionStateMap>,
    text: Option<String>,
    response_order: Option<u64>,
    receipt_id: Option<String>,
) -> ApprovalStateTransition {
    let state = expire_approval_candidates(settled_at, state);
    settle_request(
        actor.clone(),
        None,
        outcome,
        request_id.to_string(),
        settled_at,
        state.as_ref(),
        text,
        response_order,
        receipt_id,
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
    actor: SessionAuthContext,
    candidate_id: Option<String>,
    outcome: ApprovalSettlementOutcome,
    request_id: String,
    settled_at: u64,
    state: Option<&SessionStateMap>,
    text: Option<String>,
    response_order: Option<u64>,
    deciding_receipt_id: Option<String>,
) -> ApprovalStateTransition {
    let approval_state = read_approval_state(state);
    if approval_state.settlements.contains_key(&request_id) {
        return ApprovalStateTransition {
            changed: false,
            state: state.cloned(),
        };
    }
    let settlement = ApprovalSettlementAuditRecord {
        deciding_receipt_id: deciding_receipt_id
            .filter(|id| adam_protocol::is_receipt_identifier(id)),
        response_order,
        text,
        actor: project_responder(&actor),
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
    let settlement_request_id = request_id.clone();
    settlements.insert(request_id, settlement);
    let next = DurableApprovalState {
        request_events: approval_state.request_events.clone(),
        next_response_sequence: approval_state.next_response_sequence,
        active_candidates,
        candidate_history,
        next_candidate_sequence: approval_state.next_candidate_sequence,
        settlements,
    };
    let mut written = write_approval_state(state, &next);
    if outcome == ApprovalSettlementOutcome::Allowed {
        let mut responders = verified_responders(state);
        responders.insert(settlement_request_id, actor);
        written.insert(
            VERIFIED_RESPONDERS_KEY.into(),
            serde_json::to_value(responders).expect("verified responders serialize"),
        );
    }
    ApprovalStateTransition {
        changed: true,
        state: Some(written),
    }
}

fn to_candidate_audit_record(
    candidate: &ActiveApprovalCandidate,
    completed_at: u64,
    reason: Option<String>,
    status: ApprovalCandidateStatus,
) -> ApprovalCandidateAuditRecord {
    ApprovalCandidateAuditRecord {
        receipt_id: candidate.receipt_id.clone(),
        decision: candidate.decision,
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
    responder.into()
}

pub(crate) fn same_responder(a: &SessionAuthContext, b: &SessionAuthContext) -> bool {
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
        request_events: object
            .get("requestEvents")
            .and_then(|value| serde_json::from_value(value.clone()).ok())
            .unwrap_or_default(),
        next_response_sequence: object
            .get("nextResponseSequence")
            .and_then(JsonValue::as_u64)
            .unwrap_or_default(),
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

pub(crate) fn approval_request_event(
    state: Option<&SessionStateMap>,
    request_id: &str,
) -> Option<crate::pending_input_batches::PendingInputBatchEvent> {
    read_approval_state(state).request_events.remove(request_id)
}

/// Allocate once for one admitted response delivery, independent of clock resolution.
pub(crate) fn begin_approval_response_delivery(
    state: Option<&SessionStateMap>,
) -> HarnessResult<(u64, SessionStateMap)> {
    let mut next = read_approval_state(state);
    // Preserve the native parked request's original coordinates before resolution removes it.
    // A later response/current turn cannot replace a previously captured origin.
    for batch in crate::pending_input_batches::get_pending_input_batches(state) {
        if let Some(event) = batch.event {
            for request in batch.requests {
                next.request_events
                    .entry(request.request_id)
                    .or_insert_with(|| event.clone());
            }
        }
    }
    next.next_response_sequence = next
        .next_response_sequence
        .checked_add(1)
        .ok_or_else(|| HarnessError::message("Approval response order overflow."))?;
    Ok((
        next.next_response_sequence,
        write_approval_state(state, &next),
    ))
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

fn verified_responders(
    state: Option<&SessionStateMap>,
) -> std::collections::BTreeMap<String, SessionAuthContext> {
    state_entry(state, VERIFIED_RESPONDERS_KEY)
        .and_then(|value| serde_json::from_value(value.clone()).ok())
        .unwrap_or_default()
}
/// Private winning snapshot; public audit identities never supply credential authority.
pub(crate) fn verified_approval_responder(
    state: Option<&SessionStateMap>,
    request_id: &str,
) -> Option<SessionAuthContext> {
    verified_responders(state).remove(request_id)
}
pub(crate) fn forget_verified_approval_responders(
    session: &crate::types::HarnessSession,
    ids: &[String],
) -> crate::types::HarnessSession {
    let mut responders = verified_responders(session.state.as_ref());
    for id in ids {
        responders.remove(id);
    }
    if responders.is_empty() {
        session.without_state_entry(VERIFIED_RESPONDERS_KEY)
    } else {
        session.with_state_entry(
            VERIFIED_RESPONDERS_KEY,
            serde_json::to_value(responders).expect("verified responders serialize"),
        )
    }
}

#[cfg(test)]
mod tests {
    //! Port of `harness/approval-candidates.test.ts`.

    use super::*;
    use adam_protocol::AuthAttributeValue;
    use std::collections::BTreeMap;

    #[test]
    fn native_receipt_original_request_event_survives_resolution_and_private_reload() {
        let pending = |turn: &str| {
            serde_json::json!([{
                "event":{"turnId":turn,"sequence":4,"stepIndex":2},
                "requests":[{"kind":"tool-approval","requestId":"approval","prompt":"Approve?",
                    "action":{"kind":"tool-call","callId":"call","toolName":"deploy","input":{}}}],
                "responseMessages":[]
            }])
        };
        let state: SessionStateMap = [(
            crate::pending_input_batches::PENDING_INPUT_BATCHES_KEY.into(),
            pending("original"),
        )]
        .into_iter()
        .collect();
        let (_, mut captured) = begin_approval_response_delivery(Some(&state)).unwrap();
        captured.insert(
            crate::pending_input_batches::PENDING_INPUT_BATCHES_KEY.into(),
            pending("later"),
        );
        let (_, captured) = begin_approval_response_delivery(Some(&captured)).unwrap();
        let settled = settle_direct_approval_response_with_note_at(
            &responder("person"),
            ApprovalSettlementOutcome::Allowed,
            "approval",
            200,
            Some(&captured),
            None,
            Some(1),
            Some("event".into()),
        );
        let mut state = settled.state.unwrap();
        state.remove(crate::pending_input_batches::PENDING_INPUT_BATCHES_KEY);
        let restored: SessionStateMap =
            serde_json::from_value(serde_json::to_value(state).unwrap()).unwrap();
        let origin = approval_request_event(Some(&restored), "approval").unwrap();
        assert_eq!(origin.turn_id, "original");
        assert_eq!((origin.sequence, origin.step_index), (4, 2));
        assert!(approval_request_event(None, "approval").is_none());
    }

    #[test]
    fn native_receipt_first_candidate_and_direct_settlement_survive_private_reload() {
        let submit = |state: Option<&SessionStateMap>, receipt: &str| {
            create_approval_candidate_with_note_at(
                CreateApprovalCandidateInput {
                    candidate_id_prefix: "candidate".into(),
                    created_at: 100,
                    expires_at: 700,
                    request_id: "approval".into(),
                    responder: responder("reviewer"),
                    state,
                },
                ApprovalResponseKind::Approve,
                None,
                Some(1),
                Some(receipt.into()),
            )
            .unwrap()
        };
        let first = submit(None, "first-event");
        let duplicate = submit(first.state.as_ref(), "later-event");
        assert!(!duplicate.changed);
        let state: SessionStateMap =
            serde_json::from_value(serde_json::to_value(duplicate.state.unwrap()).unwrap())
                .unwrap();
        let candidate = get_active_approval_candidate(Some(&state), "candidate").unwrap();
        assert_eq!(candidate.receipt_id.as_deref(), Some("first-event"));
        let settled = settle_allowed_candidate("candidate", 200, Some(&state)).unwrap();
        let audit = get_approval_audit_state(settled.state.as_ref());
        assert_eq!(
            audit.settlements[0].deciding_receipt_id.as_deref(),
            Some("first-event")
        );
        assert_eq!(
            audit.candidate_history[0].receipt_id.as_deref(),
            Some("first-event")
        );

        let direct = settle_direct_approval_response_with_note_at(
            &responder("requester"),
            ApprovalSettlementOutcome::Allowed,
            "direct",
            200,
            None,
            None,
            Some(2),
            Some("direct-event".into()),
        );
        let repeated = settle_direct_approval_response_with_note_at(
            &responder("other"),
            ApprovalSettlementOutcome::Cancelled,
            "direct",
            201,
            direct.state.as_ref(),
            None,
            Some(3),
            Some("other-event".into()),
        );
        assert!(!repeated.changed);
        let audit = get_approval_audit_state(repeated.state.as_ref());
        assert_eq!(
            audit.settlements[0].deciding_receipt_id.as_deref(),
            Some("direct-event")
        );
        assert_eq!(audit.settlements[0].actor.principal_id, "requester");
    }

    fn responder(principal_id: &str) -> SessionAuthContext {
        let mut attributes: BTreeMap<String, AuthAttributeValue> = BTreeMap::new();
        attributes.insert("workspace".into(), AuthAttributeValue::One("T1".into()));
        SessionAuthContext {
            attributes,
            authenticator: "slack-webhook".into(),
            issuer: Some("slack:T1".into()),
            principal_id: principal_id.into(),
            principal_type: "user".into(),
            subject: None,
        }
    }

    fn create(
        candidate_id: &str,
        principal_id: &str,
        request_id: Option<&str>,
        state: Option<&SessionStateMap>,
    ) -> ApprovalStateTransition {
        create_approval_candidate(CreateApprovalCandidateInput {
            candidate_id_prefix: candidate_id.into(),
            created_at: 100,
            expires_at: 700,
            request_id: request_id.unwrap_or("request-1").into(),
            responder: responder(principal_id),
            state,
        })
        .expect("candidate created")
    }

    fn history_ids(audit: &ApprovalAuditState) -> Vec<(&str, ApprovalCandidateStatus)> {
        audit
            .candidate_history
            .iter()
            .map(|record| (record.candidate_id.as_str(), record.status))
            .collect()
    }

    #[test]
    fn persists_the_complete_responder_while_a_candidate_is_active() {
        let transition = create("candidate-1", "U1", None, None);

        assert!(transition.changed);
        assert_eq!(
            get_approval_audit_state(transition.state.as_ref()).active_candidates,
            vec![ActiveApprovalCandidate {
                receipt_id: None,
                response_order: None,
                text: None,
                decision: ApprovalResponseKind::Approve,
                candidate_id: "candidate-1".into(),
                created_at: 100,
                expires_at: 700,
                request_id: "request-1".into(),
                responder: responder("U1"),
                status: ApprovalCandidateStatus::Pending,
                authorization_challenges: None,
                pending_event_emitted: None,
            }]
        );
    }

    #[test]
    fn silently_deduplicates_one_responders_active_candidate() {
        let first = create("candidate-1", "U1", None, None);
        let duplicate = create("candidate-1", "U1", None, first.state.as_ref());

        assert!(!duplicate.changed);
        assert_eq!(duplicate.state, first.state);
    }

    #[test]
    fn legacy_approve_candidates_keep_their_wire_shape_and_cancellations_recover() {
        let created = create("candidate-legacy", "U1", None, None);
        let candidate = get_approval_audit_state(created.state.as_ref())
            .active_candidates
            .into_iter()
            .next()
            .unwrap();
        let old_wire = serde_json::to_value(&candidate).unwrap();
        assert!(old_wire.get("decision").is_none());
        assert!(old_wire.get("text").is_none());
        let recovered: ActiveApprovalCandidate = serde_json::from_value(old_wire.clone()).unwrap();
        assert_eq!(recovered.decision, ApprovalResponseKind::Approve);
        assert_eq!(recovered.text, None);
        assert_eq!(serde_json::to_value(recovered).unwrap(), old_wire);
        let cancellation = ActiveApprovalCandidate {
            decision: ApprovalResponseKind::Cancel,
            ..candidate
        };
        let wire = serde_json::to_value(&cancellation).unwrap();
        assert_eq!(wire["decision"], "cancel");
        assert_eq!(
            serde_json::from_value::<ActiveApprovalCandidate>(wire).unwrap(),
            cancellation
        );
    }

    #[test]
    fn legacy_settlements_without_notes_retain_their_wire_shape() {
        let transition = settle_direct_approval_response(
            &responder("U1"),
            ApprovalSettlementOutcome::Allowed,
            "legacy",
            100,
            None,
        );
        let settlement = get_approval_audit_state(transition.state.as_ref())
            .settlements
            .remove(0);
        let old_wire = serde_json::to_value(&settlement).unwrap();
        assert!(old_wire.get("text").is_none());
        let restored: ApprovalSettlementAuditRecord =
            serde_json::from_value(old_wire.clone()).unwrap();
        assert_eq!(restored.text, None);
        assert_eq!(serde_json::to_value(restored).unwrap(), old_wire);
    }

    #[test]
    fn defensively_deduplicates_the_same_responder_under_another_id() {
        let first = create("candidate-1", "U1", None, None);
        let duplicate = create("candidate-2", "U1", None, first.state.as_ref());

        assert!(!duplicate.changed);
    }

    #[test]
    fn allows_different_responders_to_validate_concurrently() {
        let first = create("candidate-1", "U1", None, None);
        let second = create("candidate-2", "U2", None, first.state.as_ref());

        assert!(second.changed);
        assert_eq!(
            get_approval_audit_state(second.state.as_ref())
                .active_candidates
                .len(),
            2
        );
    }

    #[test]
    fn tracks_authorization_required_state_and_provider_expiry() {
        let first = create("candidate-1", "U1", None, None);
        let state = mark_approval_candidate_authorization_required(
            Vec::new(),
            "candidate-1",
            Some(500),
            first.state.as_ref(),
        );

        let audit = get_approval_audit_state(state.as_ref());
        assert_eq!(audit.active_candidates[0].expires_at, 500);
        assert_eq!(
            audit.active_candidates[0].status,
            ApprovalCandidateStatus::AuthorizationRequired
        );
    }

    #[test]
    fn retains_the_original_challenge_binding_when_rehydrating_candidate_state() {
        let first = create("candidate-1", "U1", None, None);
        let challenge: AuthorizationChallenge = serde_json::from_value(serde_json::json!({
            "candidateId":"candidate-1", "name":"protected", "challenge":{},
            "hookUrl":"https://private.example/callback",
            "principal":{"type":"user","id":"U1","issuer":"corp"},
            "principalIdentity":{"authenticator":"original-auth","issuer":"corp","principalId":"U1","principalType":"user"}
        })).unwrap();
        let state = mark_approval_candidate_authorization_required(
            vec![challenge.clone()],
            "candidate-1",
            Some(500),
            first.state.as_ref(),
        );
        // Durable state crosses serialization before another coordinator pass can resume it.
        let restored: Option<SessionStateMap> =
            serde_json::from_value(serde_json::to_value(state).unwrap()).unwrap();
        let candidate = get_active_approval_candidate(restored.as_ref(), "candidate-1").unwrap();
        assert_eq!(candidate.authorization_challenges.unwrap(), vec![challenge]);
        assert_eq!(candidate.responder.principal_id, "U1");
    }

    #[test]
    fn projects_the_responder_to_narrow_identity_in_terminal_history() {
        let first = create("candidate-1", "U1", None, None);
        let state = finish_approval_candidate(
            "candidate-1",
            200,
            None,
            first.state.as_ref(),
            ApprovalCandidateStatus::Rejected,
        );

        assert_eq!(
            get_approval_audit_state(state.as_ref()).candidate_history[0].responder,
            ApprovalResponderIdentity {
                authenticator: "slack-webhook".into(),
                issuer: Some("slack:T1".into()),
                principal_id: "U1".into(),
                principal_type: "user".into(),
            }
        );
    }

    #[test]
    fn persists_safe_rejection_feedback_and_permits_a_later_retry() {
        let first = create("candidate-1", "U1", None, None);
        let rejected = finish_approval_candidate(
            "candidate-1",
            200,
            Some("GitHub write permission is required.".into()),
            first.state.as_ref(),
            ApprovalCandidateStatus::Rejected,
        );
        let retry = create("candidate-1", "U1", None, rejected.as_ref());

        let audit = get_approval_audit_state(retry.state.as_ref());
        assert_eq!(audit.candidate_history.len(), 1);
        let record = &audit.candidate_history[0];
        assert_eq!(record.candidate_id, "candidate-1");
        assert_eq!(
            record.reason.as_deref(),
            Some("GitHub write permission is required.")
        );
        assert_eq!(record.status, ApprovalCandidateStatus::Rejected);
        assert!(retry.changed);
    }

    #[test]
    fn expires_stale_candidates_intrinsically_before_creating_another_candidate() {
        let first = create("candidate-1", "U1", None, None);
        let next = create_approval_candidate(CreateApprovalCandidateInput {
            candidate_id_prefix: "candidate-2".into(),
            created_at: 800,
            expires_at: 1_400,
            request_id: "request-1".into(),
            responder: responder("U2"),
            state: first.state.as_ref(),
        })
        .expect("candidate created");

        let audit = get_approval_audit_state(next.state.as_ref());
        assert_eq!(
            audit
                .active_candidates
                .iter()
                .map(|candidate| candidate.candidate_id.as_str())
                .collect::<Vec<_>>(),
            vec!["candidate-2"]
        );
        assert_eq!(
            history_ids(&audit),
            vec![("candidate-1", ApprovalCandidateStatus::TimedOut)]
        );
    }

    #[test]
    fn expires_only_candidates_whose_deadline_has_passed() {
        let first = create("candidate-1", "U1", None, None);
        let second = create_approval_candidate(CreateApprovalCandidateInput {
            candidate_id_prefix: "candidate-2".into(),
            created_at: 100,
            expires_at: 900,
            request_id: "request-1".into(),
            responder: responder("U2"),
            state: first.state.as_ref(),
        })
        .expect("candidate created");
        let state = expire_approval_candidates(800, second.state.as_ref());
        let audit = get_approval_audit_state(state.as_ref());

        assert_eq!(
            audit
                .active_candidates
                .iter()
                .map(|candidate| candidate.candidate_id.as_str())
                .collect::<Vec<_>>(),
            vec!["candidate-2"]
        );
        assert_eq!(
            history_ids(&audit),
            vec![("candidate-1", ApprovalCandidateStatus::TimedOut)]
        );
    }

    #[test]
    fn atomically_settles_the_first_allowed_candidate_and_stales_competitors() {
        let first = create("candidate-1", "U1", None, None);
        let second = create("candidate-2", "U2", None, first.state.as_ref());
        let winner =
            settle_allowed_candidate("candidate-2", 300, second.state.as_ref()).expect("settled");
        let late =
            settle_allowed_candidate("candidate-1", 400, winner.state.as_ref()).expect("settled");
        let audit = get_approval_audit_state(late.state.as_ref());

        assert!(winner.changed);
        assert!(!late.changed);
        assert!(audit.active_candidates.is_empty());
        let history = history_ids(&audit);
        assert!(history.contains(&("candidate-1", ApprovalCandidateStatus::Stale)));
        assert!(history.contains(&("candidate-2", ApprovalCandidateStatus::Allowed)));
    }

    #[test]
    fn lets_cancel_win_atomically_and_stales_every_allow_candidate() {
        let first = create("candidate-1", "U1", None, None);
        let cancelled = settle_direct_approval_response(
            &responder("U2"),
            ApprovalSettlementOutcome::Cancelled,
            "request-1",
            250,
            first.state.as_ref(),
        );
        let late = settle_allowed_candidate("candidate-1", 300, cancelled.state.as_ref())
            .expect("settled");

        assert!(cancelled.changed);
        assert!(!late.changed);
    }

    #[test]
    fn does_not_let_a_candidate_start_after_terminal_settlement() {
        let first = create("candidate-1", "U1", None, None);
        let settled =
            settle_allowed_candidate("candidate-1", 300, first.state.as_ref()).expect("settled");
        let late = create("candidate-2", "U2", None, settled.state.as_ref());

        assert!(!late.changed);
    }

    #[test]
    fn keeps_unrelated_requests_active_when_another_request_settles() {
        let first = create("candidate-1", "U1", None, None);
        let unrelated = create("candidate-2", "U2", Some("request-2"), first.state.as_ref());
        let settled = settle_allowed_candidate("candidate-1", 300, unrelated.state.as_ref())
            .expect("settled");

        let audit = get_approval_audit_state(settled.state.as_ref());
        assert_eq!(audit.active_candidates.len(), 1);
        assert_eq!(audit.active_candidates[0].candidate_id, "candidate-2");
        assert_eq!(audit.active_candidates[0].request_id, "request-2");
    }
}

#[cfg(test)]
mod verified_snapshot_tests {
    use super::*;
    use serde_json::json;
    fn actor(id: &str) -> SessionAuthContext {
        serde_json::from_value(json!({"attributes":{"private":format!("claim-{id}")},"authenticator":"verified","issuer":format!("issuer-{id}"),"principalId":id,"principalType":"user"})).unwrap()
    }
    #[test]
    fn first_winning_candidate_keeps_private_full_snapshot_across_cold_serde_and_public_audit_stays_narrow()
     {
        let first = create_approval_candidate(CreateApprovalCandidateInput {
            candidate_id_prefix: "candidate".into(),
            created_at: 100,
            expires_at: 1000,
            request_id: "request".into(),
            responder: actor("bob"),
            state: None,
        })
        .unwrap();
        let second = create_approval_candidate(CreateApprovalCandidateInput {
            candidate_id_prefix: "competitor".into(),
            created_at: 101,
            expires_at: 1000,
            request_id: "request".into(),
            responder: actor("carol"),
            state: first.state.as_ref(),
        })
        .unwrap();
        let id = get_approval_audit_state(second.state.as_ref())
            .active_candidates
            .iter()
            .find(|c| c.responder.principal_id == "bob")
            .unwrap()
            .candidate_id
            .clone();
        let settled = settle_allowed_candidate(&id, 102, second.state.as_ref()).unwrap();
        let state: Option<SessionStateMap> =
            serde_json::from_value(serde_json::to_value(settled.state).unwrap()).unwrap();
        assert_eq!(
            verified_approval_responder(state.as_ref(), "request"),
            Some(actor("bob"))
        );
        let public = get_approval_audit_state(state.as_ref());
        let public =
            serde_json::to_string(&(public.settlements, public.candidate_history)).unwrap();
        assert!(!public.contains("claim-bob"));
        assert!(
            public.contains("issuer-bob"),
            "existing public identity wire shape is preserved"
        );
        let repeat = settle_direct_approval_response(
            &actor("carol"),
            ApprovalSettlementOutcome::Allowed,
            "request",
            103,
            state.as_ref(),
        );
        assert!(!repeat.changed);
        assert_eq!(
            verified_approval_responder(repeat.state.as_ref(), "request"),
            Some(actor("bob"))
        );
    }
    #[test]
    fn cancelled_or_legacy_public_actor_records_never_create_approver_credential_authority() {
        let cancelled = settle_direct_approval_response(
            &actor("bob"),
            ApprovalSettlementOutcome::Cancelled,
            "cancelled",
            100,
            None,
        );
        assert!(verified_approval_responder(cancelled.state.as_ref(), "cancelled").is_none());
        let approved = settle_direct_approval_response(
            &actor("bob"),
            ApprovalSettlementOutcome::Allowed,
            "old",
            100,
            None,
        );
        let mut legacy = approved.state.unwrap();
        legacy.remove(VERIFIED_RESPONDERS_KEY);
        assert_eq!(
            get_approval_audit_state(Some(&legacy)).settlements[0]
                .actor
                .principal_id,
            "bob"
        );
        assert!(verified_approval_responder(Some(&legacy), "old").is_none());
    }
}
