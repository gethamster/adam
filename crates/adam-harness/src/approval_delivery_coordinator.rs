//! Advances approval state by one durable phase (`harness/approval-delivery-coordinator.ts`).
//!
//! | State | Input | Transition |
//! | --- | --- | --- |
//! | pending request | Approve or Cancel | create responder-bound candidate |
//! | pending candidate | coordinator pass or repeated answer | run current authorizer |
//! | pending candidate | allowed | settle its decision and stale competitors |
//! | pending candidate | rejected/error/expiry | append terminal history |
//! | pending candidate | authorization required | persist private challenge |
//! | authorization required | matching callback | re-run current authorizer |
//! | settled request | any later response | no state change |

use std::collections::HashSet;
use std::time::Duration;

use adam_channel::resolve_text::resolve_text_to_response;
use adam_context::build_callback_context;
use adam_context::keys::{AUTH_KEY, SESSION_KEY};
use adam_context::{ContextReaderExt, SharedContext, current_context};
use adam_definitions::approval::{
    ApprovalRequest, ApprovalResponse, ApprovalResponseContext, ApprovalResponseDecision,
    ApprovalResponseKind, ApprovalResponseSession,
};
use adam_definitions::context::SessionContext;
use adam_protocol::{
    InputRequest, InputResponse, ModelMessage, SessionAuthContext, StepStartedData, TurnStartedData,
};

#[cfg(test)]
use crate::approval_candidates::create_approval_candidate_with_note;
#[cfg(test)]
use crate::approval_candidates::settle_direct_approval_response;
use crate::approval_candidates::{
    ActiveApprovalCandidate, ApprovalCandidateStatus, ApprovalSettlementAuditRecord,
    ApprovalSettlementOutcome, CreateApprovalCandidateInput, begin_approval_response_delivery,
    create_approval_candidate_with_note_at, expire_approval_candidates, finish_approval_candidate,
    get_active_approval_candidate, get_approval_audit_state,
    mark_approval_candidate_authorization_required, same_responder, settle_allowed_candidate,
    settle_direct_approval_response_with_note_at,
};
use crate::authorization::{
    AuthorizationChallenge, authorization_attempt_key, clear_pending_authorization,
    get_authorization_result, get_pending_authorization,
};
#[cfg(test)]
use crate::dynamic_tools::build_response_authorization_tools;
use crate::error::{HarnessError, HarnessResult};
use crate::input_request_class::is_approval_request;
use crate::pending_input_batches::{
    DEFERRED_STEP_INPUT_KEY, get_pending_input_batches, get_pending_input_request_ids,
    pending_input_requester,
};
use crate::tool_auth::{
    build_approval_response_authorization, handle_approval_response_policy_error,
};
use crate::types::{
    HarnessSession, HarnessToolMap, InputTextPolicy, PrepareApprovalTurnFn,
    ResolveStepDynamicToolsFn, ResolveStepDynamicToolsInput, SessionStateMap, StepInput,
    state_entry,
};

use crate::usage_handoff::{
    SessionDeliveryCarrierSelection, SessionDeliveryDecision, SessionDeliveryDecisionOutcome,
    delivery_selector, record_bound_delivery_decision, record_delivery_decision,
};

const DELIVERY_APPROVAL_CARRIERS: &str = "eve.runtime.sessionDeliveryApprovalCarriers";

#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ApprovalDeliveryCarrier {
    selector: adam_protocol::SessionDeliveryCarrier,
    response: InputResponse,
    origin: Option<crate::pending_input_batches::PendingInputBatchEvent>,
}

fn approval_carriers(
    session: &HarnessSession,
) -> HarnessResult<std::collections::BTreeMap<String, ApprovalDeliveryCarrier>> {
    session
        .state_value(DELIVERY_APPROVAL_CARRIERS)
        .map(|value| {
            serde_json::from_value(value.clone()).map_err(|_| {
                HarnessError::type_error("Native approval delivery carrier is malformed.")
            })
        })
        .transpose()
        .map(Option::unwrap_or_default)
}

/// Where the answers came from that the session holds for a later step: answers to approvals
/// that are not decided yet, for example because of a sign-in, and answers that wait for the
/// rest of their batch. Malformed state is reported by the step that uses it.
pub fn held_answer_carriers(
    state: Option<&SessionStateMap>,
) -> Vec<adam_protocol::SessionDeliveryCarrier> {
    let open_requests = get_pending_input_request_ids(state);
    let open_candidates: HashSet<String> = get_approval_audit_state(state)
        .active_candidates
        .into_iter()
        .map(|candidate| candidate.candidate_id)
        .collect();
    let approvals = state_entry(state, DELIVERY_APPROVAL_CARRIERS)
        .and_then(|value| {
            serde_json::from_value::<std::collections::BTreeMap<String, ApprovalDeliveryCarrier>>(
                value.clone(),
            )
            .ok()
        })
        .unwrap_or_default();
    let deferred = state_entry(state, DEFERRED_STEP_INPUT_KEY)
        .and_then(|value| serde_json::from_value::<StepInput>(value.clone()).ok())
        .and_then(|input| input.session_delivery_carriers)
        .unwrap_or_default();
    approvals
        .into_iter()
        .filter(|(key, saved)| {
            open_candidates.contains(key) || open_requests.contains(&saved.response.request_id)
        })
        .map(|(_, saved)| saved.selector)
        .chain(deferred.plain_responses.into_iter().flatten())
        .chain(deferred.attributed_responses.into_iter().flatten())
        .chain(deferred.message)
        .collect()
}

fn retain_approval_carrier(
    session: HarnessSession,
    key: String,
    input: &StepInput,
    carrier: &SessionDeliveryCarrierSelection,
    response: &InputResponse,
    origin: Option<&crate::pending_input_batches::PendingInputBatchEvent>,
) -> HarnessResult<HarnessSession> {
    let Some(selector) = delivery_selector(input, carrier)? else {
        return Ok(session);
    };
    let mut carriers = approval_carriers(&session)?;
    // Native admission decides the winner; an equal later response never replaces its selector.
    carriers
        .entry(key)
        .or_insert_with(|| ApprovalDeliveryCarrier {
            selector,
            response: response.clone(),
            origin: origin.cloned(),
        });
    Ok(session.with_state_entry(
        DELIVERY_APPROVAL_CARRIERS,
        serde_json::to_value(carriers).map_err(|_| {
            HarnessError::type_error("Native approval delivery carrier cannot serialize.")
        })?,
    ))
}

pub(crate) fn record_candidate_carrier(
    input: Option<&StepInput>,
    session: &HarnessSession,
    candidate_id: &str,
    outcome: SessionDeliveryDecisionOutcome,
) -> HarnessResult<()> {
    if !crate::usage_handoff::has_delivery_decision_sink() {
        return Ok(());
    }
    let Some(saved) = approval_carriers(session)?.remove(candidate_id) else {
        return Ok(());
    };
    record_bound_delivery_decision(
        input.unwrap_or(&StepInput::default()),
        SessionDeliveryDecision {
            carrier: SessionDeliveryCarrierSelection::ApprovalCandidate {
                candidate_id: candidate_id.into(),
            },
            selector: Some(saved.selector),
            request_id: saved.response.request_id.clone(),
            response: Some(saved.response),
            origin: saved.origin,
            outcome,
        },
    )
}

fn retain_settled_candidate_carrier(
    session: HarnessSession,
    candidate_id: &str,
    request_id: &str,
) -> HarnessResult<HarnessSession> {
    let mut carriers = approval_carriers(&session)?;
    let Some(saved) = carriers.get(candidate_id).cloned() else {
        return Ok(session);
    };
    carriers
        .entry(format!("settled:{request_id}"))
        .or_insert(saved);
    Ok(session.with_state_entry(
        DELIVERY_APPROVAL_CARRIERS,
        serde_json::to_value(carriers).map_err(|_| {
            HarnessError::type_error("Native approval delivery carrier cannot serialize.")
        })?,
    ))
}

const UNAUTHENTICATED_APPROVAL_FEEDBACK: &str =
    "Authentication is required to respond to this approval.";
const INVALID_APPROVAL_FEEDBACK: &str = "Respond to this approval with Approve or Cancel.";
const REQUESTER_ONLY_APPROVAL_FEEDBACK: &str =
    "Only the person who requested this action can respond to this approval.";
const TEMPORARILY_UNAVAILABLE_FEEDBACK: &str =
    "Approval authorization is temporarily unavailable. Please try again.";
const APPROVAL_AUTHORIZER_TIMEOUT_MS: u64 = 10_000;
const APPROVAL_CANDIDATE_TTL_MS: u64 = 10 * 60_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApprovalDeliveryKind {
    Continue,
    ContinueCoordination,
    AuthorizationRequired,
    Park,
}

#[derive(Clone, Debug)]
pub struct ApprovalDeliveryResult {
    pub unavailable_requests: Vec<String>,
    pub challenges: Vec<AuthorizationChallenge>,
    pub feedback: Vec<String>,
    pub kind: ApprovalDeliveryKind,
    pub session: HarnessSession,
    pub step_input: Option<StepInput>,
}

fn all_responses(step_input: Option<&StepInput>) -> Vec<InputResponse> {
    let mut responses: Vec<InputResponse> = step_input
        .and_then(|input| input.attributed_input_responses.as_ref())
        .map(|entries| entries.iter().map(|entry| entry.response.clone()).collect())
        .unwrap_or_default();
    responses.extend(
        step_input
            .and_then(|input| input.input_responses.clone())
            .unwrap_or_default(),
    );
    responses
}

/// Whether this invocation should prepare tools for persisted policy work.
pub fn should_prepare_approval_policy_tools(
    now: u64,
    session: &HarnessSession,
    _step_input: Option<&StepInput>,
) -> bool {
    get_approval_audit_state(session.state.as_ref())
        .active_candidates
        .iter()
        .any(|candidate| {
            candidate.expires_at > now
                && (candidate.status == ApprovalCandidateStatus::Pending
                    || candidate
                        .authorization_challenges
                        .as_ref()
                        .is_some_and(|challenges| {
                            challenges.iter().any(|challenge| {
                                get_authorization_result(Some(&challenge.name)).is_some()
                            })
                        }))
        })
}

/// Whether this invocation can replay a previously approved tool call.
pub fn should_prepare_approval_replay_tools(
    input_text_policy: InputTextPolicy,
    now: u64,
    session: &HarnessSession,
    step_input: Option<&StepInput>,
) -> bool {
    if should_prepare_approval_policy_tools(now, session, step_input) {
        return true;
    }
    let batches = get_pending_input_batches(session.state.as_ref());
    let responses = approval_replay_responses(input_text_policy, session, step_input);
    let approved: HashSet<&str> = responses
        .iter()
        .filter(|r| r.option_id.as_deref() == Some("approve"))
        .map(|r| r.request_id.as_str())
        .collect();
    batches.iter().any(|batch| {
        batch.requests.iter().any(|request| {
            is_approval_request(request)
                && !batch.requires_response_auth(&request.request_id)
                && approved.contains(request.request_id.as_str())
        })
    })
}

fn approval_replay_responses(
    input_text_policy: InputTextPolicy,
    session: &HarnessSession,
    step_input: Option<&StepInput>,
) -> Vec<InputResponse> {
    let batches = get_pending_input_batches(session.state.as_ref());
    let mut responses = all_responses(step_input);
    if input_text_policy.allows_responses(step_input)
        && batches.len() == 1
        && let Some(message) = step_input.and_then(StepInput::answer_text)
        && !responses.iter().any(|response| {
            batches[0]
                .requests
                .iter()
                .any(|r| r.request_id == response.request_id)
        })
    {
        // Preparation can fail closed here; the actual native selection reports malformed
        // ownership before any response or executor is admitted.
        if let Ok(Some(request)) = crate::prompt_selection::next_request(session)
            && !batches[0].requires_response_auth(&request.request_id)
            && let Some(response) = resolve_text_to_response(message, &request)
        {
            responses.push(response);
        }
    }
    responses
}

pub(crate) fn current_responder() -> Option<SessionAuthContext> {
    let ctx = current_context()?;
    let guard = ctx.lock();
    guard.get(&AUTH_KEY).cloned().flatten().or_else(|| {
        guard
            .get(&SESSION_KEY)
            .and_then(|session| session.auth.current.clone())
    })
}

/// The person who gave the plain answer at `index`. `ambient`, the person this step runs for,
/// stands in only for an answer without a recorded delivery. An answer that names its delivery
/// but lost that delivery's sign-in may come from somebody else, so it belongs to nobody.
pub(crate) fn plain_responder(
    carriers: Option<&adam_protocol::SessionDeliveryCarriers>,
    index: usize,
    ambient: Option<SessionAuthContext>,
) -> Option<SessionAuthContext> {
    let delivered = carriers
        .and_then(|carriers| carriers.plain_responses.get(index))
        .is_some_and(Option::is_some);
    ambient.filter(|_| !delivered)
}

fn callback_responder() -> Option<SessionAuthContext> {
    build_callback_context()
        .ok()
        .and_then(|ctx| ctx.session().auth.current.clone())
}

fn to_candidate_decision(option_id: Option<&str>) -> Option<ApprovalResponseKind> {
    match option_id {
        Some("approve") => Some(ApprovalResponseKind::Approve),
        // ACP uses Deny for the cancellation decision in native approval prompts.
        Some("cancel" | "deny") => Some(ApprovalResponseKind::Cancel),
        _ => None,
    }
}

/// The narrow public identity produced by the native `none()` authenticator.
pub(crate) fn anonymous_responder() -> SessionAuthContext {
    SessionAuthContext {
        attributes: Default::default(),
        authenticator: "none".into(),
        issuer: None,
        principal_id: "anonymous".into(),
        principal_type: "anonymous".into(),
        subject: None,
    }
}

pub async fn coordinate_approval_delivery(
    now: u64,
    session: &HarnessSession,
    step_input: Option<&StepInput>,
    tools: &HarnessToolMap,
) -> HarnessResult<ApprovalDeliveryResult> {
    coordinate_approval_delivery_with_preparation(now, session, step_input, tools, None).await
}

/// The current resolver restores resources without advancing public turn coordinates.
pub(crate) struct ApprovalPolicyPreparation {
    pub context: SharedContext,
    pub authored_tools: HarnessToolMap,
    pub agent_approval: Option<adam_definitions::approval::ApprovalPolicy>,
    pub prepare_turn: Option<PrepareApprovalTurnFn>,
    pub resolve: Option<ResolveStepDynamicToolsFn>,
    pub event: StepStartedData,
    pub messages: Vec<ModelMessage>,
}

impl ApprovalPolicyPreparation {
    pub(crate) async fn tools_for_answered_batch(
        &self,
        input_text_policy: InputTextPolicy,
        session: &HarnessSession,
        step_input: Option<&StepInput>,
    ) -> HarnessResult<Option<HarnessToolMap>> {
        let response_ids: HashSet<String> =
            approval_replay_responses(input_text_policy, session, step_input)
                .into_iter()
                .map(|response| response.request_id)
                .collect();
        let batches = get_pending_input_batches(session.state.as_ref());
        let request = batches
            .iter()
            .find(|batch| {
                batch.requests.iter().any(is_approval_request)
                    && batch.requests.iter().all(|request| {
                        !is_approval_request(request) || response_ids.contains(&request.request_id)
                    })
            })
            .and_then(|batch| {
                batch
                    .requests
                    .iter()
                    .find(|request| is_approval_request(request))
            });
        match request {
            Some(request) => self.tools_for(&request.request_id, session).await.map(Some),
            None => Ok(None),
        }
    }

    async fn tools_for(
        &self,
        request_id: &str,
        session: &HarnessSession,
    ) -> HarnessResult<HarnessToolMap> {
        let selected =
            crate::approval_tool_bindings::enter_pending(&self.context, session, request_id);
        let origin = get_pending_input_batches(session.state.as_ref())
            .into_iter()
            .find(|batch| batch.request_ids().any(|id| id == request_id))
            .and_then(|batch| batch.event);
        if let (Some(origin), Some(prepare)) = (&origin, &self.prepare_turn) {
            prepare(
                self.context.clone(),
                TurnStartedData {
                    sequence: origin.sequence,
                    turn_id: origin.turn_id.clone(),
                    trace: None,
                },
            )
            .await?;
        }
        let event = match origin {
            Some(origin) => StepStartedData {
                sequence: origin.sequence,
                step_index: origin.step_index,
                turn_id: origin.turn_id,
                ..self.event.clone()
            },
            None => self.event.clone(),
        };
        if let Some(resolve) = &self.resolve {
            resolve(ResolveStepDynamicToolsInput {
                ctx: self.context.clone(),
                event,
                messages: self.messages.clone(),
            })
            .await?;
        }
        let mut authored_tools = self.authored_tools.clone();
        if let Some(selected) = &selected {
            // This request selected a dynamic definition before the current static table.
            // Only its exact retained policy reconstruction uses that earlier selection.
            authored_tools.remove(selected.selected_name());
        }
        crate::dynamic_tools::build_response_authorization_tools_with_agent(
            &authored_tools,
            Some(&*self.context.lock()),
            self.agent_approval.as_ref(),
        )
    }
}

pub(crate) fn expired_approval_authorizations(
    now: u64,
    session: &HarnessSession,
) -> Vec<AuthorizationChallenge> {
    get_approval_audit_state(session.state.as_ref())
        .active_candidates
        .into_iter()
        .filter(|candidate| candidate.expires_at <= now)
        .flat_map(|candidate| candidate.authorization_challenges.unwrap_or_default())
        .collect()
}

fn native_answer_receipt(
    input: Option<&StepInput>,
    session_id: &str,
    responder: Option<&SessionAuthContext>,
    source: Option<&str>,
    response: &InputResponse,
) -> Option<String> {
    let mut matched: Option<&str> = None;
    for evidence in &input?.native_approval_receipts {
        if evidence.matches(session_id, responder, source, response) {
            if matched.is_some_and(|prior| prior != evidence.receipt_id()) {
                return None;
            }
            matched = Some(evidence.receipt_id());
        }
    }
    matched.map(str::to_owned)
}

// Pure native intake shared by ordinary response-policy admission and task-wait admission.
// Receipt validation happens while the runtime-only sidecar is live; this never authorizes.
#[allow(clippy::too_many_arguments)]
fn create_candidate_from_native_answer(
    now: u64,
    session: &HarnessSession,
    request: &InputRequest,
    response: &InputResponse,
    responder: Option<SessionAuthContext>,
    source: Option<&str>,
    input: Option<&StepInput>,
    decision: ApprovalResponseKind,
    response_order: Option<u64>,
) -> HarnessResult<crate::approval_candidates::ApprovalStateTransition> {
    let receipt_id = native_answer_receipt(
        input,
        &session.session_id,
        responder.as_ref(),
        source,
        response,
    );
    let responder = responder.unwrap_or_else(anonymous_responder);
    create_approval_candidate_with_note_at(
        CreateApprovalCandidateInput {
            candidate_id_prefix: approval_candidate_id_prefix(&request.request_id, &responder),
            created_at: now,
            expires_at: now + APPROVAL_CANDIDATE_TTL_MS,
            request_id: request.request_id.clone(),
            responder,
            state: session.state.as_ref(),
        },
        decision,
        response.text.clone(),
        response_order,
        receipt_id,
    )
}

/// Admit only. Native task ownership is checked by the caller; no resolver, response policy,
/// authorization callback, settlement, receipt credit or tool execution runs in this function.
pub(crate) fn admit_task_answer(
    now: u64,
    session: &HarnessSession,
    request: &InputRequest,
    answer: &adam_protocol::AttributedInputResponse,
    requires_authorization: bool,
    input: &StepInput,
    response_order: Option<u64>,
) -> HarnessResult<(HarnessSession, Option<String>)> {
    if !is_approval_request(request) {
        return Ok((session.clone(), None));
    }
    let carrier = SessionDeliveryCarrierSelection::AttributedResponse { index: 0 };
    let origin = get_pending_input_batches(session.state.as_ref())
        .into_iter()
        .find(|batch| batch.request_ids().any(|id| id == request.request_id))
        .and_then(|batch| batch.event);
    let refuse = |reason: &str| {
        record_delivery_decision(
            input,
            carrier.clone(),
            &request.request_id,
            Some(&answer.response),
            origin.as_ref(),
            SessionDeliveryDecisionOutcome::Refused {
                reason: reason.into(),
            },
        )
    };
    let Some(decision) = to_candidate_decision(answer.response.option_id.as_deref()) else {
        refuse(INVALID_APPROVAL_FEEDBACK)?;
        return Ok((session.clone(), None));
    };
    let responder = answer.auth.clone();
    if requires_authorization
        && responder
            .as_ref()
            .is_none_or(|auth| auth.principal_type == "anonymous")
    {
        refuse(UNAUTHENTICATED_APPROVAL_FEEDBACK)?;
        return Ok((session.clone(), None));
    }
    if !requires_authorization {
        let requester = pending_input_requester(session.state.as_ref(), &request.request_id);
        if requester.is_some() && responder.is_none() {
            refuse(UNAUTHENTICATED_APPROVAL_FEEDBACK)?;
            return Ok((session.clone(), None));
        }
        if let (Some(requester), Some(responder)) = (&requester, &responder)
            && !same_responder(requester, responder)
        {
            refuse(REQUESTER_ONLY_APPROVAL_FEEDBACK)?;
            return Ok((session.clone(), None));
        }
    }
    let actor = responder.clone().unwrap_or_else(anonymous_responder);
    let created = create_candidate_from_native_answer(
        now,
        session,
        request,
        &answer.response,
        responder,
        answer.source_delivery_id.as_deref(),
        Some(input),
        decision,
        response_order,
    )?;
    let next = session.with_state(created.state);
    let candidate = get_approval_audit_state(next.state.as_ref())
        .active_candidates
        .into_iter()
        .find(|candidate| {
            candidate.request_id == request.request_id
                && candidate.decision == decision
                && same_responder(&candidate.responder, &actor)
        })
        .map(|candidate| candidate.candidate_id);
    let next = if created.changed {
        let next = match &candidate {
            Some(id) => retain_approval_carrier(
                next,
                id.clone(),
                input,
                &carrier,
                &answer.response,
                origin.as_ref(),
            )?,
            None => next,
        };
        record_delivery_decision(
            input,
            carrier,
            &request.request_id,
            Some(&answer.response),
            origin.as_ref(),
            SessionDeliveryDecisionOutcome::ApprovalAdmitted {
                candidate_id: candidate.clone(),
            },
        )?;
        next
    } else {
        next
    };
    Ok((next, candidate))
}

pub(crate) async fn coordinate_approval_delivery_with_preparation(
    now: u64,
    session: &HarnessSession,
    step_input: Option<&StepInput>,
    tools: &HarnessToolMap,
    preparation: Option<&ApprovalPolicyPreparation>,
) -> HarnessResult<ApprovalDeliveryResult> {
    let expired_attempt_ids: Vec<String> = expired_approval_authorizations(now, session)
        .iter()
        .map(authorization_attempt_key)
        .collect();
    let expired_candidate_ids: HashSet<String> = get_approval_audit_state(session.state.as_ref())
        .active_candidates
        .into_iter()
        .filter(|candidate| candidate.expires_at <= now)
        .map(|candidate| candidate.candidate_id)
        .collect();
    let expired_state = expire_approval_candidates(now, session.state.as_ref());
    let mut session = session.with_state(clear_pending_authorization(
        expired_state.as_ref(),
        Some(&expired_attempt_ids),
    ));
    for candidate in get_approval_audit_state(session.state.as_ref())
        .candidate_history
        .iter()
        .filter(|candidate| {
            candidate.status == ApprovalCandidateStatus::TimedOut
                && expired_candidate_ids.contains(&candidate.candidate_id)
        })
    {
        record_candidate_carrier(
            step_input,
            &session,
            &candidate.candidate_id,
            SessionDeliveryDecisionOutcome::Refused {
                reason: candidate
                    .reason
                    .clone()
                    .unwrap_or_else(|| "Approval response expired.".into()),
            },
        )?;
    }
    let audit = get_approval_audit_state(session.state.as_ref());
    let settled_request_ids: HashSet<&str> = audit
        .settlements
        .iter()
        .map(|settlement| settlement.request_id.as_str())
        .collect();
    let batches = get_pending_input_batches(session.state.as_ref());
    let pending_request_ids: HashSet<String> = batches
        .iter()
        .flat_map(|batch| batch.requests.iter().map(|r| r.request_id.clone()))
        .collect();
    let pending_settlements: Vec<ApprovalSettlementAuditRecord> = audit
        .settlements
        .iter()
        .filter(|settlement| pending_request_ids.contains(&settlement.request_id))
        .cloned()
        .collect();
    // An individually settled answer remains useful until its entire batch resolves.
    // Only discard repeats after the request has left pending input completely.
    let deduplicable_settled_request_ids: HashSet<String> = audit
        .settlements
        .iter()
        .filter(|settlement| !pending_request_ids.contains(&settlement.request_id))
        .map(|s| s.request_id.clone())
        .collect();
    let discarded_duplicate =
        has_response_for_request(step_input, &deduplicable_settled_request_ids);
    if discarded_duplicate && let Some(input) = step_input {
        for (index, response) in input.input_responses.iter().flatten().enumerate() {
            if deduplicable_settled_request_ids.contains(&response.request_id) {
                record_delivery_decision(
                    input,
                    SessionDeliveryCarrierSelection::PlainResponse { index },
                    &response.request_id,
                    Some(response),
                    None,
                    SessionDeliveryDecisionOutcome::Ignored {
                        reason: "The approval is already settled.".into(),
                    },
                )?;
            }
        }
        for (index, entry) in input
            .attributed_input_responses
            .iter()
            .flatten()
            .enumerate()
        {
            if deduplicable_settled_request_ids.contains(&entry.response.request_id) {
                record_delivery_decision(
                    input,
                    SessionDeliveryCarrierSelection::AttributedResponse { index },
                    &entry.response.request_id,
                    Some(&entry.response),
                    None,
                    SessionDeliveryDecisionOutcome::Ignored {
                        reason: "The approval is already settled.".into(),
                    },
                )?;
            }
        }
    }
    let deduplicated_input = if discarded_duplicate {
        remove_consumed_responses(step_input, &deduplicable_settled_request_ids)
    } else {
        step_input.cloned()
    };
    if discarded_duplicate
        && audit.active_candidates.is_empty()
        && pending_settlements.is_empty()
        && !has_meaningful_input(deduplicated_input.as_ref())
    {
        return Ok(delivery_result(
            session,
            deduplicated_input,
            ApprovalDeliveryKind::Park,
            vec![],
            vec![],
        ));
    }
    if batches.is_empty() {
        return Ok(delivery_result(
            session,
            deduplicated_input,
            ApprovalDeliveryKind::Continue,
            vec![],
            vec![],
        ));
    }

    let step_input = deduplicated_input;
    let authorization_required_request_ids: HashSet<String> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .response_auth_required_request_ids
                .clone()
                .unwrap_or_default()
        })
        .collect();
    let requests: Vec<InputRequest> = batches
        .iter()
        .flat_map(|batch| batch.requests.clone())
        .collect();
    let mut challenges: Vec<AuthorizationChallenge> = Vec::new();
    let mut feedback: Vec<String> = Vec::new();
    let mut consumed: HashSet<String> = HashSet::new();
    let mut did_commit = false;
    let mut unavailable_requests = Vec::new();
    let candidates_at_start: Vec<ActiveApprovalCandidate> =
        get_approval_audit_state(session.state.as_ref()).active_candidates;

    let delivered: Vec<(
        Option<SessionAuthContext>,
        bool,
        InputResponse,
        Option<String>,
        SessionDeliveryCarrierSelection,
    )> = step_input
        .as_ref()
        .and_then(|input| input.attributed_input_responses.clone())
        .unwrap_or_default()
        .into_iter()
        .enumerate()
        .map(|(index, entry)| {
            (
                entry.auth,
                true,
                entry.response,
                entry.source_delivery_id,
                SessionDeliveryCarrierSelection::AttributedResponse { index },
            )
        })
        .chain(
            step_input
                .as_ref()
                .and_then(|input| input.input_responses.clone())
                .unwrap_or_default()
                .into_iter()
                .enumerate()
                .map(|(index, response)| {
                    (
                        None,
                        false,
                        response,
                        None,
                        SessionDeliveryCarrierSelection::PlainResponse { index },
                    )
                }),
        )
        .collect();
    let mut response_orders = std::collections::HashMap::new();
    for (_, _, response, source, _) in &delivered {
        if requests.iter().any(|request| {
            request.request_id == response.request_id && is_approval_request(request)
        }) && !settled_request_ids.contains(response.request_id.as_str())
            && !response_orders.contains_key(source)
        {
            let (order, state) = begin_approval_response_delivery(session.state.as_ref())?;
            session = session.with_state(Some(state));
            response_orders.insert(source.clone(), order);
        }
    }
    for (attributed_responder, attributed, response, source, carrier) in delivered {
        let response_order = response_orders.get(&source).copied();
        let Some(request) = requests
            .iter()
            .find(|r| r.request_id == response.request_id)
        else {
            continue;
        };
        let origin = batches
            .iter()
            .find(|batch| batch.request_ids().any(|id| id == request.request_id))
            .and_then(|batch| batch.event.as_ref());
        let gate_input = step_input
            .as_ref()
            .expect("delivered responses have an input");
        let plain = |ambient| match &carrier {
            SessionDeliveryCarrierSelection::PlainResponse { index } => plain_responder(
                gate_input.session_delivery_carriers.as_deref(),
                *index,
                ambient,
            ),
            _ => None,
        };
        let record = |outcome| {
            record_delivery_decision(
                gate_input,
                carrier.clone(),
                &response.request_id,
                Some(&response),
                origin,
                outcome,
            )
        };
        if !is_approval_request(request) {
            if request.kind == adam_protocol::InputRequestKind::SessionLimit {
                if !attributed
                    && gate_input
                        .attributed_input_responses
                        .iter()
                        .flatten()
                        .any(|entry| entry.response.request_id == response.request_id)
                {
                    continue;
                }
                let responder = if attributed {
                    attributed_responder.clone()
                } else {
                    plain(current_responder())
                };
                if !session_limit_answer_matches_requester(
                    &session,
                    &request.request_id,
                    responder.as_ref(),
                ) {
                    record(SessionDeliveryDecisionOutcome::Refused {
                        reason: REQUESTER_ONLY_APPROVAL_FEEDBACK.into(),
                    })?;
                }
            }
            continue;
        }
        // Only a recorded settlement reaches pending-input resolution. Consume known approval
        // answers even when invalid or unauthenticated; another caller cannot replace one.
        consumed.insert(response.request_id.clone());
        if settled_request_ids.contains(response.request_id.as_str()) {
            record(SessionDeliveryDecisionOutcome::Ignored {
                reason: "The approval is already settled.".into(),
            })?;
            continue;
        }
        let Some(decision) = to_candidate_decision(response.option_id.as_deref()) else {
            feedback.push(INVALID_APPROVAL_FEEDBACK.into());
            record(SessionDeliveryDecisionOutcome::Refused {
                reason: INVALID_APPROVAL_FEEDBACK.into(),
            })?;
            continue;
        };
        let requires_authorization =
            authorization_required_request_ids.contains(&response.request_id);
        if !requires_authorization {
            let responder = if attributed {
                attributed_responder.clone()
            } else {
                plain(current_responder())
            };
            let requester = pending_input_requester(session.state.as_ref(), &response.request_id);
            if requester.is_some() && responder.is_none() {
                feedback.push(UNAUTHENTICATED_APPROVAL_FEEDBACK.into());
                record(SessionDeliveryDecisionOutcome::Refused {
                    reason: UNAUTHENTICATED_APPROVAL_FEEDBACK.into(),
                })?;
                continue;
            }
            if let (Some(requester), Some(responder)) = (&requester, &responder)
                && !same_responder(requester, responder)
            {
                feedback.push(REQUESTER_ONLY_APPROVAL_FEEDBACK.into());
                record(SessionDeliveryDecisionOutcome::Refused {
                    reason: REQUESTER_ONLY_APPROVAL_FEEDBACK.into(),
                })?;
                continue;
            }
            // Without an attributable original requester, direct answers need no identity
            // match. A null responder receives the standard anonymous audit identity.
            let receipt_id = native_answer_receipt(
                step_input.as_ref(),
                &session.session_id,
                responder.as_ref(),
                source.as_deref(),
                &response,
            );
            let responder = responder.unwrap_or_else(anonymous_responder);
            let outcome = match decision {
                ApprovalResponseKind::Approve => ApprovalSettlementOutcome::Allowed,
                ApprovalResponseKind::Cancel => ApprovalSettlementOutcome::Cancelled,
            };
            let selected_candidate = crate::task_prompt_publication::candidate_for(
                &session,
                &adam_protocol::AttributedInputResponse {
                    auth: attributed_responder.clone(),
                    source_delivery_id: source.clone(),
                    response: response.clone(),
                },
            )?;
            let settled = match &selected_candidate {
                Some(id) => settle_allowed_candidate(id, now, session.state.as_ref())?,
                None => settle_direct_approval_response_with_note_at(
                    &responder,
                    outcome,
                    &response.request_id,
                    now,
                    session.state.as_ref(),
                    response.text.clone(),
                    response_order,
                    receipt_id,
                ),
            };
            let changed = settled.changed;
            session = session.with_state(settled.state);
            if changed {
                if let Some(id) = &selected_candidate {
                    record_candidate_carrier(
                        step_input.as_ref(),
                        &session,
                        id,
                        SessionDeliveryDecisionOutcome::ApprovalSettled {
                            outcome,
                            candidate_id: Some(id.clone()),
                        },
                    )?;
                    session = retain_settled_candidate_carrier(session, id, &response.request_id)?;
                    let original = approval_carriers(&session)?
                        .get(id)
                        .map(|saved| saved.selector.clone());
                    if delivery_selector(gate_input, &carrier)?
                        .is_some_and(|selector| Some(selector) != original)
                    {
                        record(SessionDeliveryDecisionOutcome::Ignored {
                            reason:
                                "The admitted candidate's original carrier decided this approval."
                                    .into(),
                        })?;
                    }
                } else {
                    session = retain_approval_carrier(
                        session,
                        format!("settled:{}", response.request_id),
                        gate_input,
                        &carrier,
                        &response,
                        origin,
                    )?;
                    record(SessionDeliveryDecisionOutcome::ApprovalSettled {
                        outcome,
                        candidate_id: None,
                    })?;
                }
            } else {
                record(SessionDeliveryDecisionOutcome::Ignored {
                    reason: "Another answer already decided this approval.".into(),
                })?;
            }
            continue;
        }
        let responder = if attributed {
            attributed_responder.clone()
        } else {
            plain(callback_responder())
        };
        let Some(responder) = responder.filter(|auth| auth.principal_type != "anonymous") else {
            feedback.push(UNAUTHENTICATED_APPROVAL_FEEDBACK.into());
            record(SessionDeliveryDecisionOutcome::Refused {
                reason: UNAUTHENTICATED_APPROVAL_FEEDBACK.into(),
            })?;
            continue;
        };
        let created = create_candidate_from_native_answer(
            now,
            &session,
            request,
            &response,
            Some(responder.clone()),
            source.as_deref(),
            step_input.as_ref(),
            decision,
            response_order,
        )?;
        let changed = created.changed;
        session = session.with_state(created.state);
        if changed {
            let candidate = get_approval_audit_state(session.state.as_ref())
                .active_candidates
                .into_iter()
                .find(|candidate| {
                    candidate.request_id == response.request_id
                        && candidate.decision == decision
                        && same_responder(&candidate.responder, &responder)
                });
            let candidate_id = candidate.map(|candidate| candidate.candidate_id);
            if let Some(id) = &candidate_id {
                session = retain_approval_carrier(
                    session,
                    id.clone(),
                    gate_input,
                    &carrier,
                    &response,
                    origin,
                )?;
            }
            record(SessionDeliveryDecisionOutcome::ApprovalAdmitted { candidate_id })?;
        } else {
            record(SessionDeliveryDecisionOutcome::Ignored {
                reason: "This approval answer was already admitted.".into(),
            })?;
        }
        did_commit |= changed;
    }

    let remaining_step_input = project_nonapproval_responses(
        &session,
        remove_consumed_responses(step_input.as_ref(), &consumed),
        &requests,
    );
    if crate::usage_handoff::has_delivery_decision_sink()
        && let Some(input) = step_input.as_ref()
    {
        let selected = remaining_step_input
            .as_ref()
            .and_then(|input| input.session_delivery_carriers.as_ref());
        let observe = |carrier: SessionDeliveryCarrierSelection,
                       response: &InputResponse,
                       responder: Option<SessionAuthContext>|
         -> HarnessResult<()> {
            let Some(request) = requests.iter().find(|request| {
                request.request_id == response.request_id && !is_approval_request(request)
            }) else {
                return Ok(());
            };
            if request.kind == adam_protocol::InputRequestKind::SessionLimit
                && !session_limit_answer_matches_requester(
                    &session,
                    &request.request_id,
                    responder.as_ref(),
                )
            {
                return Ok(());
            }
            if let Some(selector) = delivery_selector(input, &carrier)?
                && selected.is_none_or(|map| !map.plain_responses.contains(&Some(selector)))
            {
                record_delivery_decision(
                    input,
                    carrier,
                    &response.request_id,
                    Some(response),
                    batches
                        .iter()
                        .find(|batch| batch.request_ids().any(|id| id == response.request_id))
                        .and_then(|batch| batch.event.as_ref()),
                    SessionDeliveryDecisionOutcome::Ignored {
                        reason: "This answer was superseded by the selected response carrier."
                            .into(),
                    },
                )?;
            }
            Ok(())
        };
        for (index, response) in input.input_responses.iter().flatten().enumerate() {
            observe(
                SessionDeliveryCarrierSelection::PlainResponse { index },
                response,
                plain_responder(
                    input.session_delivery_carriers.as_deref(),
                    index,
                    current_responder(),
                ),
            )?;
        }
        for (index, entry) in input
            .attributed_input_responses
            .iter()
            .flatten()
            .enumerate()
        {
            observe(
                SessionDeliveryCarrierSelection::AttributedResponse { index },
                &entry.response,
                entry.auth.clone(),
            )?;
        }
    }
    // New candidates commit before any authorizer runs. Repeated answers and direct
    // settlements need no new pass, so they must not skip already-persisted candidates.
    if did_commit {
        return Ok(delivery_result(
            session,
            remaining_step_input,
            ApprovalDeliveryKind::ContinueCoordination,
            vec![],
            feedback,
        ));
    }

    // Candidates are persisted in an earlier pass. Run pending candidates and resume only
    // authorization-required candidates whose callback arrived.
    let parked_challenge_names: HashSet<String> = get_pending_authorization(session.state.as_ref())
        .map(|pending| pending.challenges.into_iter().map(|c| c.name).collect())
        .unwrap_or_default();
    for candidate in candidates_at_start {
        if candidate.status == ApprovalCandidateStatus::AuthorizationRequired {
            let candidate_challenges = candidate
                .authorization_challenges
                .clone()
                .unwrap_or_default();
            let has_callback = candidate_challenges
                .iter()
                .any(|challenge| get_authorization_result(Some(&challenge.name)).is_some());
            if !has_callback {
                challenges.extend(
                    candidate_challenges
                        .into_iter()
                        .filter(|challenge| !parked_challenge_names.contains(&challenge.name)),
                );
                continue;
            }
        }
        let Some(request) = requests
            .iter()
            .find(|r| r.request_id == candidate.request_id)
        else {
            continue;
        };
        if get_active_approval_candidate(session.state.as_ref(), &candidate.candidate_id).is_none()
        {
            continue;
        }
        let prepared_tools = match preparation {
            Some(preparation) => match preparation.tools_for(&request.request_id, &session).await {
                Ok(tools) => Some(tools),
                Err(error) => {
                    if let Some(control) = approval_control_error(&error) {
                        return Err(control);
                    }
                    // Invalid retained definitions remain contract failures, including Inline shape checks.
                    if error
                        .chain()
                        .any(|cause| matches!(cause, HarnessError::Type(_)))
                    {
                        return Err(error);
                    }
                    session = fail_candidate(
                        &candidate.candidate_id,
                        now,
                        Some(TEMPORARILY_UNAVAILABLE_FEEDBACK.into()),
                        session,
                    )
                    .session;
                    record_candidate_carrier(
                        step_input.as_ref(),
                        &session,
                        &candidate.candidate_id,
                        SessionDeliveryDecisionOutcome::Refused {
                            reason: TEMPORARILY_UNAVAILABLE_FEEDBACK.into(),
                        },
                    )?;
                    did_commit = true;
                    continue;
                }
            },
            None => None,
        };
        let processed = authorize_candidate(
            &candidate.candidate_id,
            now,
            request,
            &candidate.responder,
            &session,
            prepared_tools.as_ref().unwrap_or(tools),
        )
        .await?;
        if processed.unavailable {
            unavailable_requests.push(request.request_id.clone());
        }
        session = processed.session;
        if processed.did_commit {
            let audit = get_approval_audit_state(session.state.as_ref());
            if let Some(settlement) = audit.settlements.iter().find(|settlement| {
                settlement.candidate_id.as_deref() == Some(candidate.candidate_id.as_str())
            }) {
                record_candidate_carrier(
                    step_input.as_ref(),
                    &session,
                    &candidate.candidate_id,
                    SessionDeliveryDecisionOutcome::ApprovalSettled {
                        outcome: settlement.outcome,
                        candidate_id: Some(candidate.candidate_id.clone()),
                    },
                )?;
                session = retain_settled_candidate_carrier(
                    session,
                    &candidate.candidate_id,
                    &candidate.request_id,
                )?;
            } else if let Some(terminal) = audit.candidate_history.iter().find(|terminal| {
                terminal.candidate_id == candidate.candidate_id
                    && matches!(
                        terminal.status,
                        ApprovalCandidateStatus::Rejected
                            | ApprovalCandidateStatus::Failed
                            | ApprovalCandidateStatus::TimedOut
                    )
            }) {
                record_candidate_carrier(
                    step_input.as_ref(),
                    &session,
                    &candidate.candidate_id,
                    SessionDeliveryDecisionOutcome::Refused {
                        reason: terminal
                            .reason
                            .clone()
                            .unwrap_or_else(|| TEMPORARILY_UNAVAILABLE_FEEDBACK.into()),
                    },
                )?;
            }
        }
        did_commit |= processed.did_commit;
        challenges.extend(processed.challenges);
    }

    let pending_settlements: Vec<ApprovalSettlementAuditRecord> =
        get_approval_audit_state(session.state.as_ref())
            .settlements
            .into_iter()
            .filter(|settlement| pending_request_ids.contains(&settlement.request_id))
            .collect();
    for settlement in &pending_settlements {
        if let Some(request) = requests
            .iter()
            .find(|r| r.request_id == settlement.request_id)
        {
            crate::native_call_publication::declined(request, settlement).await?;
        }
    }
    let resumed_step_input =
        append_settled_responses(remaining_step_input, &pending_settlements, &session)?;
    if !unavailable_requests.is_empty() {
        let mut result = delivery_result(
            session,
            remove_consumed_responses(
                resumed_step_input.as_ref(),
                &unavailable_requests.iter().cloned().collect(),
            ),
            ApprovalDeliveryKind::ContinueCoordination,
            challenges,
            feedback,
        );
        result.unavailable_requests = unavailable_requests;
        return Ok(result);
    }
    if !pending_settlements.is_empty() {
        return Ok(delivery_result(
            session,
            resumed_step_input,
            ApprovalDeliveryKind::Continue,
            vec![],
            feedback,
        ));
    }
    if did_commit {
        return Ok(delivery_result(
            session,
            resumed_step_input,
            ApprovalDeliveryKind::ContinueCoordination,
            vec![],
            feedback,
        ));
    }
    let kind = if challenges.is_empty() {
        ApprovalDeliveryKind::Continue
    } else {
        ApprovalDeliveryKind::AuthorizationRequired
    };
    Ok(delivery_result(
        session,
        resumed_step_input,
        kind,
        challenges,
        feedback,
    ))
}

struct AuthorizedCandidate {
    unavailable: bool,
    challenges: Vec<AuthorizationChallenge>,
    did_commit: bool,
    session: HarnessSession,
}

async fn authorize_candidate(
    candidate_id: &str,
    now: u64,
    request: &InputRequest,
    responder: &SessionAuthContext,
    session: &HarnessSession,
    tools: &HarnessToolMap,
) -> HarnessResult<AuthorizedCandidate> {
    // Expiry is checked again immediately before callback/policy execution.
    let session = session.with_state(expire_approval_candidates(now, session.state.as_ref()));
    let Some(active_candidate) =
        get_active_approval_candidate(session.state.as_ref(), candidate_id)
    else {
        return Ok(AuthorizedCandidate {
            unavailable: false,
            challenges: vec![],
            did_commit: false,
            session,
        });
    };
    // A responder's differently scoped catalog cannot withdraw the requester's tool.
    let requester = pending_input_requester(session.state.as_ref(), &request.request_id);
    let current = current_responder();
    let requester_scope = match (&requester, &current) {
        (Some(requester), Some(current)) => same_responder(requester, current),
        (None, None) => true,
        (None, Some(current)) => current.principal_type == "anonymous",
        _ => false,
    };
    if requester_scope && !tools.contains_key(&request.action.tool_name) {
        // A removed catalog entry cannot turn an unresolved native operation into a normal failure.
        if let Some(journal) = crate::inline_completion::current_journal() {
            journal.check_admission().await?;
        }
        return Ok(AuthorizedCandidate {
            unavailable: true,
            challenges: vec![],
            did_commit: true,
            session: session.with_state(
                crate::approval_candidates::fail_unavailable_approval_request(
                    candidate_id,
                    &request.request_id,
                    now,
                    session.state.as_ref(),
                ),
            ),
        });
    }
    let Some(response_policy) = tools
        .get(&request.action.tool_name)
        .and_then(|tool| tool.approval.as_ref())
        .and_then(|approval| approval.response_policy().cloned())
    else {
        return Ok(fail_candidate(
            candidate_id,
            now,
            Some(TEMPORARILY_UNAVAILABLE_FEEDBACK.into()),
            session,
        ));
    };
    let callback = build_callback_context()?;
    let info = callback.session();
    let (response_auth, authorization) =
        build_approval_response_authorization(responder, candidate_id);
    let context = ApprovalResponseContext {
        auth: response_auth,
        request: ApprovalRequest {
            call_id: request.action.call_id.clone(),
            request_id: request.request_id.clone(),
            principal: pending_input_requester(session.state.as_ref(), &request.request_id),
            tool_input: Some(adam_protocol::JsonValue::Object(
                request.action.input.clone(),
            )),
            tool_name: request.action.tool_name.clone(),
        },
        response: ApprovalResponse {
            decision: active_candidate.decision,
        },
        responder: responder.clone(),
        session: ApprovalResponseSession {
            id: info.id.clone(),
            initiator: info.auth.initiator.clone(),
            parent: info.parent.clone(),
            turn: info.turn.clone(),
        },
    };
    let outcome = tokio::time::timeout(
        Duration::from_millis(APPROVAL_AUTHORIZER_TIMEOUT_MS),
        response_policy(context),
    )
    .await;
    let outcome = match outcome {
        Err(_) => Err::<ApprovalResponseDecision, adam_definitions::BoxError>(
            "Approval response authorizer timed out.".into(),
        ),
        Ok(result) => result,
    };
    match outcome {
        Ok(ApprovalResponseDecision::Rejected { reason }) => Ok(AuthorizedCandidate {
            unavailable: false,
            challenges: vec![],
            did_commit: true,
            session: session.with_state(finish_approval_candidate(
                candidate_id,
                now,
                Some(reason),
                session.state.as_ref(),
                ApprovalCandidateStatus::Rejected,
            )),
        }),
        Ok(ApprovalResponseDecision::Allowed) => {
            let settled = settle_allowed_candidate(candidate_id, now, session.state.as_ref())?;
            Ok(AuthorizedCandidate {
                unavailable: false,
                challenges: vec![],
                did_commit: settled.changed,
                session: session.with_state(settled.state),
            })
        }
        Err(error) => {
            if let Some(control) = approval_control_error(error.as_ref()) {
                return Err(control);
            }
            if let Some(authorization) =
                handle_approval_response_policy_error(&error, Some(&authorization)).await
            {
                let provider_expires_at = authorization
                    .challenges
                    .iter()
                    .filter_map(|entry| entry.challenge.expires_at.as_deref())
                    .filter_map(chrono_parse_ms)
                    .min();
                let challenges: Vec<AuthorizationChallenge> = authorization
                    .challenges
                    .into_iter()
                    .map(|challenge| AuthorizationChallenge {
                        candidate_id: Some(candidate_id.to_string()),
                        ..challenge
                    })
                    .collect();
                let state = mark_approval_candidate_authorization_required(
                    challenges.clone(),
                    candidate_id,
                    provider_expires_at,
                    session.state.as_ref(),
                );
                return Ok(AuthorizedCandidate {
                    unavailable: false,
                    challenges,
                    did_commit: true,
                    session: session.with_state(state),
                });
            }
            Ok(fail_candidate(candidate_id, now, None, session))
        }
    }
}

fn approval_control_error(error: &(dyn std::error::Error + 'static)) -> Option<HarnessError> {
    if let Some(boundary) = crate::error::find_boundary_hook(error) {
        return Some(boundary.clone());
    }
    let mut current = Some(error);
    while let Some(error) = current {
        if let Some(harness) = error.downcast_ref::<HarnessError>() {
            let cancelled = crate::turn_cancellation::is_turn_cancellation(harness)
                || harness.chain().any(|cause| {
                    cause.is_generation_steered()
                        || matches!(cause, HarnessError::Model(model) if matches!(model.as_ref(), adam_model::ModelError::Aborted))
                });
            if cancelled {
                return Some(harness.clone());
            }
        }
        current = error.source();
    }
    None
}

fn chrono_parse_ms(value: &str) -> Option<u64> {
    let parsed = chrono::DateTime::parse_from_rfc3339(value).ok()?;
    u64::try_from(parsed.timestamp_millis()).ok()
}

fn fail_candidate(
    candidate_id: &str,
    now: u64,
    reason: Option<String>,
    session: HarnessSession,
) -> AuthorizedCandidate {
    let reason =
        reason.unwrap_or_else(|| "We couldn’t verify your approval. Please try again.".into());
    AuthorizedCandidate {
        unavailable: false,
        challenges: vec![],
        did_commit: true,
        session: session.with_state(finish_approval_candidate(
            candidate_id,
            now,
            Some(reason),
            session.state.as_ref(),
            ApprovalCandidateStatus::Failed,
        )),
    }
}

fn has_response_for_request(step_input: Option<&StepInput>, request_ids: &HashSet<String>) -> bool {
    all_responses(step_input)
        .iter()
        .any(|response| request_ids.contains(&response.request_id))
}

fn has_meaningful_input(step_input: Option<&StepInput>) -> bool {
    let Some(input) = step_input else {
        return false;
    };
    input.message.is_some()
        || input
            .attributed_input_responses
            .as_ref()
            .is_some_and(|r| !r.is_empty())
        || input
            .input_responses
            .as_ref()
            .is_some_and(|r| !r.is_empty())
        || input
            .runtime_action_results
            .as_ref()
            .is_some_and(|r| !r.is_empty())
}

fn append_settled_responses(
    step_input: Option<StepInput>,
    settlements: &[ApprovalSettlementAuditRecord],
    session: &HarnessSession,
) -> HarnessResult<Option<StepInput>> {
    if settlements.is_empty() {
        return Ok(step_input);
    }
    let existing_request_ids: HashSet<String> = all_responses(step_input.as_ref())
        .into_iter()
        .map(|response| response.request_id)
        .collect();
    let missing_settlements: Vec<_> = settlements
        .iter()
        .filter(|settlement| !existing_request_ids.contains(settlement.request_id.as_str()))
        .collect();
    if missing_settlements.is_empty() {
        return Ok(step_input);
    }
    let mut input = step_input.unwrap_or_default();
    let mut responses = input.input_responses.take().unwrap_or_default();
    let saved = approval_carriers(session)?;
    for (offset, settlement) in missing_settlements.iter().enumerate() {
        let selector = saved
            .get(&format!("settled:{}", settlement.request_id))
            .map(|saved| saved.selector.clone());
        if selector.is_some() && input.session_delivery_carriers.is_none() {
            input.session_delivery_carriers =
                Some(Box::new(adam_protocol::SessionDeliveryCarriers {
                    plain_responses: vec![None; responses.len() + offset],
                    attributed_responses: vec![
                        None;
                        input
                            .attributed_input_responses
                            .iter()
                            .flatten()
                            .count()
                    ],
                    message: None,
                }));
        }
        if let Some(carriers) = &mut input.session_delivery_carriers {
            carriers.plain_responses.push(selector);
        }
    }
    for settlement in missing_settlements {
        let response =
            if let Some(source) = saved.get(&format!("settled:{}", settlement.request_id)) {
                let expected = match to_candidate_decision(source.response.option_id.as_deref()) {
                    Some(ApprovalResponseKind::Approve) => ApprovalSettlementOutcome::Allowed,
                    Some(ApprovalResponseKind::Cancel) => ApprovalSettlementOutcome::Cancelled,
                    None => {
                        return Err(HarnessError::type_error(
                            "The settled native approval answer has no verified decision.",
                        ));
                    }
                };
                if source.response.request_id != settlement.request_id
                    || expected != settlement.outcome
                    || source.response.text != settlement.text
                {
                    return Err(HarnessError::type_error(
                        "The settled native approval answer changed.",
                    ));
                }
                source.response.clone()
            } else {
                InputResponse {
                    option_id: Some(
                        if settlement.outcome == ApprovalSettlementOutcome::Allowed {
                            "approve"
                        } else {
                            "cancel"
                        }
                        .into(),
                    ),
                    request_id: settlement.request_id.clone(),
                    text: settlement.text.clone(),
                }
            };
        responses.push(response);
    }
    input.input_responses = Some(responses);
    Ok(Some(input))
}

fn remove_consumed_responses(
    step_input: Option<&StepInput>,
    consumed: &HashSet<String>,
) -> Option<StepInput> {
    let input = step_input?;
    let attributed = input.attributed_input_responses.as_ref().map(|entries| {
        entries
            .iter()
            .filter(|entry| !consumed.contains(&entry.response.request_id))
            .cloned()
            .collect()
    });
    let plain = input
        .input_responses
        .as_ref()
        .map(|responses| {
            responses
                .iter()
                .filter(|r| !consumed.contains(&r.request_id))
                .cloned()
                .collect()
        })
        .unwrap_or_default();
    let mut result = input.clone();
    result.session_delivery_carriers = crate::usage_handoff::project_delivery_carriers(
        input,
        &input
            .input_responses
            .iter()
            .flatten()
            .enumerate()
            .filter(|(_, response)| !consumed.contains(&response.request_id))
            .map(|(index, _)| index)
            .collect::<Vec<_>>(),
        &input
            .attributed_input_responses
            .iter()
            .flatten()
            .enumerate()
            .filter(|(_, entry)| !consumed.contains(&entry.response.request_id))
            .map(|(index, _)| index)
            .collect::<Vec<_>>(),
        true,
    );
    result.attributed_input_responses = attributed;
    result.input_responses = Some(plain);
    Some(result)
}

/// Compares only the recorded pending requester; this check grants no native ownership.
pub(crate) fn session_limit_answer_matches_requester(
    session: &HarnessSession,
    request_id: &str,
    responder: Option<&SessionAuthContext>,
) -> bool {
    pending_input_requester(session.state.as_ref(), request_id).is_none_or(|requester| {
        responder.is_some_and(|responder| same_responder(&requester, responder))
    })
}

// Pending question/session-limit resolution reads plain answers before trying freeform text.
// Project only known non-approval answers after approval authority has been interpreted;
// pre-ingestion filtering must retain every verified wrapper, including explicit None.
fn project_nonapproval_responses(
    session: &HarnessSession,
    step_input: Option<StepInput>,
    requests: &[InputRequest],
) -> Option<StepInput> {
    let mut input = step_input?;
    let attributed = input.attributed_input_responses.take();
    let mut carriers = input.session_delivery_carriers.take();
    let budget_ids: HashSet<&str> = requests
        .iter()
        .filter(|request| request.kind == adam_protocol::InputRequestKind::SessionLimit)
        .map(|request| request.request_id.as_str())
        .collect();
    if let Some(plain) = input.input_responses.as_mut() {
        let current = current_responder();
        let mut position = 0;
        let mut kept_positions = Vec::new();
        plain.retain(|response| {
            let index = position;
            position += 1;
            let keep = !budget_ids.contains(response.request_id.as_str())
                || (!attributed
                    .iter()
                    .flatten()
                    .any(|entry| entry.response.request_id == response.request_id)
                    && session_limit_answer_matches_requester(
                        session,
                        &response.request_id,
                        plain_responder(carriers.as_deref(), index, current.clone()).as_ref(),
                    ));
            if keep {
                kept_positions.push(index);
            }
            keep
        });
        if let Some(carriers) = &mut carriers {
            carriers.plain_responses = kept_positions
                .into_iter()
                .map(|index| carriers.plain_responses.get(index).cloned().flatten())
                .collect();
        }
    }
    if let Some(attributed) = attributed {
        let nonapproval_ids: HashSet<&str> = requests
            .iter()
            .filter(|request| !is_approval_request(request))
            .map(|request| request.request_id.as_str())
            .collect();
        let plain = input.input_responses.get_or_insert_with(Vec::new);
        for (index, entry) in attributed.iter().enumerate() {
            // A recorded wrapper is authoritative, including explicit anonymous attribution.
            // Never replace a refused budget actor with the ambient session principal.
            if nonapproval_ids.contains(entry.response.request_id.as_str())
                && (!budget_ids.contains(entry.response.request_id.as_str())
                    || session_limit_answer_matches_requester(
                        session,
                        &entry.response.request_id,
                        entry.auth.as_ref(),
                    ))
                && !plain.contains(&entry.response)
            {
                plain.push(entry.response.clone());
                if let Some(carriers) = &mut carriers {
                    carriers
                        .plain_responses
                        .push(carriers.attributed_responses.get(index).cloned().flatten());
                }
            }
        }
        input.attributed_input_responses = Some(attributed);
    }
    input.session_delivery_carriers = carriers;
    Some(input)
}

fn delivery_result(
    session: HarnessSession,
    step_input: Option<StepInput>,
    kind: ApprovalDeliveryKind,
    challenges: Vec<AuthorizationChallenge>,
    feedback: Vec<String>,
) -> ApprovalDeliveryResult {
    ApprovalDeliveryResult {
        unavailable_requests: Vec::new(),
        challenges,
        feedback,
        kind,
        session,
        step_input,
    }
}

fn approval_candidate_id_prefix(request_id: &str, responder: &SessionAuthContext) -> String {
    let principal = [
        responder.authenticator.as_str(),
        responder.issuer.as_deref().unwrap_or(""),
        responder.principal_type.as_str(),
        responder.principal_id.as_str(),
    ]
    .join(":");
    format!(
        "{}.{}",
        encode_candidate_id_part(request_id),
        encode_candidate_id_part(&principal)
    )
}

fn encode_candidate_id_part(value: &str) -> String {
    value
        .chars()
        .map(|character| radix36(character as u32))
        .collect::<Vec<_>>()
        .join("-")
}

fn radix36(mut value: u32) -> String {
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

/// Marks an error the coordinator may retry (kept for callers that want the classification).
pub fn is_unauthenticated_feedback(feedback: &str) -> bool {
    feedback == UNAUTHENTICATED_APPROVAL_FEEDBACK
}

impl From<adam_context::ContextError> for ApprovalDeliveryKind {
    fn from(_: adam_context::ContextError) -> Self {
        ApprovalDeliveryKind::Continue
    }
}

#[allow(dead_code)]
fn _assert_error(_: HarnessError) {}

/// eve `harness/approval-delivery-coordinator.test.ts`, "text approval replay preparation".
#[cfg(test)]
mod replay_preparation_tests {
    use adam_protocol::UserContent;
    use serde_json::json;

    use super::*;
    use crate::pending_input_batches::append_pending_input_batch;

    fn request(request_id: &str, kind: &str) -> InputRequest {
        serde_json::from_value(json!({
            "action": { "callId": "call-1", "input": { "marker": "durable" },
                        "kind": "tool-call", "toolName": "gate" },
            "allowFreeform": false,
            "display": "confirmation",
            "kind": kind,
            "options": [
                { "id": "approve", "label": "Approve" },
                { "id": "cancel", "label": "Cancel" }
            ],
            "prompt": "Approve tool call: gate",
            "requestId": request_id
        }))
        .unwrap()
    }

    fn approval() -> InputRequest {
        request("approval-1", "tool-approval")
    }

    fn session_with_requests(
        requests: Vec<InputRequest>,
        response_auth_required_request_ids: Option<Vec<String>>,
    ) -> HarnessSession {
        append_pending_input_batch(
            &HarnessSession {
                continuation_token: "test".into(),
                session_id: "session-1".into(),
                ..HarnessSession::default()
            },
            None,
            None,
            requests,
            response_auth_required_request_ids,
            Vec::new(),
        )
    }

    fn step_input(value: serde_json::Value) -> StepInput {
        serde_json::from_value(value).unwrap()
    }

    fn prepares(session: &HarnessSession, input: serde_json::Value) -> bool {
        should_prepare_approval_replay_tools(
            InputTextPolicy::HumanResponses,
            0,
            session,
            Some(&step_input(input)),
        )
    }

    #[test]
    fn delegated_text_never_prepares_approval_replay_but_structured_answers_do() {
        let session = session_with_requests(vec![approval()], None);
        for message in ["approve", "APPROVE", "1"] {
            let input = step_input(json!({ "message": message }));
            assert!(!should_prepare_approval_replay_tools(
                InputTextPolicy::DelegatedMessages,
                0,
                &session,
                Some(&input),
            ));
        }
        let input = step_input(json!({ "inputResponses": [{
            "requestId": approval().request_id, "optionId": "approve",
        }] }));
        assert!(should_prepare_approval_replay_tools(
            InputTextPolicy::DelegatedMessages,
            0,
            &session,
            Some(&input),
        ));
    }

    #[test]
    fn prepares_a_matching_text_approval() {
        for message in ["approve", "APPROVE", "1"] {
            let session = session_with_requests(vec![approval()], None);
            assert!(
                prepares(&session, json!({ "message": message })),
                "{message}"
            );
        }
    }

    #[test]
    fn does_not_prepare_tools_for() {
        for message in ["cancel", "unrelated follow-up"] {
            let session = session_with_requests(vec![approval()], None);
            assert!(
                !prepares(&session, json!({ "message": message })),
                "{message}"
            );
        }
    }

    #[test]
    fn does_not_treat_a_question_option_named_approve_as_tool_approval() {
        let session = session_with_requests(vec![request("approval-1", "question")], None);
        assert!(!prepares(&session, json!({ "message": "approve" })));
    }

    #[test]
    fn does_not_bypass_responder_authorization_with_text() {
        let session = session_with_requests(vec![approval()], Some(vec!["approval-1".into()]));
        assert!(!prepares(&session, json!({ "message": "approve" })));
    }

    #[test]
    fn does_not_interpret_text_when_multiple_batches_are_pending() {
        let session = append_pending_input_batch(
            &session_with_requests(vec![approval()], None),
            None,
            None,
            vec![request("approval-2", "tool-approval")],
            None,
            Vec::new(),
        );
        assert!(!prepares(&session, json!({ "message": "approve" })));
    }

    // ---- describe("coordinateApprovalDelivery") ----

    fn responder(principal_id: &str) -> SessionAuthContext {
        serde_json::from_value(json!({
            "attributes": {},
            "authenticator": "test",
            "issuer": "test",
            "principalId": principal_id,
            "principalType": "user"
        }))
        .unwrap()
    }

    fn parked_session() -> HarnessSession {
        session_with_requests(vec![approval()], Some(vec!["approval-1".into()]))
    }

    #[test]
    fn authenticated_task_approvals_refuse_absent_and_explicit_anonymous_actors() {
        let session = parked_session();
        for auth in [None, Some(anonymous_responder())] {
            let answer = adam_protocol::AttributedInputResponse {
                auth,
                response: serde_json::from_value(json!({
                    "requestId": "approval-1", "optionId": "approve"
                }))
                .unwrap(),
                source_delivery_id: None,
            };
            let (_, candidate) = admit_task_answer(
                100,
                &session,
                &approval(),
                &answer,
                true,
                &step_input(json!({})),
                None,
            )
            .unwrap();
            assert!(
                candidate.is_none(),
                "anonymous input cannot create an authorizable candidate"
            );
        }
    }

    #[tokio::test]
    async fn authenticated_local_approvals_refuse_absent_and_explicit_anonymous_actors() {
        let session = parked_session();
        for auth in [None, Some(anonymous_responder())] {
            let input = step_input(json!({"attributedInputResponses":[{
                "auth": auth,
                "response": {"requestId":"approval-1","optionId":"approve"}
            }]}));
            let result =
                coordinate_approval_delivery(100, &session, Some(&input), &HarnessToolMap::new())
                    .await
                    .unwrap();
            assert!(
                result
                    .feedback
                    .iter()
                    .any(|reason| reason == UNAUTHENTICATED_APPROVAL_FEEDBACK)
            );
            assert_eq!(
                get_pending_input_batches(result.session.state.as_ref()).len(),
                1
            );
        }
    }

    async fn recover_settlement(outcome: ApprovalSettlementOutcome) -> ApprovalDeliveryResult {
        let parked = parked_session();
        let settled = settle_direct_approval_response(
            &responder("user-1"),
            outcome,
            "approval-1",
            100,
            parked.state.as_ref(),
        );
        coordinate_approval_delivery(
            101,
            &parked.with_state(settled.state),
            None,
            &HarnessToolMap::new(),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn recovers_an_allowed_settlement_before_its_synthetic_response_is_consumed() {
        let result = recover_settlement(ApprovalSettlementOutcome::Allowed).await;
        assert_eq!(result.kind, ApprovalDeliveryKind::Continue);
        assert_eq!(
            result.step_input.and_then(|input| input.input_responses),
            Some(vec![InputResponse {
                option_id: Some("approve".into()),
                request_id: "approval-1".into(),
                text: None,
            }])
        );
    }

    #[tokio::test]
    async fn recovers_a_cancelled_settlement_before_its_synthetic_response_is_consumed() {
        let result = recover_settlement(ApprovalSettlementOutcome::Cancelled).await;
        assert_eq!(result.kind, ApprovalDeliveryKind::Continue);
        assert_eq!(
            result.step_input.and_then(|input| input.input_responses),
            Some(vec![InputResponse {
                option_id: Some("cancel".into()),
                request_id: "approval-1".into(),
                text: None,
            }])
        );
    }

    #[tokio::test]
    async fn forwards_an_unrelated_message_while_a_response_authorized_approval_remains_pending() {
        let message_auth = responder("user-2");
        let input = step_input(json!({
            "message": "What else can you help with?",
            "messageAuth": message_auth
        }));
        let result = coordinate_approval_delivery(
            100,
            &parked_session(),
            Some(&input),
            &HarnessToolMap::new(),
        )
        .await
        .unwrap();
        assert_eq!(result.kind, ApprovalDeliveryKind::Continue);
        assert!(result.feedback.is_empty());
        let forwarded = result.step_input.unwrap();
        assert_eq!(
            forwarded.message,
            Some(UserContent::Text("What else can you help with?".into()))
        );
        assert_eq!(forwarded.message_auth, Some(Some(message_auth)));
        let pending: Vec<String> = get_pending_input_batches(result.session.state.as_ref())
            .iter()
            .flat_map(|batch| batch.requests.iter().map(|r| r.request_id.clone()))
            .collect();
        assert_eq!(pending, vec!["approval-1".to_string()]);
    }

    #[test]
    fn preserves_an_explicit_cancellation_over_approval_text() {
        let session = session_with_requests(vec![approval()], None);
        assert!(!prepares(
            &session,
            json!({
                "message": "approve",
                "inputResponses": [{ "optionId": "cancel", "requestId": "approval-1" }]
            })
        ));
    }

    #[tokio::test]
    async fn missing_or_expired_candidate_cannot_invoke_the_response_authorizer() {
        use crate::execute_tool::HarnessToolDefinition;
        use adam_definitions::approval::Approval;
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        for expired in [false, true] {
            let calls = Arc::new(AtomicUsize::new(0));
            let observed = Arc::clone(&calls);
            let mut tool = HarnessToolDefinition::new("gate", "Protected call", Default::default());
            tool.approval = Some(Approval::Configured {
                request: Approval::always().request_policy().clone(),
                response: Some(Arc::new(move |_| {
                    observed.fetch_add(1, Ordering::SeqCst);
                    Box::pin(async { Ok(ApprovalResponseDecision::Allowed) })
                })),
            });
            let parked = parked_session();
            let session = if expired {
                let created = create_approval_candidate_with_note(
                    CreateApprovalCandidateInput {
                        candidate_id_prefix: "defensive".into(),
                        created_at: 0,
                        expires_at: 10,
                        request_id: "approval-1".into(),
                        responder: responder("user-1"),
                        state: parked.state.as_ref(),
                    },
                    ApprovalResponseKind::Approve,
                    Some("original note".into()),
                )
                .unwrap();
                parked.with_state(created.state)
            } else {
                parked
            };
            let cold: HarnessSession =
                serde_json::from_slice(&serde_json::to_vec(&session).unwrap()).unwrap();
            let candidate_id = get_approval_audit_state(cold.state.as_ref())
                .active_candidates
                .first()
                .map(|c| c.candidate_id.clone())
                .unwrap_or_else(|| "missing-candidate".into());
            let pending_before =
                serde_json::to_value(get_pending_input_batches(cold.state.as_ref())).unwrap();
            let result = authorize_candidate(
                &candidate_id,
                10,
                &approval(),
                &responder("user-1"),
                &cold,
                &HarnessToolMap::from_iter([("gate".into(), tool)]),
            )
            .await
            .unwrap();
            assert_eq!(calls.load(Ordering::SeqCst), 0);
            assert!(result.challenges.is_empty());
            assert!(!result.did_commit);
            assert_eq!(
                serde_json::to_value(get_pending_input_batches(result.session.state.as_ref()))
                    .unwrap(),
                pending_before
            );
            let audit = get_approval_audit_state(result.session.state.as_ref());
            assert!(audit.active_candidates.is_empty());
            assert!(audit.settlements.is_empty());
            if expired {
                assert_eq!(audit.candidate_history.len(), 1);
                assert_eq!(
                    audit.candidate_history[0].status,
                    ApprovalCandidateStatus::TimedOut
                );
            } else {
                assert!(audit.candidate_history.is_empty());
                assert_eq!(result.session.state, cold.state);
            }
        }
    }

    mod origin_policy_tests {
        use super::*;
        use crate::dynamic_tools::DurableApprovalResponseCallback;
        use adam_context::durable_callbacks::{
            DynamicToolCallbackOwner, DynamicToolCallbackScope, register_durable_dynamic_callback,
        };
        use adam_context::keys::{SESSION_ID_KEY, STEP_DYNAMIC_TOOL_METADATA_KEY};
        use adam_definitions::durable_callbacks::DurableDynamicCallbackPhase;
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        #[tokio::test]
        async fn removed_dynamic_policy_cannot_survive_origin_repreparation() {
            let session_id = "eve3763-removed-origin-policy";
            let mut container = adam_context::ContextContainer::default();
            container.set(&SESSION_ID_KEY, session_id.to_string());
            container.set(
                &SESSION_KEY,
                adam_context::keys::Session {
                    auth: serde_json::from_value(
                        json!({"current":responder("user-1"),"initiator":null}),
                    )
                    .unwrap(),
                    parent: None,
                    session_id: session_id.into(),
                    turn: adam_protocol::SessionTurn {
                        id: "response-turn".into(),
                        sequence: 4,
                    },
                },
            );
            container.set(&STEP_DYNAMIC_TOOL_METADATA_KEY, serde_json::from_value(json!([{
                "name":"gate", "description":"Removed dynamic policy", "inputSchema":{"type":"object"},
                "resolverSlug":"removed-origin", "entryKey":"gate",
                "callbacks":{"execute":{"closure":{}},"approvalRequest":{"closure":{}},"approvalResponse":{"closure":{}}}
            }])).unwrap());
            let context = adam_context::share(container);
            let calls = Arc::new(AtomicUsize::new(0));
            let called = calls.clone();
            let callback: DurableApprovalResponseCallback = Arc::new(move |_, _| {
                called.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Ok(ApprovalResponseDecision::Allowed) })
            });
            register_durable_dynamic_callback(
                Arc::new(callback),
                DurableDynamicCallbackPhase::ApprovalResponse,
                &DynamicToolCallbackOwner {
                    evaluation_id: None,
                    session_id: session_id.into(),
                    scope: DynamicToolCallbackScope::Step,
                    resolver_slug: "removed-origin".into(),
                    entry_key: "gate".into(),
                    name: "gate".into(),
                },
            );
            let stale_tools =
                build_response_authorization_tools(&HarnessToolMap::new(), Some(&*context.lock()))
                    .unwrap();
            assert!(
                stale_tools["gate"]
                    .approval
                    .as_ref()
                    .unwrap()
                    .response_policy()
                    .is_some()
            );
            let parked = parked_session();
            let created = create_approval_candidate_with_note(
                CreateApprovalCandidateInput {
                    candidate_id_prefix: "removed-policy".into(),
                    created_at: 0,
                    expires_at: 100,
                    request_id: "approval-1".into(),
                    responder: responder("user-1"),
                    state: parked.state.as_ref(),
                },
                ApprovalResponseKind::Approve,
                None,
            )
            .unwrap();
            let session = parked.with_state(created.state);
            let preparation = ApprovalPolicyPreparation {
                context: context.clone(),
                authored_tools: HarnessToolMap::new(),
                agent_approval: None,
                prepare_turn: None,
                resolve: Some(Arc::new(|input| {
                    Box::pin(async move {
                        input
                            .ctx
                            .lock()
                            .set(&STEP_DYNAMIC_TOOL_METADATA_KEY, Vec::new());
                        Ok(())
                    })
                })),
                event: StepStartedData {
                    model_id: "mock".into(),
                    sequence: 4,
                    step_index: 0,
                    turn_id: "response-turn".into(),
                },
                messages: Vec::new(),
            };
            let result = adam_context::scoped(
                context,
                coordinate_approval_delivery_with_preparation(
                    1,
                    &session,
                    None,
                    &stale_tools,
                    Some(&preparation),
                ),
            )
            .await
            .unwrap();
            assert_eq!(
                calls.load(Ordering::SeqCst),
                0,
                "a removed policy cannot authorize its old candidate"
            );
            let audit = get_approval_audit_state(result.session.state.as_ref());
            assert!(audit.settlements.is_empty());
            assert!(audit.active_candidates.is_empty());
            assert_eq!(
                audit.candidate_history[0].status,
                ApprovalCandidateStatus::Failed
            );
            assert_eq!(
                get_pending_input_batches(result.session.state.as_ref())[0]
                    .requests
                    .len(),
                1
            );
        }

        #[tokio::test]
        async fn allowed_batches_record_only_their_own_origin_approval_keys() {
            use crate::hitl::approval_input_requests::APPROVED_TOOLS_KEY;
            use crate::pending_input_batches::PendingInputBatchEvent;
            let mut container = adam_context::ContextContainer::default();
            container.set(
                &SESSION_KEY,
                adam_context::keys::Session {
                    auth: serde_json::from_value(
                        json!({"current":responder("user-1"),"initiator":null}),
                    )
                    .unwrap(),
                    parent: None,
                    session_id: "eve3763-allowed-origin-keys".into(),
                    turn: adam_protocol::SessionTurn {
                        id: "response-turn".into(),
                        sequence: 4,
                    },
                },
            );
            let context = adam_context::share(container);
            let frame = Arc::new(parking_lot::Mutex::new(String::new()));
            let policies = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let mut tools = HarnessToolMap::new();
            let mut session = HarnessSession::default();
            for (sequence, name) in [(0, "gateA"), (1, "gateB")] {
                let mut input_request = request(name, "tool-approval");
                input_request.action.tool_name = name.into();
                let origin = format!("origin-{name}");
                session = append_pending_input_batch(
                    &session,
                    Some(PendingInputBatchEvent {
                        sequence,
                        step_index: 0,
                        turn_id: origin,
                    }),
                    None,
                    vec![input_request],
                    Some(vec![name.into()]),
                    Vec::new(),
                );
                let created = create_approval_candidate_with_note(
                    CreateApprovalCandidateInput {
                        candidate_id_prefix: name.into(),
                        created_at: 0,
                        expires_at: 100,
                        request_id: name.into(),
                        responder: responder("user-1"),
                        state: session.state.as_ref(),
                    },
                    ApprovalResponseKind::Approve,
                    None,
                )
                .unwrap();
                session = session.with_state(created.state);
                let mut tool =
                    crate::execute_tool::HarnessToolDefinition::new(name, name, Default::default());
                let key_frame = frame.clone();
                tool.approval_key = Some(Arc::new(move |_| {
                    Ok(format!("{name}:{}", key_frame.lock()))
                }));
                let policy_frame = frame.clone();
                let policy_calls = policies.clone();
                tool.approval = Some(adam_definitions::approval::Approval::Configured {
                    request: adam_definitions::approval::Approval::always()
                        .request_policy()
                        .clone(),
                    response: Some(Arc::new(move |_| {
                        policy_calls
                            .lock()
                            .push((name.to_string(), policy_frame.lock().clone()));
                        Box::pin(async { Ok(ApprovalResponseDecision::Allowed) })
                    })),
                });
                tools.insert(name.into(), tool);
            }
            let resolver_frame = frame.clone();
            let preparation = ApprovalPolicyPreparation {
                context: context.clone(),
                authored_tools: tools.clone(),
                agent_approval: None,
                prepare_turn: None,
                resolve: Some(Arc::new(move |input| {
                    *resolver_frame.lock() = input.event.turn_id;
                    Box::pin(async { Ok(()) })
                })),
                event: StepStartedData {
                    model_id: "mock".into(),
                    sequence: 4,
                    step_index: 0,
                    turn_id: "response-turn".into(),
                },
                messages: Vec::new(),
            };
            let coordinated = adam_context::scoped(
                context,
                coordinate_approval_delivery_with_preparation(
                    1,
                    &session,
                    None,
                    &tools,
                    Some(&preparation),
                ),
            )
            .await
            .unwrap();
            assert_eq!(
                *policies.lock(),
                vec![
                    ("gateA".into(), "origin-gateA".into()),
                    ("gateB".into(), "origin-gateB".into())
                ]
            );
            let mut session = coordinated.session;
            let mut input = coordinated.step_input;
            for name in ["gateA", "gateB"] {
                let prepared = preparation
                    .tools_for_answered_batch(
                        InputTextPolicy::HumanResponses,
                        &session,
                        input.as_ref(),
                    )
                    .await
                    .unwrap()
                    .unwrap();
                let resolve_key = |request: &InputRequest| {
                    prepared
                        .get(&request.action.tool_name)
                        .and_then(|tool| tool.approval_key.as_ref())
                        .and_then(|key| key(&request.action.input).ok())
                };
                let resolved = crate::input_requests::resolve_pending_input(
                    false,
                    None,
                    Some(&resolve_key),
                    None,
                    false,
                    &session,
                    input.as_ref(),
                )
                .unwrap();
                session = resolved.session;
                let expected = if name == "gateA" {
                    json!(["gateA:origin-gateA"])
                } else {
                    json!(["gateA:origin-gateA", "gateB:origin-gateB"])
                };
                assert_eq!(
                    session.state_value(APPROVED_TOOLS_KEY),
                    Some(&expected),
                    "each accepted batch must record its own scoped approval key"
                );
                let next = coordinate_approval_delivery(1, &session, None, &tools)
                    .await
                    .unwrap();
                session = next.session;
                input = next.step_input;
            }
            assert!(get_pending_input_batches(session.state.as_ref()).is_empty());
            assert_eq!(
                policies.lock().len(),
                2,
                "key restoration cannot rerun an allowed policy"
            );
        }
    }
}

#[cfg(test)]
mod session_limit_authority_tests {
    use super::*;
    use adam_protocol::AttributedInputResponse;
    use serde_json::json;

    fn actor(id: &str) -> SessionAuthContext {
        serde_json::from_value(json!({
            "authenticator": "fixture", "principalId": id,
            "principalType": "user", "attributes": {}
        }))
        .unwrap()
    }

    fn context(actor: Option<SessionAuthContext>) -> SharedContext {
        let context = adam_context::share(adam_context::ContextContainer::new());
        context.lock().set(&AUTH_KEY, actor);
        context
    }

    fn request(kind: &str) -> InputRequest {
        serde_json::from_value(json!({
            "action": {"callId": "budget", "input": {}, "kind": "tool-call", "toolName": "gate"},
            "kind": kind, "prompt": "Continue?", "requestId": "budget"
        }))
        .unwrap()
    }

    fn pending(request: InputRequest) -> HarnessSession {
        crate::pending_input_batches::append_pending_input_batch(
            &HarnessSession {
                session_id: "session".into(),
                ..Default::default()
            },
            None,
            None,
            vec![request],
            None,
            Vec::new(),
        )
    }

    fn response(id: &str) -> InputResponse {
        InputResponse {
            request_id: id.into(),
            option_id: Some("continue".into()),
            text: None,
        }
    }

    #[tokio::test]
    async fn budget_wrappers_keep_their_actor_without_ambient_fallback() {
        let request = request("session-limit");
        let session = adam_context::scoped(context(Some(actor("alice"))), async {
            pending(request.clone())
        })
        .await;
        for ambient in [Some(actor("alice")), Some(actor("bob")), None] {
            for supplied in [Some(actor("alice")), Some(actor("bob")), None] {
                let entry = AttributedInputResponse {
                    auth: supplied.clone(),
                    source_delivery_id: Some("delivery".into()),
                    response: response("budget"),
                };
                let input = StepInput {
                    // An unbound duplicate must not bypass an explicit foreign/None wrapper.
                    input_responses: Some(vec![entry.response.clone()]),
                    attributed_input_responses: Some(vec![entry.clone()]),
                    ..Default::default()
                };
                let projected = adam_context::scoped(context(ambient.clone()), async {
                    project_nonapproval_responses(
                        &session,
                        Some(input),
                        std::slice::from_ref(&request),
                    )
                    .unwrap()
                })
                .await;
                assert_eq!(
                    projected.input_responses.unwrap().len(),
                    usize::from(supplied == Some(actor("alice")))
                );
                assert_eq!(projected.attributed_input_responses, Some(vec![entry]));
            }
        }
    }

    #[tokio::test]
    async fn plain_budget_answers_use_the_current_owner_without_inventing_legacy_identity() {
        let request = request("session-limit");
        let session = adam_context::scoped(context(Some(actor("alice"))), async {
            pending(request.clone())
        })
        .await;
        for ambient in [Some(actor("alice")), Some(actor("bob")), None] {
            let projected = adam_context::scoped(context(ambient.clone()), async {
                project_nonapproval_responses(
                    &session,
                    Some(StepInput {
                        input_responses: Some(vec![response("budget")]),
                        ..Default::default()
                    }),
                    std::slice::from_ref(&request),
                )
                .unwrap()
            })
            .await;
            assert_eq!(
                projected.input_responses.unwrap().len(),
                usize::from(ambient == Some(actor("alice")))
            );
        }
        let legacy = adam_context::scoped(context(None), async { pending(request.clone()) }).await;
        assert!(pending_input_requester(legacy.state.as_ref(), "budget").is_none());
        let projected = project_nonapproval_responses(
            &legacy,
            Some(StepInput {
                input_responses: Some(vec![response("budget")]),
                ..Default::default()
            }),
            &[request],
        )
        .unwrap();
        assert_eq!(projected.input_responses, Some(vec![response("budget")]));
    }

    /// A plain answer that names the delivery it came with, but lost that delivery's sign-in.
    fn unsigned_delivery(option: &str) -> StepInput {
        StepInput {
            input_responses: Some(vec![InputResponse {
                option_id: Some(option.into()),
                ..response("budget")
            }]),
            session_delivery_carriers: Some(Box::new(adam_protocol::SessionDeliveryCarriers {
                plain_responses: vec![Some(adam_protocol::SessionDeliveryCarrier {
                    source_event_id: "event-signed-by-bob".into(),
                    payload_index: 0,
                    kind: adam_protocol::SessionDeliveryCarrierKind::InputResponse,
                    response_index: Some(0),
                })],
                ..Default::default()
            })),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn a_held_answer_names_its_delivery_until_its_request_closes() {
        let request = request("tool-approval");
        adam_context::scoped(context(Some(actor("alice"))), async {
            let session = pending(request);
            let input = unsigned_delivery("approve");
            let held = |session: &HarnessSession| {
                held_answer_carriers(session.state.as_ref())
                    .into_iter()
                    .map(|carrier| carrier.source_event_id)
                    .collect::<Vec<_>>()
            };
            assert!(held(&session).is_empty());

            let approved = retain_approval_carrier(
                session,
                "settled:budget".into(),
                &input,
                &SessionDeliveryCarrierSelection::PlainResponse { index: 0 },
                &input.input_responses.as_ref().unwrap()[0],
                None,
            )
            .unwrap();
            assert_eq!(held(&approved), ["event-signed-by-bob"]);

            let batches = get_pending_input_batches(approved.state.as_ref());
            let closed =
                crate::pending_input_batches::remove_pending_input_batches(&approved, &batches);
            assert!(held(&closed).is_empty());

            let queued = crate::pending_input_batches::queue_deferred_step_input(&closed, &input);
            assert_eq!(held(&queued), ["event-signed-by-bob"]);
        })
        .await;
    }

    #[tokio::test]
    async fn a_budget_answer_without_its_own_sign_in_is_not_credited_to_the_steps_person() {
        let request = request("session-limit");
        adam_context::scoped(context(Some(actor("alice"))), async {
            let session = pending(request.clone());
            let input = unsigned_delivery("continue");
            let projected = project_nonapproval_responses(
                &session,
                Some(input.clone()),
                std::slice::from_ref(&request),
            )
            .unwrap();
            assert_eq!(projected.input_responses, Some(vec![]));
            let carriers = projected.session_delivery_carriers.unwrap();
            assert!(carriers.plain_responses.is_empty());

            // Kept for later, it neither wakes the talk nor hides the prompt from Alice.
            let queued = crate::pending_input_batches::queue_deferred_step_input(&session, &input);
            assert!(!crate::input_requests::has_runnable_deferred_step_input(&queued).unwrap());
            assert_eq!(
                crate::prompt_selection::next_request(&queued).unwrap(),
                Some(request.clone())
            );
        })
        .await;
    }

    #[tokio::test]
    async fn an_approval_without_its_own_sign_in_is_not_credited_to_the_steps_person() {
        let request = request("tool-approval");
        adam_context::scoped(context(Some(actor("alice"))), async {
            let session = pending(request);
            let tools = HarnessToolMap::new();
            let unsigned = unsigned_delivery("approve");
            let refused = coordinate_approval_delivery(1, &session, Some(&unsigned), &tools)
                .await
                .unwrap();
            assert_eq!(refused.feedback, [UNAUTHENTICATED_APPROVAL_FEEDBACK]);
            let settled = |session: &HarnessSession| {
                get_approval_audit_state(session.state.as_ref())
                    .settlements
                    .len()
            };
            assert_eq!(settled(&refused.session), 0);

            // Alice's own answer, sent without a recorded delivery, still decides it.
            let own = StepInput {
                session_delivery_carriers: None,
                ..unsigned
            };
            let accepted = coordinate_approval_delivery(1, &session, Some(&own), &tools)
                .await
                .unwrap();
            assert_eq!(settled(&accepted.session), 1);
        })
        .await;
    }

    #[test]
    fn budget_filter_keeps_unknown_wrappers_and_other_request_roles_unchanged() {
        for (kind, id, count) in [
            ("session-limit", "unknown", 0),
            ("question", "budget", 1),
            ("tool-approval", "budget", 0),
        ] {
            let request = request(kind);
            let entry = AttributedInputResponse {
                auth: Some(actor("bob")),
                source_delivery_id: Some("original".into()),
                response: response(id),
            };
            let projected = project_nonapproval_responses(
                &pending(request.clone()),
                Some(StepInput {
                    attributed_input_responses: Some(vec![entry.clone()]),
                    ..Default::default()
                }),
                &[request],
            )
            .unwrap();
            assert_eq!(projected.input_responses.unwrap().len(), count);
            assert_eq!(projected.attributed_input_responses, Some(vec![entry]));
        }
    }
    #[tokio::test]
    async fn rejected_budget_wrappers_do_not_hide_the_live_request_from_its_owner() {
        let request = request("session-limit");
        let session = adam_context::scoped(context(Some(actor("alice"))), async {
            pending(request.clone())
        })
        .await;
        for supplied in [Some(actor("alice")), Some(actor("bob")), None] {
            let entry = AttributedInputResponse {
                auth: supplied.clone(),
                source_delivery_id: Some("original".into()),
                response: response("budget"),
            };
            let queued = crate::pending_input_batches::queue_deferred_step_input(
                &session,
                &StepInput {
                    input_responses: Some(vec![entry.response.clone()]),
                    attributed_input_responses: Some(vec![entry.clone()]),
                    ..Default::default()
                },
            );
            let selected = adam_context::scoped(context(Some(actor("alice"))), async {
                crate::prompt_selection::next_request(&queued).unwrap()
            })
            .await;
            assert_eq!(selected.is_none(), supplied == Some(actor("alice")));
            if let Some(selected) = selected {
                assert_eq!(selected, request);
            }
            assert_eq!(
                crate::pending_input_batches::get_deferred_step_input(&queued)
                    .unwrap()
                    .attributed_input_responses,
                Some(vec![entry])
            );
        }
    }
}
