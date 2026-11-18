//! Runtime-owned approval memory and the private provenance of policy-issued prompts.

use std::collections::BTreeMap;

use adam_context::{ContextReaderExt, context_key, current_context};
use adam_definitions::approval::{
    ApprovalMemory, RememberRequest, RememberedApproval, RememberedApprovalOutcome,
};
use adam_protocol::{InputRequest, InputRequestKind, InputResponse, JsonValue};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use crate::approval_candidates::{ApprovalSettlementOutcome, get_approval_audit_state};
use crate::pending_input_batches::get_pending_input_batches;
use crate::types::HarnessSession;

pub const APPROVAL_MEMORY_KEY: &str = "eve.runtime.hitl.approvalMemory";

#[derive(Clone, Serialize, Deserialize)]
struct IssuedRequest {
    tool_name: String,
    input: JsonValue,
    remember: RememberRequest,
}

context_key!(static ISSUED_REQUESTS: IndexMap<String, IssuedRequest> = "eve.runtime.issuedApprovalMemory");

/// Only evaluator-returned metadata enters this private runtime context key.
pub(crate) fn record_evaluation(
    call_id: &str,
    tool_name: &str,
    input: &JsonValue,
    remember: Option<RememberRequest>,
) {
    let Some(context) = current_context() else {
        return;
    };
    let mut context = context.lock();
    let mut issued = context.get(&ISSUED_REQUESTS).cloned().unwrap_or_default();
    issued.shift_remove(call_id);
    if let Some(remember) = remember {
        if issued.len() >= 128 {
            issued.shift_remove_index(0);
        }
        issued.insert(
            call_id.into(),
            IssuedRequest {
                tool_name: tool_name.into(),
                input: input.clone(),
                remember,
            },
        );
    }
    context.set(&ISSUED_REQUESTS, issued);
}

/// Capture metadata only for an actual parked approval of the evaluated call and input.
pub(crate) fn capture_requests(requests: &[InputRequest]) -> BTreeMap<String, RememberRequest> {
    let Some(context) = current_context() else {
        return BTreeMap::new();
    };
    let mut context = context.lock();
    let mut issued = context.get(&ISSUED_REQUESTS).cloned().unwrap_or_default();
    let result = requests
        .iter()
        .filter(|request| request.kind == InputRequestKind::ToolApproval)
        .filter_map(|request| {
            let issued = issued.shift_remove(&request.action.call_id)?;
            (issued.tool_name == request.action.tool_name
                && issued.input == JsonValue::Object(request.action.input.clone()))
            .then(|| (request.request_id.clone(), issued.remember))
        })
        .collect();
    context.set(&ISSUED_REQUESTS, issued);
    result
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct DurableMemory {
    remembered: BTreeMap<String, RememberedApproval>,
    orders: BTreeMap<String, u64>,
}

fn read(session: &HarnessSession) -> DurableMemory {
    session
        .state_value(APPROVAL_MEMORY_KEY)
        .and_then(|value| serde_json::from_value(value.clone()).ok())
        .unwrap_or_default()
}

pub fn approval_memory(session: &HarnessSession) -> ApprovalMemory {
    ApprovalMemory {
        remembered: read(session).remembered,
        pending: get_pending_input_batches(session.state.as_ref())
            .iter()
            .flat_map(|batch| {
                batch
                    .approval_memory
                    .values()
                    .map(|request| request.key.clone())
            })
            .collect(),
    }
}

/// Human settlements are recorded by admission order, independently of suspended-batch order.
pub(crate) fn remember_decisions(
    session: &HarnessSession,
    responses: &[InputResponse],
) -> HarnessSession {
    let batches = get_pending_input_batches(session.state.as_ref());
    let requests: BTreeMap<_, _> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .approval_memory
                .iter()
                .map(|(id, remember)| (id.as_str(), remember))
        })
        .collect();
    if requests.is_empty() {
        return session.clone();
    }
    let audit = get_approval_audit_state(session.state.as_ref());
    let mut memory = read(session);
    let fallback_order = memory
        .orders
        .values()
        .max()
        .copied()
        .unwrap_or_default()
        .saturating_add(1);
    let mut decisions: Vec<_> = responses
        .iter()
        .filter_map(|response| {
            let remember = *requests.get(response.request_id.as_str())?;
            let settlement = audit
                .settlements
                .iter()
                .find(|entry| entry.request_id == response.request_id);
            let outcome = match settlement.map(|entry| entry.outcome) {
                Some(ApprovalSettlementOutcome::Allowed) => RememberedApprovalOutcome::Accepted,
                Some(ApprovalSettlementOutcome::Cancelled) => RememberedApprovalOutcome::Declined,
                None => match response.option_id.as_deref() {
                    Some("approve") => RememberedApprovalOutcome::Accepted,
                    Some("cancel" | "deny") => RememberedApprovalOutcome::Declined,
                    _ => return None,
                },
            };
            let order = settlement
                .and_then(|entry| entry.response_order)
                .unwrap_or(fallback_order);
            Some((order, outcome, response.request_id.clone(), remember))
        })
        .collect();
    decisions.sort_by_key(|(order, outcome, _, _)| {
        (*order, *outcome == RememberedApprovalOutcome::Declined)
    });
    for (order, outcome, request_id, remember) in decisions {
        let previous_order = memory.orders.get(&remember.key).copied();
        if previous_order.is_some_and(|previous| previous > order)
            || (previous_order == Some(order)
                && memory
                    .remembered
                    .get(&remember.key)
                    .is_some_and(|entry| entry.outcome == RememberedApprovalOutcome::Declined)
                && outcome == RememberedApprovalOutcome::Accepted)
        {
            continue;
        }
        memory.orders.insert(remember.key.clone(), order);
        memory.remembered.insert(
            remember.key.clone(),
            RememberedApproval {
                outcome,
                request_id,
                state: remember.state.clone(),
            },
        );
    }
    session.with_state_entry(
        APPROVAL_MEMORY_KEY,
        serde_json::to_value(memory).expect("approval memory serializes"),
    )
}

#[cfg(test)]
#[path = "approval_memory_tests.rs"]
mod tests;
