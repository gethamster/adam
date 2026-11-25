//! Eligibility for effect-free withdrawal from a native failed-attempt question checkpoint.
use crate::error::{SessionError, SessionResult};
use adam_harness::pending_input_batches::{
    LEGACY_PENDING_INPUT_BATCH_KEY, PENDING_INPUT_BATCHES_KEY, PendingInputBatch,
};
use adam_harness::types::HarnessSession;
use std::collections::BTreeSet;

pub(super) fn verify(
    session: &HarnessSession,
    emission: &adam_context::emission_state::HarnessEmissionState,
    run: &str,
    requester: Option<&adam_protocol::SessionAuthContext>,
) -> SessionResult<()> {
    let refused = || SessionError::UnsupportedCheckpoint;
    if session
        .state_value(LEGACY_PENDING_INPUT_BATCH_KEY)
        .is_some()
        || session
            .state_value(adam_harness::proxy_input_requests::PROXY_INPUT_REQUESTS_KEY)
            .is_some()
        || session
            .state_value(adam_harness::coordination::PENDING_COORDINATION_BATCH_KEY)
            .is_some()
        || !adam_tasks::workflow_tool_runs::get_workflow_tool_runs(session.state.as_ref())
            .map_err(|_| refused())?
            .is_empty()
    {
        return Err(refused());
    }
    if let Some(handles) =
        adam_harness::handles::store::get_agent_handle_store(session.state.as_ref())?
        && handles.handles.iter().any(|handle| {
            !matches!(
                handle,
                adam_harness::handles::store::AgentHandle::Available { .. }
                    | adam_harness::handles::store::AgentHandle::Parked { .. }
            )
        })
    {
        return Err(refused());
    }
    let raw = session
        .state_value(PENDING_INPUT_BATCHES_KEY)
        .ok_or_else(refused)?;
    let batches: Vec<PendingInputBatch> =
        serde_json::from_value(raw.clone()).map_err(|_| refused())?;
    // Only the current native writer's complete shape is eligible. Unknown or historical
    // fields cannot disappear through a tolerant decode and supply cancellation authority.
    if batches.is_empty() || serde_json::to_value(&batches)? != *raw {
        return Err(refused());
    }
    let mut ids = BTreeSet::new();
    for batch in &batches {
        let event = batch.event.as_ref().ok_or_else(refused)?;
        if event.turn_id != emission.turn_id
            || batch.requester.as_ref() != requester
            || event.sequence != emission.sequence
            || event.step_index > emission.step_index
            || batch.requests.is_empty()
            || !batch.workflow_calls.is_empty()
            || !batch.turn_tools.is_empty()
            || !batch.approval_memory.is_empty()
        {
            return Err(refused());
        }
        for request in &batch.requests {
            if request.kind != adam_protocol::InputRequestKind::Question
                || !ids.insert(request.request_id.clone())
            {
                return Err(refused());
            }
        }
    }
    let held = adam_harness::prompt_selection::question_scope_for_turn(session, &emission.turn_id)?
        .ok_or_else(refused)?;
    if held.request_ids.into_iter().collect::<BTreeSet<_>>() != ids
        || !crate::session::held_request_admission::request_owners_verified(
            session,
            &held.owners,
            run,
        )
    {
        return Err(refused());
    }
    Ok(())
}
