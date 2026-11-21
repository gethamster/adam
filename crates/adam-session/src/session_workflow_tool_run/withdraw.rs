//! Settles the questions a recorded workflow or task leaves open when it ends.

use adam_harness::handles::store::{AgentHandle, get_agent_handle_store};
use adam_harness::proxy_input_requests::{
    ProxyInputRequest, get_proxy_input_requests, proxy_input_request_replacement_events,
    retire_proxy_input_requests,
};
use adam_harness::types::HarnessSession;
use adam_protocol::InputRequestKind;

use crate::child_session_runtime::{ChildSessionRuntime, SessionStateTransition};
use crate::durable_session_store::{read_durable_session, replace_durable_session_snapshot};
use crate::error::{SessionError, SessionResult};
use crate::session::state_cursor::SessionStateCursor;

fn owns_question(
    route: &ProxyInputRequest,
    run_id: &str,
    task_id: Option<&str>,
    handles: &[AgentHandle],
) -> bool {
    if route.kind != InputRequestKind::Question {
        return false;
    }
    if let Some(task_id) = task_id {
        return route.task_id.as_deref() == Some(task_id);
    }
    if route.task_id.is_some() {
        return false;
    }
    if route
        .answer_hook
        .as_ref()
        .is_some_and(|hook| hook.run_id == run_id)
    {
        return true;
    }
    let Some(source) = route
        .input_source
        .as_ref()
        .and_then(|source| serde_json::from_str::<(String, String, Option<String>)>(source).ok())
    else {
        return false;
    };
    if source.0 != "workflow-tool" || source.1 != run_id {
        return false;
    }
    let Some(owner) = &route.request_owner else {
        return false;
    };
    // The namespace correlates an admitted request; the recorded run or its retained child
    // claim supplies ownership. An arbitrary source string cannot withdraw another child.
    owner.child_session_id == run_id
        || handles.iter().any(|handle| {
            matches!(handle, AgentHandle::Claimed {
                owner_id, call_id: Some(call_id), address, ..
            } if owner_id == run_id && call_id == &owner.call_id
                && address.session_id() == owner.child_session_id)
        })
}

/// Call only after accepting the exact recorded run's outcome, before releasing its claims.
pub(super) async fn withdraw_finished_run_questions(
    cursor: &mut SessionStateCursor,
    children: &dyn ChildSessionRuntime,
    run_id: &str,
    task_id: Option<&str>,
) -> SessionResult<()> {
    let state = cursor.session_state().session_state();
    let handles = get_agent_handle_store(state)
        .map_err(|error| SessionError::message(error.to_string()))?
        .map(|store| store.handles)
        .unwrap_or_default();
    let ids: Vec<_> = get_proxy_input_requests(state)
        .into_iter()
        .filter(|(_, route)| owns_question(route, run_id, task_id, &handles))
        .map(|(id, _)| id)
        .collect();
    if ids.is_empty() {
        return Ok(());
    }
    let durable = read_durable_session(cursor.session_state())?;
    let session = HarnessSession {
        session_id: durable.session_id,
        state: durable.state,
        ..Default::default()
    };
    // Historical routes without recorded display provenance can be retired but cannot mint
    // a new stream fact. A present, malformed provenance record refuses the settlement.
    let published_ids = ids.iter().try_fold(Vec::new(), |mut found, id| {
        if adam_harness::clear_context::verified_proxy_event_if_recorded(
            session.state.as_ref(),
            id,
        )?
        .is_some()
        {
            found.push(id.clone());
        }
        Ok::<_, adam_harness::HarnessError>(found)
    })?;
    let events = proxy_input_request_replacement_events(&session, &published_ids)?;
    for event in events {
        let published = cursor
            .emit_finished_run_question_step(children, event)
            .await?;
        cursor.apply(&published).await?;
    }
    // Retire only after the journaled channel publication. Replay adopts completed steps;
    // a failed or uncertain publication leaves the routes available for reconciliation.
    let durable = read_durable_session(cursor.session_state())?;
    let current = HarnessSession {
        session_id: durable.session_id.clone(),
        state: durable.state.clone(),
        ..Default::default()
    };
    let retired = retire_proxy_input_requests(&current, &ids);
    let next = replace_durable_session_snapshot(
        cursor.session_state(),
        &crate::durable_session_store::DurableSession {
            state: retired.state,
            ..durable
        },
    );
    cursor
        .apply(&SessionStateTransition {
            serialized_context: None,
            session_state: Some(next),
        })
        .await
}
