//! Current receiving-call selection from retained native coordination and owner records.
use super::{
    PENDING_COORDINATION_BATCH_KEY, PendingCoordinationBatch, get_pending_coordination_batch,
};
use crate::handles::store::{AgentHandle, get_agent_handle_store};
use crate::types::SessionStateMap;
use crate::{HarnessError, HarnessResult};
fn invalid() -> HarnessError {
    HarnessError::message("The receiving call ownership could not be confirmed.")
}
fn contains(batch: &PendingCoordinationBatch, id: &str) -> bool {
    batch.tasks.iter().any(|call| call.call_id == id)
        || batch.runtime_actions.iter().any(|call| call.call_id == id)
}
/// Selects an open original call or its retained workflow-owned child invocation.
/// This controls waiting/epilogue selection; it never authorizes a callback or input answer.
pub fn is_pending_receiving_call(
    state: Option<&SessionStateMap>,
    turn_id: &str,
    sequence: u64,
    call_id: &str,
) -> HarnessResult<bool> {
    if turn_id.is_empty() {
        return Ok(false);
    }
    let Some(batch) = get_pending_coordination_batch(state) else {
        if state.is_some_and(|state| state.contains_key(PENDING_COORDINATION_BATCH_KEY)) {
            return Err(invalid());
        }
        return Ok(false);
    };
    if batch.event.turn_id != turn_id || batch.event.sequence != sequence {
        return Ok(false);
    }
    if contains(&batch, call_id) {
        return Ok(true);
    }
    let Some(handles) = get_agent_handle_store(state).map_err(|_| invalid())? else {
        return Ok(false);
    };
    let runs =
        adam_tasks::workflow_tool_runs::get_blocking_workflow_tool_runs(state, Some(turn_id))
            .map_err(|_| invalid())?;
    Ok(handles.handles.iter().any(|handle|matches!(handle,AgentHandle::Claimed {call_id:Some(invocation),owner_id,..}
        if invocation==call_id&&runs.iter().any(|run|run.address.run_id==*owner_id&&run.origin.step_index==batch.event.step_index&&contains(&batch,&run.call_id)))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordination::{PendingCoordinationEventMetadata, set_pending_coordination_batch};
    use crate::handles::store::{AgentAddress, AgentIdentity, write_handles};
    use crate::types::HarnessSession;
    use adam_tasks::workflow_tool_runs::{
        BlockingWorkflowToolRun, WorkflowToolRunAddress, WorkflowToolRunOrigin,
        register_workflow_tool_run,
    };
    use serde_json::json;
    fn retained(owner: &str, origin: &str, step: u64, pending: &str) -> HarnessSession {
        let call = serde_json::from_value(json!({"callId":pending,"toolName":"nested","input":{}}))
            .unwrap();
        let session = set_pending_coordination_batch(
            vec![call],
            Vec::new(),
            PendingCoordinationEventMetadata {
                sequence: 4,
                step_index: 2,
                turn_id: "turn".into(),
            },
            None,
            Vec::new(),
            &HarnessSession::default(),
        )
        .unwrap();
        let session = write_handles(
            &session,
            vec![AgentHandle::Claimed {
                identity: AgentIdentity {
                    id: "child-id".into(),
                    name: "child".into(),
                    node_id: "root".into(),
                },
                operation_id: "native-operation".into(),
                call_id: Some("nested-invocation".into()),
                address: AgentAddress::Local {
                    session_id: "child-session".into(),
                    continuation_token: "child-hook".into(),
                },
                owner_id: owner.into(),
            }],
        )
        .unwrap();
        let state = register_workflow_tool_run(
            session.state.as_ref(),
            BlockingWorkflowToolRun {
                call_id: "receiving".into(),
                tool_name: "nested".into(),
                origin: WorkflowToolRunOrigin {
                    turn_id: origin.into(),
                    step_index: step,
                    extra: Default::default(),
                },
                address: WorkflowToolRunAddress {
                    run_id: "workflow-owner".into(),
                    hook_token: "workflow-hook".into(),
                    extra: Default::default(),
                },
                extra: Default::default(),
            }
            .into(),
        )
        .unwrap();
        HarnessSession { state, ..session }
    }
    #[test]
    fn receiving_call_follows_only_the_exact_retained_workflow_owner() {
        let session = retained("workflow-owner", "turn", 2, "receiving");
        assert!(is_pending_receiving_call(session.state.as_ref(), "turn", 4, "receiving").unwrap());
        assert!(
            is_pending_receiving_call(session.state.as_ref(), "turn", 4, "nested-invocation")
                .unwrap()
        );
        assert!(
            !is_pending_receiving_call(
                session.state.as_ref(),
                "turn",
                4,
                "receiving:unrecorded-suffix"
            )
            .unwrap()
        );
        assert!(
            !is_pending_receiving_call(session.state.as_ref(), "turn", 5, "nested-invocation")
                .unwrap()
        );
        assert!(
            !is_pending_receiving_call(session.state.as_ref(), "other", 4, "nested-invocation")
                .unwrap()
        );
        for session in [
            retained("other-owner", "turn", 2, "receiving"),
            retained("workflow-owner", "other-turn", 2, "receiving"),
            retained("workflow-owner", "turn", 3, "receiving"),
            retained("workflow-owner", "turn", 2, "other-call"),
        ] {
            assert!(
                !is_pending_receiving_call(session.state.as_ref(), "turn", 4, "nested-invocation")
                    .unwrap()
            );
        }
    }
    #[test]
    fn receiving_call_refuses_corrupt_private_handles_and_workflow_registry() {
        let session = retained("workflow-owner", "turn", 2, "receiving");
        let corrupt = session.with_state_entry(
            crate::handles::store::AGENT_HANDLES_STATE_KEY,
            json!({"version":1,"handles":"invalid"}),
        );
        assert!(
            is_pending_receiving_call(corrupt.state.as_ref(), "turn", 4, "nested-invocation")
                .is_err()
        );
        let corrupt = session.with_state_entry(
            adam_tasks::workflow_tool_runs::WORKFLOW_TOOL_RUNS_STATE_KEY,
            json!({"version":3,"runs":[{}]}),
        );
        assert!(
            is_pending_receiving_call(corrupt.state.as_ref(), "turn", 4, "nested-invocation")
                .is_err()
        );
    }
}
