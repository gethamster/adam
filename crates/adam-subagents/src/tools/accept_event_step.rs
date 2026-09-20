//! Accepting authorization events from a workflow task or an agent it owns
//! (`execution/tools/subagent/accept-event-step.ts`).

use adam_harness::handles::query::read_agent_handles;
use adam_harness::handles::store::AgentHandle;
use adam_harness::types::SessionStateMap;
use adam_protocol::{SubagentAuthorizationEvent, TaskAuthorizationEventDelivery};
use adam_tasks::workflow_tool_runs::{find_background_workflow_tool_run, read_workflow_task_view};

/// The `turnId` an authorization event was raised under.
fn event_turn_id(event: &SubagentAuthorizationEvent) -> &str {
    match event {
        SubagentAuthorizationEvent::ApprovalCandidate(data) => &data.turn_id,
        SubagentAuthorizationEvent::ApprovalSettled(data) => &data.turn_id,
        SubagentAuthorizationEvent::AuthorizationRequired(data) => &data.turn_id,
        SubagentAuthorizationEvent::AuthorizationCompleted(data) => &data.turn_id,
    }
}

/// Accepts authorization events from the workflow task itself or an agent it owns.
pub fn accept_task_authorization_event(
    delivery: &TaskAuthorizationEventDelivery,
    state: Option<&SessionStateMap>,
) -> bool {
    let payload = &delivery.hook_payload;
    let Ok(Some(entry)) = find_background_workflow_tool_run(state, &delivery.task_id) else {
        return false;
    };

    // A workflow tool can request authorization without invoking a child agent. It has no agent
    // handle, so bind its sender to the recorded task run, tool and launching turn before
    // accepting the event.
    if entry.task.metadata.kind == "tool"
        && entry.address.run_id == payload.child_session_id
        && entry.task.metadata.name == payload.subagent_name
        && entry.origin.turn_id == event_turn_id(&payload.event)
    {
        let view = read_workflow_task_view(&entry.task).ok().flatten();
        // Completion can arrive after the body has returned; its sign-in UI must still close.
        return matches!(
            payload.event,
            SubagentAuthorizationEvent::AuthorizationCompleted(_)
        ) || view.is_none();
    }

    let handles = read_agent_handles(state);
    let claimed = handles.iter().any(|handle| {
        matches!(
            handle,
            AgentHandle::Claimed { owner_id, identity, address, .. }
                if owner_id == &delivery.task_id
                    && identity.name == payload.subagent_name
                    && address.session_id() == payload.child_session_id
        )
    });
    // A just-started task child can emit authorization before the parent session has processed
    // the matching confirm command. Accept only an unambiguous reservation; confirmed children
    // still bind by child session id.
    let reserved = handles
        .iter()
        .filter(|handle| {
            matches!(
                handle,
                AgentHandle::Reserved { owner_id, identity, .. }
                    if owner_id == &delivery.task_id && identity.name == payload.subagent_name
            )
        })
        .count();
    if !claimed && reserved != 1 {
        return false;
    }

    read_workflow_task_view(&entry.task)
        .ok()
        .flatten()
        .is_none()
}

#[cfg(test)]
mod tests {
    //! Port of `execution/tools/subagent/accept-event-step.test.ts`.

    use super::*;
    use adam_protocol::{
        AuthorizationRequiredData, SubagentAuthorizationEventHookPayload,
        TaskAuthorizationEventDelivery,
    };

    fn delivery(
        kind: &str,
        child_session_id: &str,
        turn_id: &str,
    ) -> TaskAuthorizationEventDelivery {
        TaskAuthorizationEventDelivery {
            hook_payload: SubagentAuthorizationEventHookPayload {
                call_id: "call-1".into(),
                child_session_id: child_session_id.into(),
                event: SubagentAuthorizationEvent::AuthorizationRequired(
                    AuthorizationRequiredData {
                        attempt_id: None,
                        authorization: None,
                        candidate_id: None,
                        description: "sign in".into(),
                        name: kind.into(),
                        sequence: 0,
                        step_index: 0,
                        turn_id: turn_id.into(),
                        webhook_url: None,
                    },
                ),
                kind: Default::default(),
                subagent_name: "writer".into(),
            },
            task_id: "task_1".into(),
        }
    }

    #[test]
    fn an_event_for_an_unknown_task_is_refused() {
        assert!(!accept_task_authorization_event(
            &delivery("writer", "child-1", "turn-1"),
            None
        ));
    }
}
