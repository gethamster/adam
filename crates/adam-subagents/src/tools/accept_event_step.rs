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
        SubagentAuthorizationEvent::InputResolved(data) => &data.turn_id,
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
    use adam_harness::handles::store::{
        AgentAddress, AgentHandleStore, AgentIdentity, set_agent_handle_store,
    };
    use adam_protocol::{
        AuthorizationRequiredData, SubagentAuthorizationEventHookPayload,
        TaskAuthorizationEventDelivery, TaskMetadata, TaskResultOutput, TaskView, TaskViewState,
    };
    use adam_tasks::WorkflowToolRun;
    use adam_tasks::workflow_tool_runs::{
        BackgroundWorkflowToolRun, TaskAgentDispatchContext, WorkflowTaskPayload,
        WorkflowToolRunAddress, WorkflowToolRunOrigin, record_workflow_task_view,
        register_workflow_tool_run,
    };

    fn delivery(
        kind: &str,
        child_session_id: &str,
        turn_id: &str,
    ) -> TaskAuthorizationEventDelivery {
        TaskAuthorizationEventDelivery {
            answer_receipts: Vec::new(),
            hook_payload: SubagentAuthorizationEventHookPayload {
                input_source: None,
                call_id: "call-1".into(),
                child_session_id: child_session_id.into(),
                event: SubagentAuthorizationEvent::AuthorizationRequired(
                    AuthorizationRequiredData {
                        principal_identity: None,
                        principal_id: None,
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

    // -----------------------------------------------------------------------------------------
    // eve's shared `taskIndex` fixture: one background task, `task-1`, owning the `export` tool
    // run at `turnId: "turn-1"` / `runId: "task-run"`.
    // -----------------------------------------------------------------------------------------

    fn task_1() -> BackgroundWorkflowToolRun {
        BackgroundWorkflowToolRun {
            call_id: "task-1".into(),
            tool_name: "export".into(),
            origin: WorkflowToolRunOrigin {
                extra: Default::default(),
                turn_id: "turn-1".into(),
                step_index: 0,
            },
            address: WorkflowToolRunAddress {
                extra: Default::default(),
                run_id: "task-run".into(),
                hook_token: "task-token".into(),
            },
            task: WorkflowTaskPayload::new(
                "task-1",
                TaskMetadata {
                    kind: "tool".into(),
                    name: "export".into(),
                    extra: Default::default(),
                },
                TaskAgentDispatchContext::anonymous(),
            ),
            extra: Default::default(),
        }
    }

    fn session_state(handles: Vec<AgentHandle>) -> Option<SessionStateMap> {
        let state = if handles.is_empty() {
            None
        } else {
            Some(
                set_agent_handle_store(
                    None,
                    &AgentHandleStore {
                        handles,
                        extra: adam_protocol::JsonObject::new(),
                    },
                )
                .expect("handle store"),
            )
        };
        register_workflow_tool_run(state.as_ref(), WorkflowToolRun::Background(task_1()))
            .expect("registers the task")
    }

    fn authorization_event(turn_id: &str) -> SubagentAuthorizationEvent {
        SubagentAuthorizationEvent::AuthorizationRequired(AuthorizationRequiredData {
            principal_identity: None,
            principal_id: None,
            attempt_id: None,
            authorization: None,
            candidate_id: None,
            description: "Authorize Linear".into(),
            name: "linear".into(),
            sequence: 1,
            step_index: 2,
            turn_id: turn_id.into(),
            webhook_url: None,
        })
    }

    fn authorization_delivery(
        subagent_name: &str,
        child_session_id: &str,
        turn_id: &str,
    ) -> TaskAuthorizationEventDelivery {
        TaskAuthorizationEventDelivery {
            answer_receipts: Vec::new(),
            hook_payload: SubagentAuthorizationEventHookPayload {
                input_source: None,
                call_id: "call-1".into(),
                child_session_id: child_session_id.into(),
                event: authorization_event(turn_id),
                kind: Default::default(),
                subagent_name: subagent_name.into(),
            },
            task_id: "task-1".into(),
        }
    }

    fn claimed_research_handle() -> AgentHandle {
        AgentHandle::Claimed {
            identity: AgentIdentity {
                id: "agent-1".into(),
                name: "research".into(),
                node_id: "node-1".into(),
            },
            operation_id: "operation-1".into(),
            call_id: None,
            address: AgentAddress::Remote {
                session_id: "child-1".into(),
                url: "https://remote.example".into(),
                callback_base_url: "https://parent.example".into(),
                credential_resolver: None,
            },
            owner_id: "task-1".into(),
        }
    }

    /// eve: "accepts an authorization event from the task's claimed child agent".
    #[test]
    fn accepts_an_authorization_event_from_the_tasks_claimed_child_agent() {
        let state = session_state(vec![claimed_research_handle()]);
        assert!(accept_task_authorization_event(
            &authorization_delivery("research", "child-1", "turn-child"),
            state.as_ref()
        ));
    }

    /// eve: "accepts the owning workflow tool's event without an agent handle".
    #[test]
    fn accepts_the_owning_workflow_tools_event_without_an_agent_handle() {
        let state = session_state(vec![]);
        assert!(accept_task_authorization_event(
            &authorization_delivery("export", "task-run", "turn-1"),
            state.as_ref()
        ));
        assert!(!accept_task_authorization_event(
            &authorization_delivery("export", "different-run", "turn-1"),
            state.as_ref()
        ));
    }

    /// eve: "accepts the first authorization event while the task child start is still
    /// reserved".
    #[test]
    fn accepts_the_first_authorization_event_while_the_task_child_start_is_still_reserved() {
        let state = session_state(vec![AgentHandle::Reserved {
            identity: AgentIdentity {
                id: "agent-1".into(),
                name: "research".into(),
                node_id: "node-1".into(),
            },
            operation_id: "operation-1".into(),
            call_id: None,
            owner_id: "task-1".into(),
        }]);
        assert!(accept_task_authorization_event(
            &authorization_delivery("research", "child-1", "turn-child"),
            state.as_ref()
        ));
    }

    /// eve: "rejects an authorization event from a child session not claimed by the task".
    #[test]
    fn rejects_an_authorization_event_from_a_child_session_not_claimed_by_the_task() {
        let state = session_state(vec![claimed_research_handle()]);
        assert!(!accept_task_authorization_event(
            &authorization_delivery("research", "other-child", "turn-child"),
            state.as_ref()
        ));
    }

    /// eve: "rejects an authorization event once the task is terminal".
    #[test]
    fn rejects_an_authorization_event_once_the_task_is_terminal() {
        let state = session_state(vec![claimed_research_handle()]);
        let state = record_workflow_task_view(
            state.as_ref(),
            &TaskView {
                task_id: "task-1".into(),
                metadata: TaskMetadata {
                    kind: "tool".into(),
                    name: "export".into(),
                    extra: Default::default(),
                },
                usage: None,
                state: TaskViewState::Completed {
                    last_output: TaskResultOutput {
                        output_type: Default::default(),
                        data: serde_json::json!("done"),
                    },
                },
            },
        )
        .expect("records the terminal view");
        assert!(!accept_task_authorization_event(
            &authorization_delivery("research", "child-1", "turn-child"),
            state.as_ref()
        ));
    }
}
