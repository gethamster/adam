//! A claimed local child forwards only an authorization admitted by its actual native owner.
use super::delivery_state::{
    DeliveryState, SourceDetail, invalid, relay_owner_turn, verify_completed,
};
use super::workflow_authorizations::{Owner, completed, coordinates, owned_input};
use crate::durable_session_store::DurableSessionState;
use crate::error::{SessionError, SessionResult};
use adam_harness::handles::query::read_agent_handles;
use adam_harness::handles::store::AgentHandle;
use adam_protocol::{
    JsonValue, SubagentAuthorizationEvent, SubagentAuthorizationEventHookPayload,
    WorkflowToolExecution, WorkflowToolRequest, WorkflowToolRunRequestMessage,
};
use adam_workflow::store::SessionJournalRecord;
use adam_workflow::{StepCtx, StepStatus, WorkflowCtx};

async fn observe(
    step: &StepCtx,
    parent: &DurableSessionState,
    message: &WorkflowToolRunRequestMessage,
) -> SessionResult<Option<JsonValue>> {
    let WorkflowToolRequest::Authorization { event } = &message.request else {
        return Ok(Some(serde_json::json!({"kind":"legacy"})));
    };
    if parent.session_id != step.run_id {
        return Ok(None);
    }
    let state = DeliveryState::load(step.engine.store(), &step.run_id)
        .await?
        .ok_or_else(|| invalid())?;
    let Some(input) = owned_input(&state, &message.from.call_id)? else {
        // Framework-owned calls keep their existing path only for the actually recorded
        // parent body. A copied caller cannot select legacy handling for a known child.
        let recorded = adam_tasks::workflow_tool_runs::find_blocking_workflow_tool_run(
            parent.session_state(),
            &message.from.call_id,
            Some(&message.from.turn_id),
        )
        .map_err(|e| SessionError::message(e.to_string()))?;
        if !recorded.is_some_and(|r| {
            r.address.run_id == message.from.run_id
                && r.tool_name == message.from.tool_name
                && r.origin.step_index == message.from.step_index
        }) {
            return Ok(None);
        }
        let run = step.engine.store().get_run(&message.from.run_id).await?;
        let original: crate::tools::workflow::WorkflowToolRunInput =
            serde_json::from_value(run.input)?;
        if run.workflow_name != crate::tools::workflow::start::workflow_tool_run_workflow_id()
            || original.session.id != parent.session_id
            || crate::tools::workflow::body::create_workflow_body_ref(
                &original,
                &message.from.run_id,
            ) != message.from
        {
            return Ok(None);
        }
        return Ok(Some(serde_json::json!({"kind":"legacy"})));
    };
    let Some((attempt, ..)) = coordinates(&event.event) else {
        return Ok(None);
    };
    let expected =
        crate::tools::workflow::body::create_workflow_body_ref(&input, &message.from.run_id);
    let recorded = adam_tasks::workflow_tool_runs::find_blocking_workflow_tool_run(
        parent.session_state(),
        &input.call_id,
        Some(&expected.turn_id),
    )
    .map_err(|e| SessionError::message(e.to_string()))?;
    if parent.session_id != step.run_id
        || message.from != expected
        || message.input_source.is_some()
        || message.request_owner.is_some()
        || message.request_coordinates.is_some()
        || event.input_source.is_some()
        || input.execution != WorkflowToolExecution::Blocking
        || input.task_id.is_some()
        || !recorded.is_some_and(|r| {
            r.address.run_id == expected.run_id && r.tool_name == expected.tool_name
        })
    {
        return Ok(None);
    }
    let declared = serde_json::to_value(&input)?;
    let starts: Vec<_> = state
        .steps
        .iter()
        .filter(|s| {
            s.step_name == "startWorkflowToolRun"
                && s.status == StepStatus::Completed
                && s.input == declared
                && s.output.as_ref() == Some(&serde_json::json!(expected.run_id))
        })
        .collect();
    let [start] = starts.as_slice() else {
        return Ok(None);
    };
    let start = completed(&state, &start.step_id)?;
    let root = step.engine.store().get_run(&expected.run_id).await?;
    if root.workflow_name != crate::tools::workflow::start::workflow_tool_run_workflow_id()
        || root.input != declared
    {
        return Ok(None);
    }
    let handles = read_agent_handles(parent.session_state());
    let matching: Vec<_> = handles
        .iter()
        .filter_map(|h| match h {
            AgentHandle::Claimed {
                identity,
                call_id: Some(call),
                owner_id,
                address,
                ..
            } if call == &event.call_id
                && identity.name == event.subagent_name
                && owner_id == &expected.run_id
                && address.session_id() == event.child_session_id =>
            {
                Some(address)
            }
            _ => None,
        })
        .collect();
    let [address] = matching.as_slice() else {
        return Ok(None);
    };
    // Remote contracts keep their existing owning path; they cannot acquire this local proof.
    if address.is_remote() {
        return Ok(Some(serde_json::json!({"kind":"legacy"})));
    }
    if event.child_session_id == step.run_id {
        return Ok(None);
    }
    let run = step.engine.store().get_run(&event.child_session_id).await?;
    let cut = run.event_count;
    if run.workflow_name != adam_protocol::stable_workflow_names::workflow_entry_workflow_id()
        || (run.status.is_terminal()
            && matches!(
                event.event,
                SubagentAuthorizationEvent::AuthorizationRequired(_)
            ))
    {
        return Ok(None);
    }
    let Some(child) = DeliveryState::load(step.engine.store(), &event.child_session_id).await?
    else {
        return Ok(None);
    };
    let mut admissions = Vec::new();
    for s in &child.steps {
        if s.step_name != "admitNativeWorkflowAuthorization" || s.status != StepStatus::Completed {
            continue;
        }
        let Some(value) = s.output.as_ref().filter(|v| v["kind"] == "admitted") else {
            continue;
        };
        let native: SubagentAuthorizationEventHookPayload =
            serde_json::from_value(value["hookPayload"].clone())?;
        if native.event == event.event {
            admissions.push(s);
        }
    }
    let [admission] = admissions.as_slice() else {
        return Ok(None);
    };
    let admission = completed(&child, &admission.step_id)?;
    let events = child
        .events
        .iter()
        .filter(|e| e.slot <= cut)
        .cloned()
        .collect::<Vec<_>>();
    verify_completed(&event.child_session_id, &admission, &child.steps, &events)?;
    let native_owner: Owner = serde_json::from_value(admission.output["owner"].clone())?;
    if matches!(
        event.event,
        SubagentAuthorizationEvent::AuthorizationRequired(_)
    ) {
        if child
            .terminal
            .interactions
            .iter()
            .any(|i| i.interaction_id == attempt && i.settled)
        {
            return Ok(None);
        }
        for record in child.records.iter() {
            if let SessionJournalRecord::Publication(record) = record
                && matches!(&child.source_binding(record)?.detail, SourceDetail::WorkflowEnded { call_id } if call_id == &native_owner.call_id)
            {
                return Ok(None);
            }
        }
        for s in &child.steps {
            if s.step_name == "admitNativeWorkflowAuthorization"
                && s.status == StepStatus::Completed
                && let Some(value) = s.output.as_ref().filter(|v| {
                    v["kind"] == "admitted"
                        && v["attemptId"] == attempt
                        && v["owner"] == admission.output["owner"]
                })
            {
                let native: SubagentAuthorizationEventHookPayload =
                    serde_json::from_value(value["hookPayload"].clone())?;
                if matches!(
                    native.event,
                    SubagentAuthorizationEvent::AuthorizationCompleted(_)
                ) {
                    completed(&child, &s.step_id)?;
                    return Ok(None);
                }
            }
        }
    }
    let turn = relay_owner_turn(&state, &expected.turn_id)?.ok_or_else(|| invalid())?;
    if !state
        .terminal
        .turns
        .iter()
        .any(|t| t.turn_id == turn && !t.settled)
    {
        return Ok(None);
    }
    Ok(Some(
        serde_json::json!({"kind":"admitted","hookPayload":event,
        "owner":Owner { call_id:input.call_id, turn_id:turn },"startSource":start,
        "childSessionId":event.child_session_id,"childCut":cut,"childAdmission":admission}),
    ))
}

/// None retains the existing nonlocal/other-owner path, never a local current introduction.
pub(crate) async fn admit(
    workflow: &WorkflowCtx,
    parent: &DurableSessionState,
    message: &WorkflowToolRunRequestMessage,
) -> SessionResult<Option<bool>> {
    let WorkflowToolRequest::Authorization { event } = &message.request else {
        return Ok(None);
    };
    if event.child_session_id == message.from.run_id
        || message.from.task_id.is_some()
        || message.from.execution != WorkflowToolExecution::Blocking
        || !matches!(
            event.event,
            SubagentAuthorizationEvent::AuthorizationRequired(_)
                | SubagentAuthorizationEvent::AuthorizationCompleted(_)
        )
    {
        return Ok(None);
    }
    let output = workflow
        .step(
            "admitNativeNestedWorkflowAuthorization",
            serde_json::json!({"parentState":parent,"message":message}),
            |step, input| async move {
                let result = async {
                    let parent: DurableSessionState =
                        serde_json::from_value(input["parentState"].clone())?;
                    let message: WorkflowToolRunRequestMessage =
                        serde_json::from_value(input["message"].clone())?;
                    Ok(observe(&step, &parent, &message)
                        .await?
                        .unwrap_or_else(|| serde_json::json!({"kind":"refused"})))
                }
                .await;
                result.map_err(super::delivery_publication::step_error)
            },
        )
        .await?;
    Ok(match output["kind"].as_str() {
        Some("legacy") => None,
        Some("admitted") => Some(true),
        Some("refused") => Some(false),
        _ => return Err(invalid()),
    })
}
