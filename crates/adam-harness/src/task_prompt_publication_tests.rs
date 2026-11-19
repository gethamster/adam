use super::*;
use crate::coordination::{
    CoordinationOutcome, PendingCoordinationEventMetadata, resolve_pending_coordination,
    set_pending_coordination_batch,
};
use crate::pending_input_batches::{PendingInputBatchEvent, append_pending_input_batch};
use crate::types::StepInput;
use adam_protocol::{InputRequest, ToolCallActionRequest, WorkflowTaskRequest};
use serde_json::json;
use std::sync::Arc;

fn pending() -> HarnessSession {
    let session=HarnessSession{session_id:"parent".into(),..Default::default()}.with_state_entry(
        crate::handles::store::AGENT_HANDLES_STATE_KEY,json!({"handles":[{
            "address":{"kind":"agent/local","continuationToken":"child-token","sessionId":"child"},
            "identity":{"id":"agent-worker","name":"worker","nodeId":"worker"},
            "operation":{"kind":"start","id":"operation","callId":"task","parentTurnId":"turn_3"},"phase":"running"
        }]}));
    let session = set_pending_coordination_batch(
        vec![ToolCallActionRequest {
            call_id: "runtime".into(),
            parent_call_id: None,
            kind: Default::default(),
            tool_name: "task_cancel".into(),
            input: Default::default(),
        }],
        vec![WorkflowTaskRequest {
            admission: None,
            call_id: "task".into(),
            execute_input: None,
            input: Default::default(),
            kind: Default::default(),
            node_id: None,
            tool_name: "worker".into(),
            workflow_id: "workflow//worker".into(),
        }],
        PendingCoordinationEventMetadata {
            sequence: 3,
            step_index: 0,
            turn_id: "turn_3".into(),
        },
        None,
        Vec::new(),
        &session,
    )
    .unwrap();
    let request:InputRequest=serde_json::from_value(json!({"requestId":"approval","kind":"tool-approval","prompt":"Approve?","allowFreeform":false,
        "options":[{"id":"approve","label":"Approve"}],"action":{"kind":"tool-call","callId":"guarded","toolName":"guarded","input":{}}})).unwrap();
    defer_current(&append_pending_input_batch(
        &session,
        Some(PendingInputBatchEvent {
            sequence: 3,
            step_index: 0,
            turn_id: "turn_3".into(),
        }),
        None,
        vec![request],
        None,
        Vec::new(),
    ))
    .unwrap()
}
fn result(call: &str) -> RuntimeActionResult {
    serde_json::from_value(json!({"kind":"subagent-result","origin":"child","callId":call,"subagentName":"worker","output":"done",
        "outcome":{"kind":"terminal","result":{"kind":"succeeded","output":"done"},
            "usageDelta":{"cacheReadTokens":0,"cacheWriteTokens":0,"inputTokens":0,"outputTokens":0}}})).unwrap()
}
fn input(result: RuntimeActionResult) -> StepInput {
    StepInput {
        runtime_action_results: Some(vec![result]),
        ..Default::default()
    }
}

#[tokio::test]
async fn actual_validated_task_subset_publishes_once_while_runtime_action_still_waits() {
    let events = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let out = events.clone();
    let emit: HarnessEmitFn = Arc::new(move |event, _| {
        out.lock().push(event);
        Box::pin(async { Ok(()) })
    });
    let session = pending();
    assert!(
        crate::prompt_selection::next_prompt_head(&session, &Default::default())
            .unwrap()
            .is_none()
    );
    let unknown =
        resolve_pending_coordination(Some(&emit), &session, Some(&input(result("foreign"))), None)
            .await
            .unwrap();
    assert_eq!(unknown.outcome, CoordinationOutcome::Unresolved);
    assert!(events.lock().is_empty());
    let reopened: HarnessSession =
        serde_json::from_value(serde_json::to_value(unknown.session).unwrap()).unwrap();
    let task_done =
        resolve_pending_coordination(Some(&emit), &reopened, Some(&input(result("task"))), None)
            .await
            .unwrap();
    assert_eq!(
        task_done.outcome,
        CoordinationOutcome::Unresolved,
        "runtime control still owns its wait"
    );
    assert!(crate::coordination::has_pending_coordination_batch(
        task_done.session.state.as_ref()
    ));
    assert_eq!(
        crate::prompt_selection::next_prompt_head(&task_done.session, &Default::default())
            .unwrap()
            .unwrap()
            .request()
            .request_id,
        "approval"
    );
    assert_eq!(
        events
            .lock()
            .iter()
            .filter(|e| matches!(e, StreamEventBody::InputRequested(_)))
            .count(),
        1
    );
    let repeated = resolve_pending_coordination(
        Some(&emit),
        &task_done.session,
        Some(&input(result("task"))),
        None,
    )
    .await
    .unwrap();
    assert_eq!(repeated.outcome, CoordinationOutcome::Unresolved);
    assert_eq!(
        events.lock().len(),
        1,
        "no synthetic action result or repeated prompt"
    );
}
#[tokio::test]
async fn malformed_or_replaced_dependency_never_becomes_ready_and_clear_retires_it() {
    let session = pending();
    let malformed = session.with_state_entry(KEY, json!({"invalid":true}));
    assert!(crate::prompt_selection::next_prompt_head(&malformed, &Default::default()).is_err());
    let mut foreign = session.clone();
    let mut coordination =
        crate::coordination::get_pending_coordination_batch(foreign.state.as_ref()).unwrap();
    coordination.tasks[0].call_id = "replacement".into();
    foreign = foreign.with_state_entry(
        PENDING_COORDINATION_BATCH_KEY,
        serde_json::to_value(coordination).unwrap(),
    );
    assert!(crate::prompt_selection::next_prompt_head(&foreign, &Default::default()).is_err());
    let cleared = crate::clear_context::withdraw_interactions(&session, None, 1)
        .await
        .unwrap();
    let cleared = crate::clear_context::retire_execution(&cleared).unwrap();
    assert!(cleared.state_value(KEY).is_none());
    assert!(
        crate::prompt_selection::next_prompt_head(&cleared, &Default::default())
            .unwrap()
            .is_none()
    );
    let late = resolve_pending_coordination(None, &cleared, Some(&input(result("task"))), None)
        .await
        .unwrap();
    assert_eq!(late.outcome, CoordinationOutcome::Continue);
    assert!(
        crate::prompt_selection::next_prompt_head(&late.session, &Default::default())
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn held_answer_is_owner_bound_once_only_and_preserves_unrelated_deferred_work() {
    use crate::pending_input_batches::{get_deferred_step_input, queue_deferred_step_input};
    use adam_protocol::AttributedInputResponse;

    let session = pending();
    let batch = current_coordination(&session).unwrap().unwrap();
    let session = observe_results(&session, &batch, &[result("task")]).unwrap();
    let session = publish_ready(&session, &batch, None).await.unwrap();
    let session = queue_deferred_step_input(
        &session,
        &StepInput {
            message: Some("unrelated queued follow-up".into()),
            context: Some(vec!["unrelated context".into()]),
            ..Default::default()
        },
    );
    let answer = AttributedInputResponse {
        auth: None,
        source_delivery_id: Some("original-source".into()),
        response: serde_json::from_value(json!({"requestId":"approval","optionId":"approve"}))
            .unwrap(),
    };
    let answer_input = StepInput {
        attributed_input_responses: Some(vec![answer.clone()]),
        ..Default::default()
    };
    let held = retain_answers(10, &session, &batch, Some(&answer_input)).unwrap();
    let held = retain_answers(10, &held, &batch, Some(&answer_input)).unwrap();
    let held: HarnessSession = serde_json::from_value(serde_json::to_value(held).unwrap()).unwrap();
    let audit = crate::approval_candidates::get_approval_audit_state(held.state.as_ref());
    assert_eq!(audit.active_candidates.len(), 1);
    assert!(
        audit.settlements.is_empty(),
        "intake never grants permission"
    );
    assert_eq!(
        get_deferred_step_input(&held)
            .unwrap()
            .attributed_input_responses
            .unwrap()
            .len(),
        1
    );

    let runtime = input(result("task"));
    let (taken, delivered) = take_answers(11, &held, Some(&runtime)).unwrap();
    let delivered = delivered.unwrap();
    assert_eq!(
        delivered.runtime_action_results,
        runtime.runtime_action_results
    );
    assert_eq!(
        delivered.attributed_input_responses,
        Some(vec![answer.clone()])
    );
    assert!(candidate_for(&taken, &answer).unwrap().is_some());
    let mut forged = answer;
    forged.source_delivery_id = Some("foreign-source".into());
    assert!(candidate_for(&taken, &forged).unwrap().is_none());
    let remaining = get_deferred_step_input(&taken).unwrap();
    assert_eq!(
        remaining.message,
        Some(adam_protocol::UserContent::text(
            "unrelated queued follow-up"
        ))
    );
    assert_eq!(remaining.context, Some(vec!["unrelated context".into()]));
    assert!(
        remaining
            .attributed_input_responses
            .unwrap_or_default()
            .is_empty()
    );
    let (_, repeated) = take_answers(12, &taken, None).unwrap();
    assert!(repeated.is_none());

    let replaced = crate::pending_input_batches::remove_pending_input_batches(
        &held,
        &try_get_pending_input_batches(held.state.as_ref()).unwrap(),
    );
    let retired = prune(&replaced, 12).unwrap();
    assert!(records(&retired).unwrap().is_empty());
    assert!(
        get_deferred_step_input(&retired)
            .unwrap()
            .attributed_input_responses
            .unwrap_or_default()
            .is_empty()
    );
    assert!(
        crate::approval_candidates::get_approval_audit_state(retired.state.as_ref())
            .active_candidates
            .is_empty()
    );
}
