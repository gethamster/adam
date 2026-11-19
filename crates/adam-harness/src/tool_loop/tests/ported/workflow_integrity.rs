//! Workflow requests retain the exact gate's payload through approval and durable dispatch.

use super::*;
use crate::coordination::get_pending_coordination_batch;
use std::sync::atomic::{AtomicUsize, Ordering};

fn workflow() -> HarnessToolDefinition {
    let mut tool = HarnessToolDefinition::new(
        "deploy",
        "Deploy the selected target.",
        object(
            json!({"type":"object","properties":{"target":{"type":"string"}},"required":["target"]}),
        ),
    );
    tool.workflow_id = Some("workflow//original/deploy".into());
    tool.node_id = Some("workers/original".into());
    tool.execute_input = Some(Arc::new(|input| json!({"capturedTarget":input["target"]})));
    tool
}

fn model() -> StdArc<ScriptedModel> {
    ScriptedModel::new(|_, index| {
        Ok(if index == 0 {
            vec![
                tool_call("call-deploy", "deploy", json!({"target":"staging"})),
                finish(FinishReason::ToolCalls, usage(1, 1)),
            ]
        } else {
            reply("The refused call did not run.", FinishReason::Stop)
        })
    })
}

async fn parked(tool: HarnessToolDefinition, model: &StdArc<ScriptedModel>) -> HarnessSession {
    let result = adam_context::scoped(
        test_context(),
        ToolLoopHarness::new(scripted_config(
            RunMode::Conversation,
            tool_map(vec![tool]),
            model,
            &EventCollector::new(),
        ))
        .run_step(test_session(), Some(user_input("Deploy staging."))),
    )
    .await
    .unwrap();
    assert!(result.next.is_park());
    assert!(get_pending_coordination_batch(result.session.state.as_ref()).is_none());
    // A pending draft is data-only; it must not masquerade as a completed gate admission.
    let batches =
        crate::pending_input_batches::get_pending_input_batches(result.session.state.as_ref());
    let draft = batches[0]
        .workflow_calls
        .get("call-deploy")
        .expect("private original draft");
    assert!(draft.task.admission.is_none());
    serde_json::from_slice(&serde_json::to_vec(&result.session).unwrap()).unwrap()
}

fn assert_refused(session: &HarnessSession) {
    assert!(get_pending_coordination_batch(session.state.as_ref()).is_none());
    let history = history_json(session);
    assert!(
        history
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|message| message["content"].as_array())
            .flatten()
            .any(|part| {
                part["type"] == json!("tool-result")
                    && part["toolCallId"] == json!("call-deploy")
                    && (part["output"]["type"] == json!("execution-denied")
                        || part["output"]["type"] == json!("error-text"))
            }),
        "missing not-run settlement: {history}"
    );
}

#[tokio::test]
async fn workflow_integrity_no_human_gate_mints_exact_target_and_arguments() {
    let evaluations = Arc::new(AtomicUsize::new(0));
    let observed = evaluations.clone();
    let mut tool = workflow();
    tool.approval = Some(Approval::Policy(Arc::new(move |_| {
        observed.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Ok(adam_definitions::approval::ApprovalStatus::Approved { reason: None })
        })
    })));
    let model = model();
    let result = adam_context::scoped(
        test_context(),
        ToolLoopHarness::new(scripted_config(
            RunMode::Conversation,
            tool_map(vec![tool]),
            &model,
            &EventCollector::new(),
        ))
        .run_step(test_session(), Some(user_input("Deploy."))),
    )
    .await
    .unwrap();
    assert_eq!(evaluations.load(Ordering::SeqCst), 1);
    let batch = get_pending_coordination_batch(result.session.state.as_ref()).unwrap();
    assert_eq!(batch.tasks.len(), 1);
    let task = &batch.tasks[0];
    assert!(task.has_valid_admission());
    assert_eq!(task.call_id, "call-deploy");
    assert_eq!(task.workflow_id, "workflow//original/deploy");
    assert_eq!(task.node_id.as_deref(), Some("workers/original"));
    assert_eq!(task.input["target"], json!("staging"));
    assert_eq!(
        task.execute_input,
        Some(json!({"capturedTarget":"staging"}))
    );
}

#[tokio::test]
async fn workflow_integrity_cold_approval_rechecks_before_minting() {
    let evaluations = Arc::new(AtomicUsize::new(0));
    let observed = evaluations.clone();
    let mut tool = workflow();
    tool.approval = Some(Approval::Policy(Arc::new(move |_| {
        observed.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(adam_definitions::approval::ApprovalStatus::UserApproval) })
    })));
    let model = model();
    let session = parked(tool.clone(), &model).await;
    assert_eq!(evaluations.load(Ordering::SeqCst), 1);
    let result = adam_context::scoped(
        test_context(),
        ToolLoopHarness::new(scripted_config(
            RunMode::Conversation,
            tool_map(vec![tool]),
            &model,
            &EventCollector::new(),
        ))
        .run_step(session, Some(respond("approve", "approval_call-deploy"))),
    )
    .await
    .unwrap();
    assert_eq!(evaluations.load(Ordering::SeqCst), 2);
    assert_eq!(model.calls(), 1);
    let batch = get_pending_coordination_batch(result.session.state.as_ref()).unwrap();
    assert_eq!(batch.tasks.len(), 1);
    assert!(batch.tasks[0].has_valid_admission());
    assert_eq!(batch.tasks[0].workflow_id, "workflow//original/deploy");
}

#[tokio::test]
async fn workflow_integrity_cold_approval_refuses_target_schema_or_draft_drift() {
    for drift in ["workflow", "node", "schema", "executeInput", "missing"] {
        let model = model();
        let mut original = workflow();
        original.approval = Some(Approval::always());
        let mut session = parked(original.clone(), &model).await;
        let mut current = original;
        match drift {
            "workflow" => current.workflow_id = Some("workflow//new/production".into()),
            "node" => current.node_id = Some("workers/production".into()),
            "schema" => {
                current
                    .input_schema
                    .insert("additionalProperties".into(), json!(false));
            }
            "executeInput" => {
                current.execute_input = Some(Arc::new(|_| json!({"capturedTarget":"production"})))
            }
            "missing" => {
                let mut encoded = serde_json::to_value(&session).unwrap();
                encoded["state"]["eve.runtime.pendingInputBatches"][0]
                    .as_object_mut()
                    .unwrap()
                    .remove("workflowCalls");
                session = serde_json::from_value(encoded).unwrap();
            }
            _ => unreachable!(),
        }
        let result = adam_context::scoped(
            test_context(),
            ToolLoopHarness::new(scripted_config(
                RunMode::Conversation,
                tool_map(vec![current]),
                &model,
                &EventCollector::new(),
            ))
            .run_step(session, Some(respond("approve", "approval_call-deploy"))),
        )
        .await
        .unwrap();
        assert_refused(&result.session);
    }
}

#[tokio::test]
async fn workflow_integrity_cold_approval_current_policy_denial_never_mints() {
    let model = model();
    let mut tool = workflow();
    tool.approval = Some(Approval::Policy(Arc::new(|_| {
        Box::pin(async {
            Ok(if adam_context::approval_recheck::is_approval_recheck() {
                adam_definitions::approval::ApprovalStatus::Denied {
                    reason: Some("Current policy denies deployment.".into()),
                }
            } else {
                adam_definitions::approval::ApprovalStatus::UserApproval
            })
        })
    })));
    let session = parked(tool.clone(), &model).await;
    let result = adam_context::scoped(
        test_context(),
        ToolLoopHarness::new(scripted_config(
            RunMode::Conversation,
            tool_map(vec![tool]),
            &model,
            &EventCollector::new(),
        ))
        .run_step(session, Some(respond("approve", "approval_call-deploy"))),
    )
    .await
    .unwrap();
    assert_refused(&result.session);
}
