use super::*;
use crate::background_tools::{
    BackgroundExecutableTool, BackgroundToolCallBatch, BackgroundToolExecutor,
};
use crate::execute_tool::{HarnessRuntimeActionDefinition, ToolExecuteOptions, ToolExecutionMode};

pub(super) fn tools() -> Vec<HarnessToolDefinition> {
    let mut workflow =
        HarnessToolDefinition::new("workflow", "Deferred workflow", JsonObject::new());
    workflow.workflow_id = Some("diagnostic-workflow".into());
    let mut control =
        HarnessToolDefinition::new("control", "Deferred runtime control", JsonObject::new());
    control.runtime_action = Some(HarnessRuntimeActionDefinition::TaskControl);
    let mut background =
        HarnessToolDefinition::new("background", "Background admission", JsonObject::new());
    background.workflow_id = Some("diagnostic-background".into());
    background.execution = Some(ToolExecutionMode::Background);
    background.execute = Some(HarnessToolDefinition::execute_fn(|_, _| async {
        panic!("Background workflow must dispatch through its executor")
    }));
    vec![workflow, control, background]
}

pub(super) struct AdmissionExecutor(pub(super) StdArc<PlMutex<Vec<String>>>);

impl BackgroundToolExecutor for AdmissionExecutor {
    fn execute(
        &self,
        batch: BackgroundToolCallBatch,
        _: BackgroundExecutableTool,
        options: ToolExecuteOptions,
        _: JsonValue,
    ) -> adam_definitions::BoxFuture<'_, Result<JsonValue, adam_definitions::tool::ToolError>> {
        assert!(
            batch
                .calls()
                .iter()
                .any(|call| call.call_id == options.tool_call_id)
        );
        self.0.lock().push("background-admitted".into());
        Box::pin(async { Ok(json!({"status":"working","taskId":"diagnostic-task"})) })
    }
}

impl Fixture {
    async fn finish_runtime(&mut self) -> StepResult {
        let batch =
            crate::coordination::get_pending_coordination_batch(self.session.state.as_ref())
                .expect("The actual harness must persist a coordination batch");
        let results: Vec<_> = batch
            .tasks
            .iter()
            .map(|call| (&call.call_id, &call.tool_name))
            .chain(
                batch
                    .runtime_actions
                    .iter()
                    .map(|call| (&call.call_id, &call.tool_name)),
            )
            .map(|(id, name)| {
                serde_json::from_value(json!({
                    "kind":"tool-result", "callId":id,"toolName":name,
                    "output":{"marker":"runtime-RESULT"}
                }))
                .unwrap()
            })
            .collect();
        self.drive(Some(StepInput {
            runtime_action_results: Some(results),
            ..Default::default()
        }))
        .await
    }
}

#[tokio::test]
async fn completed_workflow_and_runtime_control_results_finish_with_and_without_old_approval() {
    for pending in [false, true] {
        for tool in ["workflow", "control"] {
            let mut f = Fixture::new(&format!("runtime-{pending}-{tool}"), false);
            if pending {
                f.gate(&["gateA"]).await;
            }
            f.calls(&[tool]);
            f.answer("Runtime work completed");
            let parked = f.drive(Some(user_input("Run deferred work"))).await;
            assert!(parked.next.is_park());
            let result = f.finish_runtime().await;
            assert_answer(&result, "Runtime work completed");
            assert!(
                serde_json::to_string(&result.session.history)
                    .unwrap()
                    .contains("runtime-RESULT")
            );
            assert!(f.executions.lock().is_empty());
            assert_eq!(f.pending().len(), usize::from(pending));
        }
    }
}

#[tokio::test]
async fn same_turn_approval_still_parks_after_its_parallel_workflow_finishes() {
    let mut f = Fixture::new("same-turn-workflow-gate", false);
    f.calls(&["gateA", "workflow"]);
    let parked = f
        .drive(Some(user_input("Prepare change and run workflow")))
        .await;
    assert!(parked.next.is_park());
    let result = f.finish_runtime().await;
    assert!(result.next.is_park());
    assert_eq!(f.model.calls(), 1);
    assert_eq!(f.pending()[0].action.tool_name, "gateA");
    assert!(f.executions.lock().is_empty());
    f.answer("Approved change completed");
    f.drive(Some(f.response("gateA", "approve"))).await;
    assert_eq!(*f.executions.lock(), vec!["gateA"]);
}

#[tokio::test]
async fn background_admission_and_provider_results_do_not_execute_local_tools() {
    for pending in [false, true] {
        for provider in [false, true] {
            let mut f = Fixture::new(&format!("provider-background-{pending}-{provider}"), false);
            if pending {
                f.gate(&["gateA"]).await;
            }
            if provider {
                let id = format!("provider-{}", f.next_call);
                let mut call = tool_call(&id, "read", json!({"n":1}));
                match &mut call {
                    ModelStreamPart::ToolCall {
                        provider_executed, ..
                    } => *provider_executed = true,
                    _ => unreachable!(),
                }
                f.script.lock().push_back(vec![
                    call,
                    ModelStreamPart::ToolResult {
                        tool_call_id: id,
                        tool_name: "read".into(),
                        result: json!({"marker":"provider-RESULT"}),
                        is_error: false,
                    },
                    finish(FinishReason::ToolCalls, usage(1, 1)),
                ]);
            } else {
                f.calls(&["background"]);
            }
            f.answer("Admission or provider result acknowledged");
            let result = f.drive(Some(user_input("Acknowledge the result"))).await;
            assert_answer(&result, "Admission or provider result acknowledged");
            assert_eq!(f.pending().len(), usize::from(pending));
            if provider {
                assert!(f.executions.lock().is_empty());
                assert!(
                    serde_json::to_string(&result.session.history)
                        .unwrap()
                        .contains("provider-RESULT")
                );
            } else {
                assert_eq!(*f.executions.lock(), vec!["background-admitted"]);
            }
        }
    }
}
