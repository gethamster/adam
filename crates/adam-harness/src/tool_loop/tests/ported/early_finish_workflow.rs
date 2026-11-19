//! Actual model-stream admission controls for incomplete workflow answers (#6010).

use super::*;
use crate::background_tools::{
    BACKGROUND_TOOL_EXECUTOR_KEY, BackgroundExecutableTool, BackgroundToolCallBatch,
    BackgroundToolExecutor,
};
use crate::execute_tool::{ToolExecuteOptions, ToolExecutionMode};

#[derive(Default)]
struct WorkflowExecutor {
    batches: PlMutex<Vec<BackgroundToolCallBatch>>,
}

impl BackgroundToolExecutor for WorkflowExecutor {
    fn execute(
        &self,
        batch: BackgroundToolCallBatch,
        _definition: BackgroundExecutableTool,
        _options: ToolExecuteOptions,
        _input: JsonValue,
    ) -> adam_definitions::BoxFuture<'_, Result<JsonValue, adam_definitions::tool::ToolError>> {
        self.batches.lock().push(batch);
        Box::pin(async { Ok(json!({ "started": true })) })
    }
}

#[derive(Clone, Copy, Debug)]
enum WorkflowKind {
    Background,
    Workflow,
    LocalSubagent,
}

const WORKFLOW_KINDS: [WorkflowKind; 3] = [
    WorkflowKind::Background,
    WorkflowKind::Workflow,
    WorkflowKind::LocalSubagent,
];

fn workflow_tool(kind: WorkflowKind, approval: bool) -> HarnessToolDefinition {
    let mut tool = HarnessToolDefinition::new(
        "work",
        "Run workflow work.",
        object(json!({ "type": "object" })),
    );
    tool.workflow_id = Some("workflow//test//work".into());
    if matches!(kind, WorkflowKind::Background) {
        tool.execution = Some(ToolExecutionMode::Background);
        tool.execute = Some(HarnessToolDefinition::execute_fn(|_, _| async {
            panic!("the workflow body must run through its background executor")
        }));
    }
    if matches!(kind, WorkflowKind::LocalSubagent) {
        tool.node_id = Some("workers/researcher".into());
    }
    if approval {
        tool.approval = Some(Approval::always());
    }
    tool
}

fn workflow_context(executor: &Arc<WorkflowExecutor>) -> adam_context::SharedContext {
    let context = test_context();
    context.lock().set(
        &BACKGROUND_TOOL_EXECUTOR_KEY,
        executor.clone() as Arc<dyn BackgroundToolExecutor>,
    );
    context
}

fn result_parts(session: &HarnessSession, call_id: &str) -> Vec<JsonValue> {
    history_json(session)
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .filter(|part| part["type"] == json!("tool-result") && part["toolCallId"] == json!(call_id))
        .cloned()
        .collect()
}

async fn incomplete_workflows_are_not_admitted(reason: FinishReason) {
    for kind in WORKFLOW_KINDS {
        for approval in [false, true] {
            let model = ScriptedModel::new(move |_, index| {
                Ok(if index == 0 {
                    vec![
                        tool_call("call-work", "work", json!({ "message": "research" })),
                        finish(reason, usage(1, 1)),
                    ]
                } else {
                    reply("No workflow was started.", FinishReason::Stop)
                })
            });
            let collector = EventCollector::new();
            let harness = ToolLoopHarness::new(scripted_config(
                RunMode::Conversation,
                tool_map(vec![workflow_tool(kind, approval)]),
                &model,
                &collector,
            ));
            let executor = Arc::new(WorkflowExecutor::default());
            let result = adam_context::scoped(
                workflow_context(&executor),
                harness.run_step(test_session(), Some(user_input("Research this."))),
            )
            .await
            .unwrap();
            let case = format!("{reason:?}/{kind:?}/approval={approval}");
            assert!(executor.batches.lock().is_empty(), "dispatched {case}");
            assert!(
                crate::coordination::get_pending_coordination_batch(result.session.state.as_ref())
                    .is_none(),
                "admitted deferred work: {case}"
            );
            assert!(
                !crate::pending_input_batches::has_pending_input_batch(
                    result.session.state.as_ref()
                ),
                "parked incomplete approval: {case}"
            );
            assert!(
                events_of(&collector, "input.requested").is_empty(),
                "{case}"
            );
            // Activity events still describe the model's attempted call. The executor and
            // private coordination batch above are the actual workflow admission boundary.
            let settled = result_parts(&result.session, "call-work");
            assert_eq!(settled.len(), 1, "incomplete call must settle once: {case}");
            assert_eq!(settled[0]["output"]["type"], json!("error-text"), "{case}");
        }
    }
}

#[tokio::test]
async fn early_finish_length_does_not_admit_workflows_or_approvals() {
    incomplete_workflows_are_not_admitted(FinishReason::Length).await;
}

#[tokio::test]
async fn early_finish_other_does_not_admit_workflows_or_approvals() {
    incomplete_workflows_are_not_admitted(FinishReason::Other).await;
}

#[tokio::test]
async fn early_finish_completed_workflows_retain_approval_before_admission() {
    for reason in [FinishReason::ToolCalls, FinishReason::Stop] {
        for kind in WORKFLOW_KINDS {
            let model = ScriptedModel::new(move |_, index| {
                Ok(if index == 0 {
                    vec![
                        tool_call("call-work", "work", json!({})),
                        finish(reason, usage(1, 1)),
                    ]
                } else {
                    reply("Done.", FinishReason::Stop)
                })
            });
            let collector = EventCollector::new();
            let harness = ToolLoopHarness::new(scripted_config(
                RunMode::Conversation,
                tool_map(vec![workflow_tool(kind, true)]),
                &model,
                &collector,
            ));
            let executor = Arc::new(WorkflowExecutor::default());
            let context = workflow_context(&executor);
            let parked = adam_context::scoped(
                context.clone(),
                harness.run_step(test_session(), Some(user_input("Start work."))),
            )
            .await
            .unwrap();
            assert!(parked.next.is_park(), "{reason:?}/{kind:?}");
            assert!(executor.batches.lock().is_empty());
            assert!(
                crate::coordination::get_pending_coordination_batch(parked.session.state.as_ref())
                    .is_none()
            );
            assert_eq!(events_of(&collector, "input.requested").len(), 1);
            let resumed = adam_context::scoped(
                context,
                harness.run_step(
                    parked.session,
                    Some(respond("approve", "approval_call-work")),
                ),
            )
            .await
            .unwrap();
            match kind {
                WorkflowKind::Background => assert_eq!(executor.batches.lock().len(), 1),
                WorkflowKind::Workflow | WorkflowKind::LocalSubagent => {
                    let batch = crate::coordination::get_pending_coordination_batch(
                        resumed.session.state.as_ref(),
                    )
                    .expect("approved work must be admitted");
                    assert_eq!(batch.tasks.len(), 1);
                    assert_eq!(batch.tasks[0].call_id, "call-work");
                }
            }
        }
    }
}

#[tokio::test]
async fn early_finish_preserves_completed_inline_effects_without_starting_workflows() {
    let executions = Arc::new(PlMutex::new(0));
    let observed = executions.clone();
    let mut inline = HarnessToolDefinition::new("inline", "An inline effect.", object(json!({})));
    inline.execute = Some(HarnessToolDefinition::execute_fn(move |_, _| {
        *observed.lock() += 1;
        async { Ok(ToolOutcome::Value(json!({ "effect": "completed" }))) }
    }));
    let model = ScriptedModel::new(|_, index| {
        Ok(if index == 0 {
            vec![
                tool_call("call-inline", "inline", json!({})),
                tool_call("call-work", "work", json!({})),
                finish(FinishReason::Length, usage(1, 1)),
            ]
        } else {
            reply("The inline work completed.", FinishReason::Stop)
        })
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![inline, workflow_tool(WorkflowKind::Background, false)]),
        &model,
        &EventCollector::new(),
    ));
    let executor = Arc::new(WorkflowExecutor::default());
    let result = adam_context::scoped(
        workflow_context(&executor),
        harness.run_step(test_session(), Some(user_input("Do the work."))),
    )
    .await
    .unwrap();
    assert_eq!(*executions.lock(), 1);
    let inline_results = result_parts(&result.session, "call-inline");
    assert_eq!(inline_results.len(), 1);
    assert_eq!(
        inline_results[0]["output"]["value"],
        json!({ "effect": "completed" })
    );
    assert!(executor.batches.lock().is_empty());
    assert_eq!(result_parts(&result.session, "call-work").len(), 1);
}

#[tokio::test]
async fn early_finish_does_not_register_background_batch_before_completion() {
    use crate::model_call::{ModelCallSettings, run_model_step};
    use crate::tools::{BuildToolSetInput, build_tool_set};
    use futures::StreamExt;

    for reason in [FinishReason::Length, FinishReason::Other] {
        let model = ScriptedModel::new(move |_, _| {
            Ok(vec![
                tool_call("call-work", "work", json!({})),
                finish(reason, usage(1, 1)),
            ])
        });
        let batch = BackgroundToolCallBatch::new();
        let definitions = tool_map(vec![workflow_tool(WorkflowKind::Background, false)]);
        let tools = build_tool_set(BuildToolSetInput {
            approval_memory: None,
            approved_tools: &HashSet::new(),
            background_batch: &batch,
            capabilities: None,
            disabled_provider_tools: None,
            tools: &definitions,
        })
        .unwrap();
        let settings = ModelCallSettings {
            usage_observation: None,
            model,
            tools,
            approval_resume_tools: Default::default(),
            approval_resume_contexts: Default::default(),
            inline_completion_journal: None,
            instructions: Vec::new(),
            headers: Default::default(),
            reasoning: None,
            provider_options: None,
            max_output_tokens: None,
            abort: adam_definitions::context::CancelToken::new(),
            approvals_enabled: true,
        };
        let executor = Arc::new(WorkflowExecutor::default());
        adam_context::scoped(workflow_context(&executor), async {
            let (mut stream, outcome) =
                run_model_step(settings, vec![ModelMessage::user_text("Work.")]).into_parts();
            while stream.next().await.is_some() {}
            let result = outcome.wait().await.unwrap();
            assert_eq!(result.finish_reason, reason);
        })
        .await;
        assert!(
            batch.calls().is_empty(),
            "registered incomplete {reason:?} call"
        );
        assert!(executor.batches.lock().is_empty());
    }
}

#[tokio::test]
async fn early_finish_provider_failure_preserves_inline_result_and_withholds_workflow() {
    let executions = Arc::new(PlMutex::new(0));
    let observed = executions.clone();
    let mut inline = HarnessToolDefinition::new("inline", "An inline effect.", object(json!({})));
    inline.execute = Some(HarnessToolDefinition::execute_fn(move |_, _| {
        *observed.lock() += 1;
        async { Ok(ToolOutcome::Value(json!({ "effect": "completed" }))) }
    }));
    let model = ScriptedModel::new(|_, index| {
        Ok(if index == 0 {
            vec![
                tool_call("call-inline", "inline", json!({})),
                tool_call("call-work", "work", json!({})),
                ModelStreamPart::Error {
                    message: "Provider stream failed after inline work.".into(),
                    error_type: None,
                },
            ]
        } else {
            reply(
                "The completed inline result is available.",
                FinishReason::Stop,
            )
        })
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![inline, workflow_tool(WorkflowKind::Background, false)]),
        &model,
        &EventCollector::new(),
    ));
    let executor = Arc::new(WorkflowExecutor::default());
    let context = workflow_context(&executor);
    let first = adam_context::scoped(
        context.clone(),
        harness.run_step(test_session(), Some(user_input("Work."))),
    )
    .await
    .unwrap();
    assert_eq!(*executions.lock(), 1);
    assert!(executor.batches.lock().is_empty());
    assert_eq!(result_parts(&first.session, "call-inline").len(), 1);
    let withheld = result_parts(&first.session, "call-work");
    assert_eq!(withheld.len(), 1);
    assert_eq!(withheld[0]["output"]["type"], json!("error-text"));
    let next = adam_context::scoped(context, harness.run_step(first.session, None))
        .await
        .unwrap();
    assert_eq!(*executions.lock(), 1);
    assert!(executor.batches.lock().is_empty());
    assert_eq!(result_parts(&next.session, "call-inline").len(), 1);
    assert_eq!(result_parts(&next.session, "call-work").len(), 1);
}
