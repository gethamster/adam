//! `tool-loop.test.ts` cases that need eve's task-delivery policy (`TaskDeliveryPolicyKey`):
//! "keeps a scheduled task session alive across individual results until all tasks settle" and
//! "auto permits a silent %s result turn".
//!
//! The scheduled-session case's input-queue half (`SessionInputQueue.takeNext` holding a result
//! under `cohort` and admitting it under `auto`) lives with the queue, in
//! `adam-session/src/session/input_queue.rs`
//! `keeps_a_scheduled_task_session_alive_across_individual_results_until_all_tasks_settle`.

use super::*;
use adam_protocol::{TaskDeliveryPolicy, TaskResultOutput, TaskView, TaskViewState};
use adam_tasks::{CohortPhase, TaskDeliveryPhase};

/// Stands in for the session layer's background executor, which reads pending work from the
/// session's task registry (eve's `backgroundToolExecutionProvider`).
struct RegistryExecutor {
    pending: bool,
}

impl RegistryExecutor {
    fn for_session(
        session: &HarnessSession,
    ) -> Arc<dyn crate::background_tools::BackgroundToolExecutor> {
        let pending = adam_tasks::get_background_workflow_tool_runs(session.state.as_ref())
            .unwrap()
            .iter()
            .any(|entry| entry.task.outcome.is_none());
        StdArc::new(Self { pending })
    }
}

impl crate::background_tools::BackgroundToolExecutor for RegistryExecutor {
    fn has_pending_tasks(&self) -> bool {
        self.pending
    }
    fn execute(
        &self,
        _batch: crate::background_tools::BackgroundToolCallBatch,
        _definition: crate::background_tools::BackgroundExecutableTool,
        _options: crate::execute_tool::ToolExecuteOptions,
        _tool_input: JsonValue,
    ) -> adam_definitions::BoxFuture<'_, Result<JsonValue, adam_definitions::tool::ToolError>> {
        Box::pin(async { Ok(JsonValue::Null) })
    }
}

fn summary_schema() -> JsonObject {
    object(json!({
        "properties": { "summary": { "type": "string" } },
        "required": ["summary"],
        "type": "object",
    }))
}

/// eve's `finalOutputResult(text, output)`.
fn final_output_reply(text: &str, output: JsonValue) -> Vec<ModelStreamPart> {
    let mut parts = text_parts(text);
    parts.push(tool_call("final-output-1", "final_output", output));
    parts.push(finish(FinishReason::ToolCalls, ModelUsage::default()));
    parts
}

fn complete_task(session: HarnessSession, task_id: &str, report: &str) -> HarnessSession {
    let view = TaskView {
        task_id: task_id.into(),
        metadata: adam_protocol::TaskMetadata {
            kind: "report-probe".into(),
            name: task_id.into(),
            extra: JsonObject::new(),
        },
        usage: None,
        state: TaskViewState::Completed {
            last_output: TaskResultOutput {
                output_type: Default::default(),
                data: json!(report),
            },
        },
    };
    let mut session = session;
    session.state = adam_tasks::record_workflow_task_view(session.state.as_ref(), &view).unwrap();
    session
}

fn report_input(message: &str, context: String) -> StepInput {
    StepInput {
        context: Some(vec![context]),
        ..user_input(message)
    }
}

/// "keeps a scheduled task session alive across individual results until all tasks settle"
/// (harness half). A scheduled task session delivers its first task's result under `auto` and
/// parks while its sibling is still running; the sibling's result then settles the run.
#[tokio::test]
async fn keeps_a_scheduled_task_session_alive_across_individual_results_until_all_tasks_settle() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, call| {
        Ok(match call {
            0 => final_output_reply("Report A", json!({ "summary": "Report A" })),
            _ => final_output_reply("Report B", json!({ "summary": "Report B" })),
        })
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Task,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));
    let mut session = test_session();
    session.output_schema = Some(summary_schema());
    let session = record_background_task(record_background_task(session, "A"), "B");

    let session = complete_task(session, "A", "Report A");
    let report = adam_tasks::resolve_task_delivery_context(
        session.state.as_ref(),
        "A:ready:completed",
        TaskDeliveryPolicy::Auto,
    )
    .unwrap()
    .unwrap();
    assert_eq!(report.phase, CohortPhase::Pending);
    let ctx = context_with(|ctx| {
        ctx.set(
            &adam_context::keys::SCHEDULE_ID_KEY,
            "scheduled-report".into(),
        );
        ctx.set(
            &adam_context::keys::TURN_TASK_DELIVERY_KEY,
            TaskDeliveryPhase::Pending,
        );
        ctx.set(
            &crate::background_tools::BACKGROUND_TOOL_EXECUTOR_KEY,
            RegistryExecutor::for_session(&session),
        );
    });
    let result = adam_context::scoped(
        ctx.clone(),
        harness.run_step(session, Some(report_input("A completed", report.context))),
    )
    .await
    .unwrap();
    assert!(
        adam_tasks::find_background_workflow_tool_run(result.session.state.as_ref(), "B")
            .unwrap()
            .unwrap()
            .task
            .outcome
            .is_none()
    );
    assert!(result.next.is_park(), "{:?}", result.next);

    let session = complete_task(result.session, "B", "Report B");
    let final_report = adam_tasks::resolve_task_delivery_context(
        session.state.as_ref(),
        "B:ready:completed",
        TaskDeliveryPolicy::Auto,
    )
    .unwrap()
    .unwrap();
    assert_eq!(final_report.phase, CohortPhase::Settled);
    {
        let mut guard = ctx.lock();
        guard.set(
            &adam_context::keys::TURN_TASK_DELIVERY_KEY,
            TaskDeliveryPhase::Settled,
        );
        guard.set(
            &crate::background_tools::BACKGROUND_TOOL_EXECUTOR_KEY,
            RegistryExecutor::for_session(&session),
        );
    }
    let final_result = adam_context::scoped(
        ctx,
        harness.run_step(
            session,
            Some(report_input("B completed", final_report.context)),
        ),
    )
    .await
    .unwrap();
    let StepNext::Done(done) = &final_result.next else {
        panic!("expected done, got {:?}", final_result.next);
    };
    assert_eq!(done.output, json!({ "summary": "Report B" }));
}

/// "auto permits a silent %s result turn" (`pending`, `settled`).
#[tokio::test]
async fn auto_permits_a_silent_pending_or_settled_result_turn() {
    for phase in [TaskDeliveryPhase::Pending, TaskDeliveryPhase::Settled] {
        let collector = EventCollector::new();
        let model = ScriptedModel::new(|_, _| {
            Ok(reply(
                adam_tasks::empty_delivery::EMPTY_DELIVERY_SENTINEL,
                FinishReason::Stop,
            ))
        });
        let harness = ToolLoopHarness::new(scripted_config(
            RunMode::Conversation,
            HarnessToolMap::new(),
            &model,
            &collector,
        ));
        let ctx = context_with(|ctx| {
            ctx.set(&adam_context::keys::TURN_TASK_DELIVERY_KEY, phase);
            ctx.set(
                &adam_context::keys::TASK_DELIVERY_POLICY_KEY,
                TaskDeliveryPolicy::Auto,
            );
        });
        let result = adam_context::scoped(
            ctx,
            harness.run_step(
                test_session(),
                Some(StepInput {
                    framework_message_kind: Some(UserMessageKind::ExecutionBackgroundTask),
                    ..user_input("Background task A completed.")
                }),
            ),
        )
        .await
        .unwrap();

        assert!(result.next.is_park(), "{phase:?}: {:?}", result.next);
        assert!(
            prompt_json(&model).iter().any(|message| message["content"]
                .as_str()
                .is_some_and(|content| content.contains("previously withheld results"))),
            "{phase:?}"
        );
        let StreamEventBody::MessageCompleted(completed) =
            collector.find("message.completed").unwrap()
        else {
            panic!("expected message.completed");
        };
        assert_eq!(completed.message, None, "{phase:?}");
        assert_eq!(model.calls(), 1, "{phase:?}");
    }
}
