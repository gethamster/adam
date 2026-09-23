//! `harness/tool-loop.test.ts` "registers atomic background tool calls before AI SDK execution".
//! eve drives the AI SDK hooks by hand (`onInputAvailable`, then `onLanguageModelCallEnd` with
//! both calls, then `execute`); adam has no such hooks to call, so the model emits both calls in
//! one step and the executor installed under [`BACKGROUND_TOOL_EXECUTOR_KEY`] records the batch it
//! is handed, which must hold every background call of the model call.

use super::*;
use crate::background_tools::{
    BACKGROUND_TOOL_EXECUTOR_KEY, BackgroundExecutableTool, BackgroundToolCallBatch,
    BackgroundToolExecutor,
};
use crate::execute_tool::{ToolExecuteOptions, ToolExecutionMode};

#[derive(Default)]
struct RecordingExecutor {
    batches: PlMutex<Vec<(String, Vec<String>)>>,
}

impl BackgroundToolExecutor for RecordingExecutor {
    fn execute(
        &self,
        batch: BackgroundToolCallBatch,
        _definition: BackgroundExecutableTool,
        options: ToolExecuteOptions,
        _tool_input: JsonValue,
    ) -> adam_definitions::BoxFuture<'_, Result<JsonValue, adam_definitions::tool::ToolError>> {
        let ids = batch.calls().into_iter().map(|call| call.call_id).collect();
        self.batches.lock().push((options.tool_call_id, ids));
        Box::pin(async { Ok(json!({ "ok": true })) })
    }
}

#[tokio::test]
async fn registers_atomic_background_tool_calls_before_ai_sdk_execution() {
    let mut background = HarnessToolDefinition::new(
        "background_work",
        "Start background work.",
        object(json!({ "type": "object" })),
    );
    background.execution = Some(ToolExecutionMode::Background);
    background.workflow_id = Some("workflow//test//background_work".into());
    background.execute = Some(HarnessToolDefinition::execute_fn(
        |_input, _options| async { Ok(ToolOutcome::Value(json!("inline"))) },
    ));
    let model = ScriptedModel::new(|_, index| {
        Ok(match index {
            0 => vec![
                tool_call("call-a", "background_work", json!({ "value": 1 })),
                tool_call("call-b", "background_work", json!({ "value": 2 })),
                finish(FinishReason::ToolCalls, usage(1, 1)),
            ],
            _ => reply("Started.", FinishReason::Stop),
        })
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![background]),
        &model,
        &EventCollector::new(),
    ));
    let executor = StdArc::new(RecordingExecutor::default());
    let ctx = test_context();
    ctx.lock().set(
        &BACKGROUND_TOOL_EXECUTOR_KEY,
        executor.clone() as Arc<dyn BackgroundToolExecutor>,
    );

    adam_context::scoped(
        ctx,
        harness.run_step(test_session(), Some(user_input("Hi"))),
    )
    .await
    .unwrap();

    let batches = executor.batches.lock().clone();
    let first = batches
        .iter()
        .find(|(call_id, _)| call_id == "call-a")
        .unwrap_or_else(|| panic!("call-a never executed: {batches:?}"));
    assert_eq!(first.1, vec!["call-a".to_string(), "call-b".to_string()]);
}
